"""Structured log persistence, legacy reads and indexed keyset pagination."""

from __future__ import annotations

from heapq import merge
from uuid import UUID

from bson import ObjectId
from pymongo.database import Database

from ..exceptions import InvalidInput
from ..models.event import ExecutionLog, LogLevel
from ..models.pagination import Cursor, PageParams


class LogRepository:
    def __init__(self, db: Database) -> None:
        self.db = db

    def append(self, event: ExecutionLog) -> str:
        document = event.model_dump(mode="json", exclude={"id"})
        # Keep indexed legacy field names alongside the canonical public contract.
        document.update(
            timestamp=event.timestamp,
            created_at=event.timestamp,
            severity=event.severity,
            level=event.severity,
            event_type=event.event_type,
            event=event.event_type,
        )
        return str(self.db.execution_logs.insert_one(document).inserted_id)

    @staticmethod
    def _query(
        *,
        severity: LogLevel | None,
        task_id: UUID | None,
        worker_id: str | None,
        event_type: str | None,
        date_from,
        date_to,
        cursor: Cursor | None = None,
    ) -> dict:
        query = {}
        if severity is not None:
            query["level"] = severity
        if task_id is not None:
            query["task_id"] = str(task_id)
        if worker_id is not None:
            query["worker_id"] = worker_id
        if event_type is not None:
            query["event"] = event_type
        clauses = []
        bounds = {}
        if date_from is not None:
            bounds["$gte"] = date_from
        if date_to is not None:
            bounds["$lt"] = date_to
        if bounds:
            clauses.append({"created_at": bounds})
        if cursor is not None:
            if not ObjectId.is_valid(cursor.identifier):
                raise InvalidInput("Invalid log pagination cursor")
            clauses.append(
                {
                    "$or": [
                        {"created_at": {"$lt": cursor.created_at}},
                        {
                            "created_at": cursor.created_at,
                            "_id": {"$lt": ObjectId(cursor.identifier)},
                        },
                    ]
                }
            )
        if clauses:
            query["$and"] = clauses
        return query

    @staticmethod
    def _decode(row: dict) -> ExecutionLog:
        values = {key: value for key, value in row.items() if key != "_id"}
        values.setdefault("timestamp", values.get("created_at"))
        values.setdefault("severity", values.get("level"))
        values.setdefault("event_type", values.get("event"))
        for legacy_key in ("created_at", "level", "event"):
            values.pop(legacy_key, None)
        values["id"] = str(row["_id"])
        return ExecutionLog.model_validate(values)

    def _merged(self, query: dict, limit: int) -> list[ExecutionLog]:
        sort = [("created_at", -1), ("_id", -1)]
        current = list(self.db.execution_logs.find(query).sort(sort).limit(limit))
        legacy = list(self.db.logs.find(query).sort(sort).limit(limit))
        combined = merge(
            current,
            legacy,
            key=lambda row: (row["created_at"], row["_id"]),
            reverse=True,
        )
        return [self._decode(row) for row in combined]

    def list(
        self,
        page: PageParams,
        *,
        level: LogLevel | None = None,
        severity: LogLevel | None = None,
        task_id: UUID | None = None,
        worker_id: str | None = None,
        event_type: str | None = None,
        date_from=None,
        date_to=None,
    ) -> tuple[list[ExecutionLog], str | None]:
        if date_from is not None and date_to is not None and date_from >= date_to:
            raise InvalidInput("date_from must precede date_to")
        after = Cursor.decode(page.cursor) if page.cursor else None
        query = self._query(
            severity=severity or level,
            task_id=task_id,
            worker_id=worker_id,
            event_type=event_type,
            date_from=date_from,
            date_to=date_to,
            cursor=after,
        )
        records = self._merged(query, page.limit + 1)
        next_cursor = None
        if len(records) > page.limit:
            records = records[: page.limit]
            last = records[-1]
            next_cursor = Cursor(created_at=last.timestamp, identifier=last.id).encode()
        return records, next_cursor

    def export_rows(
        self,
        *,
        limit: int,
        severity: LogLevel | None = None,
        task_id: UUID | None = None,
        worker_id: str | None = None,
        event_type: str | None = None,
        date_from=None,
        date_to=None,
    ) -> tuple[list[ExecutionLog], bool]:
        if date_from is not None and date_to is not None and date_from >= date_to:
            raise InvalidInput("date_from must precede date_to")
        query = self._query(
            severity=severity,
            task_id=task_id,
            worker_id=worker_id,
            event_type=event_type,
            date_from=date_from,
            date_to=date_to,
        )
        rows = self._merged(query, limit + 1)
        return rows[:limit], len(rows) > limit

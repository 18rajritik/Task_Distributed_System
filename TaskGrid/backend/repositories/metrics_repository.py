"""Persistence for sampled system metrics."""

from pymongo.database import Database

from ..models.metrics import SystemMetrics


class MetricsRepository:
    def __init__(self, db: Database) -> None:
        self.records = db.system_metrics

    def append(self, snapshot: SystemMetrics) -> str:
        row = snapshot.model_dump(mode="json", exclude={"created_at"})
        row["created_at"] = snapshot.created_at
        return str(self.records.insert_one(row).inserted_id)

    def latest(self) -> SystemMetrics | None:
        row = self.records.find_one(
            {}, {"_id": False}, sort=[("created_at", -1), ("_id", -1)]
        )
        return SystemMetrics.model_validate(row) if row is not None else None

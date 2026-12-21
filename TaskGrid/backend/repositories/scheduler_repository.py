"""Persistence boundary for the shared MongoDB scheduling configuration."""

from pymongo import ReturnDocument
from pymongo.database import Database

from ..config import Settings
from ..models.scheduler import SchedulerConfig, SchedulerPolicy, SchedulerProcessState
from ..utils.datetime_utils import utc_now


class SchedulerRepository:
    def __init__(self, db: Database) -> None:
        self.records = db.scheduler_config
        self.process = db.scheduler_process
        self.leader = db.scheduler_leader

    def acquire_or_renew(self, instance_id: str, lease_seconds: int) -> dict | None:
        """CAS lease using MongoDB $$NOW; token increases only on takeover."""
        current = self.leader.find_one({"_id": "central"}, {"leader_id": 1, "fencing_token": 1})
        token = int((current or {}).get("fencing_token", 0))
        previous = (current or {}).get("leader_id")
        query = {"_id": "central", "$or": [{"leader_id": instance_id}, {"$expr": {"$lte": [{"$ifNull": ["$lease_expires_at", {"$dateFromString": {"dateString": "1970-01-01T00:00:00Z"}}]}, "$$NOW"]}}]}
        pipeline = [{"$set": {"leader_id": instance_id, "lease_expires_at": {"$dateAdd": {"startDate": "$$NOW", "unit": "second", "amount": lease_seconds}}, "fencing_token": token if previous == instance_id else token + 1}}]
        row = self.leader.find_one_and_update(query, pipeline, upsert=True, return_document=ReturnDocument.AFTER)
        if row is None or row.get("leader_id") != instance_id:
            return None
        return {"leader_id": row["leader_id"], "fencing_token": row["fencing_token"], "lease_expires_at": row["lease_expires_at"]}

    def leader_status(self) -> dict | None:
        return self.leader.find_one({"_id": "central"}, {"_id": 0})

    def fenced_filter(self, token: int) -> dict:
        return {"$expr": {"$lte": [{"$ifNull": ["$scheduler_fencing_token", 0]}, token]}}

    def get_or_seed(self, settings: Settings) -> SchedulerConfig:
        config = SchedulerPolicy(
            worker_selection=settings.default_worker_selection,
            task_order=settings.default_task_order,
        )
        return self._write(config, "$setOnInsert")

    def set(self, policy: SchedulerPolicy) -> SchedulerConfig:
        return self._write(policy, "$set")

    def _write(self, policy: SchedulerPolicy, operator: str) -> SchedulerConfig:
        row = self.records.find_one_and_update(
            {"config_id": "default"},
            {operator: {**policy.model_dump(mode="json"), "updated_at": utc_now()}},
            upsert=True,
            projection={"_id": False},
            return_document=ReturnDocument.AFTER,
        )
        return SchedulerConfig.model_validate(row)

    def process_status(self) -> SchedulerProcessState | None:
        row = self.process.find_one({"_id": "central"}, {"_id": False})
        return SchedulerProcessState.model_validate(row) if row is not None else None

    def report_process(self, state: SchedulerProcessState) -> None:
        self.process.update_one(
            {"_id": "central"},
            {"$set": {"status": state.status, "last_tick_at": state.last_tick_at}},
            upsert=True,
        )

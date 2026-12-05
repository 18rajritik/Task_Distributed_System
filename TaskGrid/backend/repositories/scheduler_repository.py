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

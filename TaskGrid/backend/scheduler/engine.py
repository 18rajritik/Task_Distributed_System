"""Single-instance TaskGrid scheduler process."""

import logging
import signal
from contextlib import closing
from datetime import datetime
from threading import Event
from time import sleep

from pydantic import ValidationError
from pymongo.database import Database
from pymongo.errors import PyMongoError
from redis import Redis

from ..config import Settings, get_settings
from ..constants import TaskOrder, TaskType, WorkerSelection
from ..database import create_client, ensure_indexes
from ..models.scheduler import SchedulerConfig, SchedulerProcessState
from ..models.worker import WorkerRecord
from ..repositories.scheduler_repository import SchedulerRepository
from ..repositories.task_repository import TaskRepository
from ..repositories.worker_repository import WorkerRepository
from ..services.benchmark_jobs import BenchmarkJobProcessor
from ..services.event_service import EventService
from ..services.fault_tolerance import suspect_workers
from ..utils.datetime_utils import utc_now
from ..workers.celery_app import app, get_worker_settings
from .base import (
    FifoOrdering,
    eligible_workers,
    heartbeat_cutoff,
    leased_occupancy,
)
from .dispatcher import BrokerUnavailable, Dispatcher
from .least_loaded import LeastLoaded
from .priority import PriorityOrdering
from .round_robin import RoundRobin

logger = logging.getLogger(__name__)
TICK_LIMIT = 100


class Scheduler:
    """Coordinate MongoDB claims serially, publishing through the dispatcher."""

    def __init__(
        self,
        db: Database,
        settings: Settings,
        dispatcher: Dispatcher,
        events: EventService | None = None,
    ) -> None:
        self.db = db
        self.settings = settings
        self.dispatcher = dispatcher
        self.events = events
        self.ordering = {
            TaskOrder.FIFO: FifoOrdering(),
            TaskOrder.PRIORITY: PriorityOrdering(),
        }
        self.selection = {
            WorkerSelection.ROUND_ROBIN: RoundRobin(),
            WorkerSelection.LEAST_LOADED: LeastLoaded(),
        }

    def _configuration(self) -> SchedulerConfig:
        return SchedulerRepository(self.db).get_or_seed(self.settings)

    def _workers(self, cutoff: datetime) -> dict[str, WorkerRecord]:
        return WorkerRepository(self.db).healthy(cutoff=cutoff)

    def tick(self, stop: Event) -> None:
        now = utc_now()
        suspect_workers(
            self.db,
            now=now,
            cutoff=heartbeat_cutoff(now, self.settings.worker_timeout_seconds),
            limit=TICK_LIMIT,
            on_event=(
                lambda event_type, data, timestamp: (
                    self.events.emit(event_type, data, timestamp=timestamp)
                    if self.events is not None
                    else None
                )
            ),
        )
        self.dispatcher.recover_expired(now=now, limit=TICK_LIMIT)
        config = self._configuration()
        ordering = self.ordering[config.task_order]
        selector = self.selection[config.worker_selection]
        scan_time = utc_now()
        workers = self._workers(
            heartbeat_cutoff(scan_time, self.settings.worker_timeout_seconds)
        )
        with_outbox = self.dispatcher.unpublished(
            now=scan_time,
            limit=TICK_LIMIT,
            worker_instances=[str(worker.instance_id) for worker in workers.values()],
        )
        # Close the MongoDB cursor even when publication fails or shutdown begins.
        with closing(with_outbox) as records:
            for record in records:
                if stop.is_set():
                    return
                worker = workers.get(record["assigned_worker"])
                if (
                    worker
                    and worker.queue_name == record["dispatch"]["queue"]
                    and str(worker.instance_id) == record["dispatch"]["instance_id"]
                    and TaskType(record["task_type"]) in worker.supported_task_types
                ):
                    self.dispatcher.publish(record)

        for _ in range(TICK_LIMIT):
            if stop.is_set():
                return
            now = utc_now()
            cutoff = heartbeat_cutoff(now, self.settings.worker_timeout_seconds)
            workers = self._workers(cutoff)
            if not workers:
                return
            occupancy = leased_occupancy(self.db.tasks, now=now)
            eligible_types = {
                kind
                for kind in TaskType
                if next(
                    eligible_workers(
                        kind,
                        workers.values(),
                        occupancy=occupancy,
                        heartbeat_cutoff=cutoff,
                    ),
                    None,
                )
                is not None
            }
            if not eligible_types:
                return
            task = ordering.select(
                (
                    task
                    for task in TaskRepository(self.db.tasks).pending(
                        now=now,
                        fifo_types=eligible_types
                        if config.task_order == TaskOrder.FIFO
                        else None,
                        benchmark_policy={
                            "order": config.task_order.value,
                            "selection": config.worker_selection.value,
                        },
                    )
                    if task.task_type in eligible_types
                ),
                now=now,
            )
            if task is None:
                return
            worker = selector.select(
                task.task_type,
                workers.values(),
                occupancy=occupancy,
                heartbeat_cutoff=cutoff,
            )
            if stop.is_set():
                return
            if worker is not None:
                record = self.dispatcher.reserve(task, worker, now=utc_now())
                if record is not None and not stop.is_set():
                    self.dispatcher.publish(record)


def main() -> None:
    settings = get_settings()
    logging.basicConfig(
        level=settings.log_level,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    if settings.task_lease_seconds <= get_worker_settings().celery_time_limit:
        raise ValueError("TASK_LEASE_SECONDS must exceed CELERY_TIME_LIMIT")

    app.conf.broker_transport_options = {
        **app.conf.broker_transport_options,
        "socket_connect_timeout": 3,
        "socket_timeout": 3,
    }
    stop = Event()

    def request_stop(_signum: int, _frame: object) -> None:
        stop.set()

    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)
    with create_client(settings) as client:
        db = client[settings.mongo_db_name]
        event_redis = Redis.from_url(
            settings.redis_url, socket_connect_timeout=1, socket_timeout=1
        )
        events = EventService(db, event_redis)
        dispatcher = Dispatcher(db.tasks, app, settings.task_lease_seconds, events)
        scheduler = Scheduler(db, settings, dispatcher, events)
        benchmark_jobs = BenchmarkJobProcessor(db, settings)
        initialized = False
        jobs_reconciled = False
        state_repository = SchedulerRepository(db)
        reported_status = None
        while True:
            shutting_down = stop.is_set()
            if (
                shutting_down
                and initialized
                and jobs_reconciled
                and not benchmark_jobs.busy
            ):
                break
            try:
                if not initialized:
                    ensure_indexes(db)
                    db.tasks.create_index(
                        [
                            ("status", 1),
                            ("dispatch.state", 1),
                            ("queued_at", 1),
                            ("task_id", 1),
                        ]
                    )
                    initialized = True
                if not jobs_reconciled:
                    benchmark_jobs.recover_interrupted()
                    jobs_reconciled = True
                scheduler.tick(Event() if shutting_down else stop)
                if not shutting_down:
                    benchmark_jobs.tick()
                state_repository.report_process(
                    SchedulerProcessState(status="running", last_tick_at=utc_now())
                )
                if reported_status != "running":
                    events.emit(
                        "scheduler.updated",
                        {"status": "running", "last_tick_at": utc_now().isoformat()},
                    )
                    reported_status = "running"
            except BrokerUnavailable as exc:
                logger.warning("%s; will retry from MongoDB", exc)
                try:
                    state_repository.report_process(
                        SchedulerProcessState(status="degraded", last_tick_at=utc_now())
                    )
                    if reported_status != "degraded":
                        events.emit(
                            "scheduler.updated",
                            {
                                "status": "degraded",
                                "last_tick_at": utc_now().isoformat(),
                            },
                        )
                        reported_status = "degraded"
                except PyMongoError:
                    logger.warning("Unable to persist degraded scheduler status")
            except ValidationError:
                logger.error(
                    "Invalid scheduler policy; correct the MongoDB configuration"
                )
            except PyMongoError:
                logger.exception("Scheduler database operation failed; will retry")
            if shutting_down:
                sleep(settings.scheduler_interval_seconds)
            else:
                stop.wait(settings.scheduler_interval_seconds)
        benchmark_jobs.close()
        try:
            stopped_at = utc_now()
            state_repository.report_process(
                SchedulerProcessState(status="stopped", last_tick_at=stopped_at)
            )
            events.emit(
                "scheduler.updated",
                {"status": "stopped", "last_tick_at": stopped_at.isoformat()},
                timestamp=stopped_at,
            )
        except PyMongoError:
            logger.warning("Unable to persist scheduler shutdown status")
        event_redis.close()
    logger.info("Scheduler stopped")


if __name__ == "__main__":
    main()

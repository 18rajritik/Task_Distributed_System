"""Start a worker only after the registry grants its identity."""

import logging
import signal
from threading import Event

import httpx

from ..config import get_settings
from . import heartbeat, registry
from .celery_app import app, get_worker_settings, validate_remote_settings

logger = logging.getLogger(__name__)


def main() -> None:
    settings = get_settings()
    worker = get_worker_settings()
    logging.basicConfig(level=settings.log_level)
    validate_remote_settings(settings, worker)
    stop = Event()
    previous = {
        signum: signal.signal(signum, lambda *_: stop.set())
        for signum in (signal.SIGTERM, signal.SIGINT)
    }
    heartbeat.initialize_identity()
    registration = heartbeat.worker_registration()
    acquired = False
    delay = 1
    with heartbeat.registry_http() as http:
        control = registry.RegistrationClient(http)
        try:
            while not stop.is_set():
                try:
                    control.register(registration)
                    acquired = True
                    break
                except (httpx.RequestError, registry.TemporaryFailure):
                    logger.warning(
                        "Worker %s registration unavailable; retrying in %ss",
                        worker.worker_id,
                        delay,
                    )
                    stop.wait(delay)
                    delay = min(delay * 2, 15)

            for signum, handler in previous.items():
                signal.signal(signum, handler)
            if acquired and not stop.is_set():
                app.worker_main(
                    [
                        "worker",
                        "--pool=prefork",
                        f"--hostname={worker.worker_id}@%h",
                        f"--queues={worker.worker_queue}",
                        f"--concurrency={worker.worker_concurrency}",
                        f"--loglevel={settings.log_level}",
                    ]
                )
        finally:
            if acquired:
                try:
                    control.offline(registration)
                except (
                    httpx.HTTPError,
                    registry.Superseded,
                    registry.TemporaryFailure,
                ):
                    logger.warning(
                        "Worker %s deregistration will fall back to heartbeat expiry",
                        worker.worker_id,
                    )


if __name__ == "__main__":
    main()

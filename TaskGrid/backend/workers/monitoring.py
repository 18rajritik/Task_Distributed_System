"""Sample the worker process tree with container-aware denominators."""

from dataclasses import dataclass
from pathlib import Path

import psutil

CGROUP = Path("/sys/fs/cgroup")


def _read(path: str) -> str:
    try:
        return (CGROUP / path).read_text(encoding="ascii").strip()
    except OSError:
        return ""


def _cpu_quota() -> float | None:
    v2 = _read("cpu.max").split()
    try:
        quota, period = v2 or (
            _read("cpu/cpu.cfs_quota_us"),
            _read("cpu/cpu.cfs_period_us"),
        )
        if quota and period and quota != "max" and int(quota) > 0 and int(period) > 0:
            return int(quota) / int(period)
    except ValueError:
        return None
    return None


def _memory_limit() -> int | None:
    value = _read("memory.max") or _read("memory/memory.limit_in_bytes")
    try:
        limit = int(value)
    except ValueError:
        return None
    return limit if 0 < limit < (1 << 60) else None


@dataclass(frozen=True)
class ResourceSample:
    cpu_usage: float | None = None
    memory_usage: float | None = None
    memory_rss_bytes: int | None = None
    memory_limit_bytes: int | None = None


class ProcessMonitor:
    """Report CPU and summed RSS for the Celery parent and its live children."""

    def __init__(self) -> None:
        self.root = psutil.Process()
        self.previous: dict[int, psutil.Process] = {}

    def sample(self) -> ResourceSample:
        try:
            processes = [self.root, *self.root.children(recursive=True)]
        except psutil.Error:
            return ResourceSample()
        current = {}
        cpu = 0.0
        rss = 0
        cpu_observed = False
        rss_observed = False
        for process in processes:
            try:
                cached = self.previous.get(process.pid)
                same_process = cached is not None and cached == process
                sampler = cached if same_process else process
                usage = sampler.cpu_percent()
                if same_process:
                    cpu += usage
                    cpu_observed = True
                current[process.pid] = sampler
                rss += sampler.memory_info().rss
                rss_observed = True
            except psutil.Error:
                continue
        self.previous = current

        try:
            cores = len(self.root.cpu_affinity())
        except (AttributeError, NotImplementedError, psutil.Error):
            cores = psutil.cpu_count() or 1
        quota = _cpu_quota()
        effective_cores = min(cores or 1, quota) if quota is not None else cores or 1
        limit = _memory_limit()
        return ResourceSample(
            cpu_usage=min(100.0, cpu / effective_cores) if cpu_observed else None,
            memory_usage=min(100.0, 100 * rss / limit)
            if limit and rss_observed
            else None,
            memory_rss_bytes=rss if rss_observed else None,
            memory_limit_bytes=limit,
        )

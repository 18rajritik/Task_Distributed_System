# Reproducible TaskGrid benchmarks

The benchmark runner submits actual TaskGrid computations and waits for results from MongoDB. It runs FIFO and priority ordering with both Round Robin and Least Loaded. Compare worker counts 1, 2 and 3 in the same experiment, with the same seed, task counts, profiles, per-worker concurrency and baseline worker. Supported counts are 10, 50, 100 and 500. Uniform runs repeat one workload shape. Mixed runs use prime counting, matrix multiplication and array sorting with seeded task sizes and priorities. Each run records a digest of the exact ordered workload.

## Run with Docker Desktop

Use a dedicated MongoDB database and Redis instance, with no API clients submitting other work. Start a separate Compose project from TaskGrid. The benchmark runner refuses database names outside the taskgrid_benchmark_ prefix, locks its dedicated database against another runner, checks the worker roster, and flags runs contaminated by unrelated tasks or policy changes. Keep the project running as you add workers so all cohorts share the same result store.

Create the isolated settings in PowerShell:

~~~powershell
@'
MONGO_DB_NAME=taskgrid_benchmark_local
SCHEDULER_INTERVAL_SECONDS=1
WORKER1_CONCURRENCY=1
WORKER2_CONCURRENCY=1
WORKER3_CONCURRENCY=1
'@ | Set-Content -Encoding ascii .env.benchmark

function bench { docker compose --env-file .env.benchmark -p taskgrid-bench @args }
bench up -d --build mongo redis api scheduler worker1
~~~

Create benchmark-hardware.json using the **actual** machine and container settings. Enter separate profiles for worker1, worker2 and worker3, even when they share one laptop. Each profile uses this shape:

~~~json
{
  "worker1": {
    "machine": "replace with host description",
    "cpu": "replace with CPU model",
    "logical_cpus": 8,
    "ram_gib": 16,
    "container_cpu_limit": null,
    "container_memory_gib": null
  }
}
~~~

Enter the real CPU count and RAM. A null limit means no explicit per-container limit was recorded. Record Docker Desktop VM limits, other workloads on the host, and whether the workers share hardware in the machine description.

~~~powershell
bench cp benchmark-hardware.json scheduler:/tmp/benchmark-hardware.json

$common = @(
  '--experiment', 'taskgrid-demo',
  '--hardware-file', '/tmp/benchmark-hardware.json',
  '--task-counts', '10', '50', '100', '500',
  '--profiles', 'uniform', 'mixed',
  '--seed', '42',
  '--warmups', '1',
  '--repetitions', '3'
)

bench exec -T scheduler python -m backend.services.benchmark run --worker-ids worker1 @common
bench up -d --no-deps worker2
bench exec -T scheduler python -m backend.services.benchmark run --worker-ids worker1 worker2 @common
bench up -d --no-deps worker3
bench exec -T scheduler python -m backend.services.benchmark run --worker-ids worker1 worker2 worker3 @common
~~~

For a shorter first run, set --task-counts to 10 and --profiles to mixed, and use the same change at every worker count. Keep scheduler interval, poll interval, time limits, CPU quotas and hardware assignments consistent. Use a new experiment ID for a materially different deployment. The runner waits for the requested workers to become idle before each repetition and restores the prior policy after the suite if it still owns the policy settings.

~~~powershell
bench exec -T scheduler python -m backend.services.benchmark export --experiment taskgrid-demo --format json --output /tmp/taskgrid-report.json
bench exec -T scheduler python -m backend.services.benchmark export --experiment taskgrid-demo --format csv --output /tmp/taskgrid-report.csv
bench cp scheduler:/tmp/taskgrid-report.json ./taskgrid-report.json
bench cp scheduler:/tmp/taskgrid-report.csv ./taskgrid-report.csv
bench cp scheduler:/tmp/taskgrid-report.summary.csv ./taskgrid-report.summary.csv
~~~

## Read the results

- **Total elapsed time** uses the runner's monotonic clock, from batch insertion to observing the last terminal task. It includes dispatch, queueing, computation and observation delay. **Throughput** divides completed tasks by this elapsed time.
- **Makespan** spans the first execution start to the last terminal transition. **Waiting time** spans batch enqueue to the first execution start. Both use timestamps from one MongoDB server clock. [MongoDB current-date updates](https://www.mongodb.com/docs/manual/reference/operator/update/currentdate/) A makespan is null for an incomplete batch or a batch without an observed start.
- **Average execution time** uses the worker's monotonic duration for each successful task's final attempt. **Worker utilization** divides committed attempt time by measured elapsed time and configured slots. It is task-slot occupancy, excludes lost partial work after a crash, and does not represent CPU utilization.
- **Recovery time** spans a recorded recovery transition to the next observed execution start. This includes retry delay and reassignment. The report gives the number of recovery samples and leaves the mean null when no retry reached execution.
- **Speedup** divides the mean eligible single-worker elapsed time by the multi-worker run's elapsed time. **Efficiency** divides speedup by worker count and multiplies by 100. Matching uses experiment ID, workload digest, scheduling policy, equal per-worker concurrency, identical polling and scheduler intervals, and the same first worker and hardware profile. Speedup is null until that baseline exists. Warm-ups and unsuccessful batches are excluded from the baseline.
- JSON and CSV include raw outcomes and aggregates. Warm-ups remain visible as raw records and are excluded from summaries. Summaries report mean, median, sample standard deviation, range, and sample count. Failed or cancelled tasks are visible in the raw metrics. A topology or isolation failure records a failed run, with partial metrics where available. The runner cancels unstarted tasks from its invalid batch and allows already running tasks to drain.

If a runner process is killed abruptly, first verify that the runner has exited and its batch tasks are terminal before removing its runner document from benchmark_control in the dedicated database. A running record can remain for audit after a hard kill.

## Interface for Member 2

- **Start an experiment** from a background job with BenchmarkRunner.run_suite(experiment, workloads, policies), using the dedicated benchmark database. The call returns one benchmark_id per stored run. Pass the Experiment, Workload and Policy models from backend.models.benchmark.
- **Read status/results** with BenchmarkRepository.get(benchmark_id) or list_experiment(experiment_id). Each run's batch_id equals its benchmark_id. Results are stored in benchmarks; per-task durations and recovery markers remain in tasks for diagnostics.
- **Export** by passing the records to report(records), then export_report(data, destination, format_name). JSON contains runs and summaries. CSV writes the per-run file and a separate .summary.csv file. The calculated ratios are derived from stored runs, so exporting again after a baseline is present fills previously null ratios.

Keep the background runner off the public API process. The existing benchmark route module is reserved for API integration.

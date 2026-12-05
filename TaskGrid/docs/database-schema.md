# MongoDB contract

Store UUIDs as canonical strings, enums as string values and times as UTC BSON dates. Convert UUIDs separately from datetimes when serializing, and omit MongoDB's _id from task and worker records. Log responses expose it as the string id.

| Collection | Record and indexes |
| --- | --- |
| tasks | TaskRecord. Unique task_id. Compound indexes for FIFO, priority, lease recovery and batch lookups. |
| workers | WorkerRecord. Unique worker_id and queue_name. Index on status and last_heartbeat. A restart registers a new instance_id, and heartbeat writes must match that instance. |
| scheduler_config | SchedulerConfig with unique config_id of default. Seed environment defaults on insert only. |
| benchmarks | Unique benchmark_id and batch_id (same value), experiment group, workload digest, policy, worker profiles, run status, UTC timestamps and metrics. Derive progress from tasks with that batch_id. |
| execution_logs | created_at, level, source, message and optional task_id, attempt_id, worker_id and batch_id. Sort newest first by created_at and _id. The repository also reads older entries from logs. |
| system_metrics | Server-timestamped task and worker counts and windowed rates and durations. Sort newest first by created_at and _id. |
| dashboard_events | UUID event_id and typed event envelope. Indexed by timestamp for reconnect replay; monitoring snapshots expire after 30 days and dashboard events after 7 days. |

| From | Allowed next states |
| --- | --- |
| pending | queued, cancelled |
| queued | running, retrying, failed, cancelled |
| running | completed, retrying, failed |
| retrying | queued, cancelled |
| completed, failed, cancelled | Terminal |

Claim with a single conditional update matching task_id and the observed pending or retrying state. Set queued, assigned_worker, a fresh attempt_id, queued_at, updated_at and lease_expires_at together. Reset the previous attempt's timing fields. A worker can begin only if status is queued and worker ID, attempt ID and unexpired lease match. Renewals and result writes require the same checks with running status. A zero-match write indicates a lost race. [MongoDB atomic writes](https://www.mongodb.com/docs/manual/tutorial/model-data-for-atomic-operations/)

Recovery matches the observed status and attempt and verifies the lease has expired. Increment retry_count when transitioning to retrying, set retry_not_before according to the automatic retry delay, and clear assignment, attempt and lease. When retry_count already equals max_retries, transition to failed. On terminal transitions set completed_at and clear the lease. Retain the last assignment and attempt for diagnostics. Waiting time runs from submission to attempt start. Execution time runs from attempt start to finish. Running tasks cannot be cancelled under this contract.

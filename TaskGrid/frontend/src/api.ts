export const API = (import.meta.env.VITE_API_URL || '').replace(/\/$/, '')
export const WS = import.meta.env.VITE_WS_URL || `${location.protocol === 'https:' ? 'wss:' : 'ws:'}//${location.host}/ws/monitor`

export type Task = { task_id: string; task_type: string; payload: Record<string, unknown>; priority: number; status: string; assigned_worker?: string | null; attempt_id?: string | null; retry_count: number; max_retries: number; created_at: string; queued_at?: string | null; started_at?: string | null; completed_at?: string | null; execution_time_ms?: number | null; waiting_time_ms?: number | null; result?: unknown; error_message?: string | null; batch_id?: string | null }
export type Worker = { worker_id: string; instance_id: string; hostname?: string; queue_name?: string; status: string; concurrency: number; active_tasks: number; queued_tasks?: number | null; completed_tasks?: number; failed_tasks?: number; cpu_usage?: number | null; memory_usage?: number | null; last_heartbeat: string; supported_task_types?: string[] }
export type Metrics = { total_tasks: number; pending_tasks: number; queued_tasks: number; running_tasks: number; completed_tasks: number; failed_tasks: number; retrying_tasks: number; online_workers: number; offline_workers: number; queue_depth: number; completed_per_second: number; average_execution_ms?: number | null; average_waiting_ms?: number | null; worker_counts?: Record<string, number>; task_counts?: Record<string, number> }
export type Page<T> = { items: T[]; next_cursor?: string | null }
export async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const response = await fetch(`${API}${path}`, { ...init, headers: { 'Content-Type': 'application/json', ...init?.headers } })
  if (!response.ok) {
    const body = await response.json().catch(() => null)
    throw new Error(body?.detail || `Request failed (${response.status})`)
  }
  if (response.status === 204) return undefined as T
  return response.json() as Promise<T>
}
export const query = (values: Record<string, string | undefined>) => {
  const params = new URLSearchParams()
  Object.entries(values).forEach(([key, value]) => { if (value) params.set(key, value) })
  return params.toString() ? `?${params}` : ''
}

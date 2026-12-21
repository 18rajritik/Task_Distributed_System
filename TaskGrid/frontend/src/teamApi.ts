import { API } from './api'

export const statuses = ['To Do', 'In Progress', 'In Review', 'Done'] as const
export type Status = typeof statuses[number]
export interface User { id: string; name: string; email?: string; member_id?: string }
export interface Session { token: string; expires_at: string }
export interface Member { user_id: string; member_id?: string; email?: string; name: string; role: 'lead' | 'member'; capacity: number | null; skills: string[] }
export interface Project { id: string; name: string; timezone: string; members: Member[] }
export interface Invite { id: string; project_id: string; project_name: string }
export interface TaskInput {
  title: string
  description: string
  assignee: string | null
  due_at: string
  priority: number
  estimated_hours: number | null
  status: Status
  blocker: string
  dependencies: string[]
  required_skill: string | null
  task_kind?: 'human' | 'compute' | 'hybrid'
  compute_task_id?: string | null
  compute_task_type?: string | null
  compute_payload?: Record<string, unknown>
  version?: number
}
export interface Task extends TaskInput { id: string; project_id: string; blocked: boolean }
export interface Activity { actor_id: string; task_id: string; at: string; changes: Record<string, { from: unknown; to: unknown }> }
export interface Candidate { user_id: string; name: string; remaining_hours: number | null; reason: string }
export interface Suggestion { candidates: Candidate[]; recommended: Candidate | null; message: string }
export interface ChatMessage { id: string; author_id: string; author_name: string; body: string; created_at: string }
export interface TaskComment { id: string; project_id: string; task_id: string; author_id: string; author_name: string; body: string; mention_member_ids: string[]; created_at: string; updated_at: string; deleted_at?: string | null }
export interface Notification { id: string; recipient: string; event_id: string; kind: string; title: string; body: string; project_id?: string | null; task_id?: string | null; comment_id?: string | null; read_at?: string | null; attempts: number; dead_letter: boolean; created_at: string }

export class TeamError extends Error {
  constructor(public readonly status: number, message: string) { super(message) }
}

export async function teamRequest<T>(path: string, token?: string | null, method = 'GET', body?: unknown, idempotencyKey?: string): Promise<T> {
  const headers = new Headers({ Accept: 'application/json' })
  if (token) headers.set('Authorization', 'Bearer ' + token)
  if (body !== undefined) headers.set('Content-Type', 'application/json')
  if (idempotencyKey) headers.set('Idempotency-Key', idempotencyKey)
  const response = await fetch(API + '/api/team' + path, {
    method, headers, body: body === undefined ? undefined : JSON.stringify(body),
  })
  const payload = await response.json().catch(() => null)
  if (!response.ok) {
    const error = payload?.error ?? payload
    const issues = Array.isArray(error?.issues)
      ? error.issues.map((issue: { field: string; message: string }) => issue.field + ': ' + issue.message).join('; ')
      : ''
    throw new TeamError(response.status, issues || error?.message ||
      (typeof error?.detail === 'string' ? error.detail : 'Request failed (' + response.status + ').'))
  }
  if (payload === null) throw new TeamError(response.status, 'The team API returned an unexpected response. Check VITE_API_URL.')
  return payload as T
}

export function weekStart(date: Date, zone: string): string {
  const parts = new Intl.DateTimeFormat('en-CA', {
    timeZone: zone, year: 'numeric', month: '2-digit', day: '2-digit',
  }).formatToParts(date)
  const number = (type: Intl.DateTimeFormatPartTypes) => Number(parts.find(part => part.type === type)?.value)
  const day = new Date(Date.UTC(number('year'), number('month') - 1, number('day')))
  day.setUTCDate(day.getUTCDate() - (day.getUTCDay() + 6) % 7)
  return day.toISOString().slice(0, 10)
}

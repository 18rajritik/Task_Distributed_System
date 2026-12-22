import { useCallback, useEffect, useRef, useState, type FormEvent } from 'react'
import { AlertTriangle, Boxes, CalendarDays, CheckCircle2, ChevronRight, CircleAlert, ClipboardList, Clock3, LayoutGrid, LogOut, MessageCircle, RefreshCw, Send, Users } from 'lucide-react'
import { statuses, TeamError, teamRequest, weekStart, type Activity, type ChatMessage, type Invite, type Notification, type Project, type Session, type Status, type Suggestion, type Task, type TaskComment, type TaskInput, type User } from './teamApi'
import './team.css'
import './chat.css'

type Screen = 'My Work' | 'Projects' | 'Workload' | 'Deadlines' | 'Activity' | 'Chat' | 'System Health'
type Data = { me: User; projects: Project[]; invites: Invite[]; mine: Task[]; tasks: Task[] }
const screens = [
  ['My Work', ClipboardList], ['Projects', LayoutGrid], ['Workload', Users], ['Chat', MessageCircle],
  ['Deadlines', CalendarDays], ['Activity', RefreshCw], ['System Health', CircleAlert],
] as const
const key = 'taskgrid-team-session'
const zone = Intl.DateTimeFormat().resolvedOptions().timeZone
const pp = (id: string) => '/projects/' + encodeURIComponent(id)
const tp = (task: Task) => pp(task.project_id) + '/tasks/' + encodeURIComponent(task.id)
const displayError = (e: unknown) => e instanceof Error ? e.message : 'Something went wrong. Try again.'
const readSession = (): Session | null => {
  try { return JSON.parse(sessionStorage.getItem(key) ?? 'null') as Session | null }
  catch { return null }
}

type CollaborationHint = { kind: 'viewing' | 'editing' | 'typing'; member_id: string; target: string; last_seen: string }
function Chat({ project, messages, loading, presence, collab, signal, send }: { project: Project; messages: ChatMessage[]; loading: boolean; presence: Record<string, string>; collab: CollaborationHint[]; signal: (kind: CollaborationHint['kind'], target: string) => void; send: (body: string) => Promise<void> }) {
  const [body, setBody] = useState('')
  const [busy, setBusy] = useState(false)
  async function submit(e: FormEvent) {
    e.preventDefault()
    const value = body.trim()
    if (!value || busy) return
    setBusy(true)
    try { await send(value); setBody('') } finally { setBusy(false) }
  }
  return <section className="team-surface team-chat" aria-label={`${project.name} team chat`}>
    <header className="team-board-head"><div><h2>Team chat</h2><p className="team-muted">A private conversation for {project.name} members.</p><div className="team-presence-list" aria-label="Team presence">{project.members.map(member => { const memberId = member.member_id ?? member.user_id; const seen = presence[memberId]; return <span key={memberId} className={seen ? 'online' : ''}><i aria-hidden="true" />{member.name}: {seen ? `online · ${new Date(seen).toLocaleTimeString()}` : 'offline'}</span> })}</div></div><span className="team-pill">{Object.keys(presence).length}/{project.members.length} online</span></header>
    <div className="team-chat-list" role="log" aria-live="polite" aria-label="Project messages">
      {loading && <p className="team-muted">Loading messages…</p>}
      {!loading && !messages.length && <p className="team-empty">No messages yet. Start the conversation with your team.</p>}
      {messages.map(message => <article className="team-chat-message" key={message.id}><div className="team-chat-avatar" aria-hidden="true">{message.author_name.slice(0, 1).toUpperCase()}</div><div><div className="team-chat-meta"><strong>{message.author_name}</strong><time dateTime={message.created_at}>{new Date(message.created_at).toLocaleString()}</time></div><p>{message.body}</p></div></article>)}
    </div>
    {collab.some(item => item.kind === 'typing' && item.target === 'chat') && <p className="team-muted" role="status">Someone is typing…</p>}
    <form className="team-chat-compose" onSubmit={submit}><label className="sr-only" htmlFor="team-chat-message">Message</label><textarea id="team-chat-message" value={body} onChange={e => { setBody(e.target.value); signal('typing', 'chat') }} maxLength={4000} rows={2} placeholder="Write a message to your team…" required /><button className="team-primary" disabled={busy || !body.trim()}><Send size={15} />{busy ? 'Sending…' : 'Send'}</button></form>
  </section>
}

function NotificationCenter({ items, close, markRead, markUnread, readAll }: { items: Notification[]; close: () => void; markRead: (id: string) => Promise<void>; markUnread: (id: string) => Promise<void>; readAll: () => Promise<void> }) {
  return <aside className="notification-center" aria-label="Notifications"><header><strong>Notifications</strong><button onClick={close} aria-label="Close notifications">×</button></header>{items.length === 0 && <p className="team-empty">No notifications yet.</p>}{items.map(item => <article className={item.read_at ? 'notification read' : 'notification'} key={item.id}><strong>{item.title}</strong><p>{item.body}</p><time dateTime={item.created_at}>{new Date(item.created_at).toLocaleString()}</time><button onClick={() => void (item.read_at ? markUnread(item.id) : markRead(item.id))}>{item.read_at ? 'Mark unread' : 'Mark read'}</button></article>)}{items.length > 0 && <button className="team-link" onClick={() => void readAll()}>Mark all read</button>}</aside>
}

function SystemHealth({ token }: { token: string }) {
  const [health, setHealth] = useState<any>(); const [error, setError] = useState('')
  const load = useCallback(async () => { try { setHealth(await teamRequest('/system-health', token)); setError('') } catch (e) { setError(e instanceof TeamError && e.status === 403 ? 'System Health is restricted to configured administrators. Ask an administrator to add your email to HEALTH_ADMIN_EMAILS.' : displayError(e)) } }, [token])
  useEffect(() => { void load(); const timer = window.setInterval(() => void load(), 5000); return () => window.clearInterval(timer) }, [load])
  if (error) return <section className="team-surface team-error" role="alert">{error}</section>
  if (!health) return <section className="team-surface team-muted">Loading system health…</section>
  const checks = [['Leader', health.leader], ['Queue', health.queue_length], ['Workers', health.workers], ['Redis', health.redis], ['MongoDB', health.mongodb], ['WebSockets', health.websocket_connections]]
  const simulate = async (action: string) => { if (!window.confirm(`Run demo simulation: ${action}?`)) return; try { await teamRequest('/system-health/simulate', token, 'POST', { action, target: '' }); await load() } catch (e) { setError(displayError(e)) } }
  return <section className="team-surface"><div className="team-board-head"><div><h2>System Health</h2><p className="team-muted">Admin-only live infrastructure status. Refreshes every 5 seconds.</p></div><button onClick={() => void load()}>Refresh</button></div>{health.demo_mode && <section className="team-note"><strong>Demo simulation</strong><p>Short-lived fault flags only; no Docker or process access.</p><div className="team-actions">{['pause_worker', 'delay_heartbeat', 'force_timeout', 'stop_scheduler', 'recover_worker'].map(action => <button key={action} onClick={() => void simulate(action)}>{action.replaceAll('_', ' ')}</button>)}</div></section>}<div className="team-health-grid">{checks.map(([name, item]: any) => <article className="team-health-card" key={name}><strong>{name}</strong><span className={`team-health-${item.status}`}>{item.status}</span>{item.detail && <small>{item.detail}</small>}</article>)}</div><h3>Backend instances</h3>{!health.instances.length ? <p className="team-empty">No backend heartbeat is currently visible.</p> : <ul>{health.instances.map((item: any) => <li key={item.id}>{item.id} · {item.status} · {new Date(item.last_heartbeat).toLocaleTimeString()}</li>)}</ul>}</section>
}

function HistoricalReplay({ project, token }: { project: Project; token: string }) {
  const [at, setAt] = useState(new Date().toISOString().slice(0, 16)); const [result, setResult] = useState<any>(); const [error, setError] = useState('')
  async function replay() { try { setError(''); setResult(await teamRequest(`${pp(project.id)}/replay?at=${encodeURIComponent(new Date(at).toISOString())}`, token)) } catch (e) { setError(displayError(e)) } }
  return <section className="team-surface"><div className="team-board-head"><div><h3>Historical board replay</h3><p className="team-muted">Read-only reconstruction. Complete history starts at the recorded baseline.</p></div><label>Time<input type="datetime-local" value={at} onChange={e => setAt(e.target.value)} /></label><button onClick={() => void replay()}>Replay</button></div>{error && <p className="team-error" role="alert">{error}</p>}{result && <p className="team-note">Read-only board at {new Date(result.at).toLocaleString()} · history complete from {new Date(result.complete_from).toLocaleString()} · {result.tasks.length} tasks · {result.events.length} events</p>}</section>
}

function DependencyGraph({ project, token }: { project: Project; token: string }) {
  const [graph, setGraph] = useState<any>(); const [error, setError] = useState('')
  useEffect(() => { teamRequest(`${pp(project.id)}/dependency-graph`, token).then(setGraph).catch(e => setError(displayError(e))) }, [project.id, token])
  if (error) return <section className="team-surface team-error">{error}</section>
  if (!graph) return <section className="team-surface team-muted">Loading dependency graph…</section>
  const critical = new Set(graph.critical_path)
  return <section className="team-surface"><h3>Dependencies and critical path</h3><p className="team-muted">Critical path: {graph.critical_hours === null ? 'Unavailable because estimates are missing.' : `${graph.critical_hours} hours`}</p>{graph.missing_estimates.length > 0 && <p className="team-note">Missing estimates: {graph.missing_estimates.length}. Add estimates to calculate the complete path.</p>}<div className="team-dependency-list" role="list">{graph.nodes.map((node: any) => <article key={node.id} className={critical.has(node.id) ? 'team-dependency critical' : node.blocked ? 'team-dependency blocked' : 'team-dependency'} role="listitem"><strong>{node.title}</strong><span>{node.status} · {node.estimated_hours === null ? 'Estimate missing' : `${node.estimated_hours} h`}</span>{critical.has(node.id) && <b>Critical path</b>}{node.blocked && <b>Blocked</b>}</article>)}</div><p className="team-muted">Bottlenecks: {graph.bottlenecks.map((id: string) => graph.nodes.find((node: any) => node.id === id)?.title).filter(Boolean).join(', ') || 'None'}</p></section>
}

function Auth({ onSession, expired }: { onSession: (s: Session) => void; expired: boolean }) {
  const [email, setEmail] = useState('')
  const [sent, setSent] = useState(false)
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState('')
  async function submit(e: FormEvent<HTMLFormElement>) {
    e.preventDefault()
    const code = new FormData(e.currentTarget).get('code')
    setBusy(true)
    setError('')
    try {
      if (sent) {
        onSession(await teamRequest<Session>('/auth/otp/verify', undefined, 'POST', { email, code }))
      } else {
        await teamRequest('/auth/otp', undefined, 'POST', { email })
        setSent(true)
      }
    } catch (err) { setError(displayError(err)) }
    finally { setBusy(false) }
  }
  return <main className="team-auth team">
    <div className="team-auth-wrap">
      <div className="team-brand"><Boxes size={22} /> TaskGrid</div>
      <section className="team-surface">
        <h1>{sent ? 'Enter your email code' : 'Sign in with email'}</h1>
        <p className="team-muted">Plan projects and track work with your team.</p>
        {expired && <p className="team-note" role="status">Your session expired. Sign in again.</p>}
        {sent && <p role="status">Check {email} for your one-time code.</p>}
        {error && <p className="team-error" role="alert">{error}</p>}
        <form className="team-form" onSubmit={submit}>
          <label>Email<input value={email} onChange={e => setEmail(e.target.value)} readOnly={sent || busy} type="email" autoComplete="email" required /></label>
          {sent && <label>Email code<input name="code" inputMode="numeric" autoComplete="one-time-code" pattern="[0-9]{6,10}" required autoFocus /></label>}
          <button className="team-primary" disabled={busy}>{busy ? 'Working...' : sent ? 'Verify and sign in' : 'Send email code'}</button>
        </form>
        {sent && <button className="team-link" disabled={busy} onClick={() => { setSent(false); setError('') }}>Request another code or change email</button>}
      </section>
    </div>
  </main>
}

export default function TeamApp() {
  const [session, setSession] = useState(readSession)
  const [expired, setExpired] = useState(false)
  const end = useCallback((expiredSession = false) => {
    sessionStorage.removeItem(key)
    setExpired(expiredSession)
    setSession(null)
  }, [])
  useEffect(() => {
    if (!session) return
    const remaining = Date.parse(session.expires_at) - Date.now()
    const timer = window.setTimeout(() => end(true), Math.max(0, remaining))
    return () => window.clearTimeout(timer)
  }, [session])
  if (!session) return <Auth expired={expired} onSession={s => { sessionStorage.setItem(key, JSON.stringify(s)); setSession(s) }} />
  return <Workspace key={session.token} session={session} signOut={end} />
}

function Workspace({ session, signOut }: { session: Session; signOut: (expired?: boolean) => void }) {
  const token = session.token
  const [screen, setScreen] = useState<Screen>('My Work')
  const [data, setData] = useState<Data>()
  const [loading, setLoading] = useState(true)
  const [error, setError] = useState('')
  const [projectId, setProjectId] = useState('')
  const [active, setActive] = useState<string>()
  const [create, setCreate] = useState(false)
  const [busy, setBusy] = useState(false)
  const [activity, setActivity] = useState<Activity[]>([])
  const [activityError, setActivityError] = useState('')
  const [activityLoading, setActivityLoading] = useState(false)
  const [revision, setRevision] = useState(0)
  const [inviteSent, setInviteSent] = useState(false)
  const [navOpen, setNavOpen] = useState(false)
  const [messages, setMessages] = useState<ChatMessage[]>([])
  const [presence, setPresence] = useState<Record<string, string>>({})
  const [collab, setCollab] = useState<CollaborationHint[]>([])
  const socketRef = useRef<WebSocket | undefined>(undefined)
  const [chatLoading, setChatLoading] = useState(false)
  const [notifications, setNotifications] = useState<Notification[]>([])
  const [unreadNotifications, setUnreadNotifications] = useState(0)
  const [notificationsOpen, setNotificationsOpen] = useState(false)
  const [conflict, setConflict] = useState(false)
  const refreshGeneration = useRef(0)
  const errorAlert = useRef<HTMLDivElement>(null)
  const project = data?.projects.find(p => p.id === projectId) ?? data?.projects[0]
  const selected = data?.tasks.find(t => t.id === active)
  const selectedProject = data?.projects.find(p => p.id === selected?.project_id)
  const activityProject = selectedProject?.id ?? project?.id
  const isLead = project?.members.some(m => m.user_id === data?.me.id && m.role === 'lead') ?? false
  const projectTasks = data?.tasks.filter(t => t.project_id === project?.id) ?? []
  const loadMessages = useCallback(async () => {
    if (!project) { setMessages([]); return }
    setChatLoading(true)
    try { setMessages(await teamRequest<ChatMessage[]>(pp(project.id) + '/messages', token)) }
    catch (err) { if (err instanceof TeamError && err.status === 401) signOut(true); else setError(displayError(err)) }
    finally { setChatLoading(false) }
  }, [project?.id, token, signOut])
  useEffect(() => { if (screen === 'Chat') void loadMessages() }, [screen, loadMessages, revision])
  useEffect(() => {
    if (!project || screen !== 'Chat') { setPresence({}); return }
    let socket: WebSocket | undefined
    let retry = 1000
    let stopped = false
    let timer: number | undefined
    const connect = () => {
      if (stopped) return
      const protocol = window.location.protocol === 'https:' ? 'wss' : 'ws'
      socket = new WebSocket(`${protocol}://${window.location.host}/ws/team/${encodeURIComponent(project.id)}?token=${encodeURIComponent(token)}`)
      socket.onopen = () => { retry = 1000; void loadMessages() }
      socket.onmessage = event => {
        try {
          const value = JSON.parse(event.data) as { event_type?: string; members?: Array<{ member_id: string; last_seen: string }> }
          if (value.event_type === 'presence.snapshot' && value.members) setPresence(Object.fromEntries(value.members.map(member => [member.member_id, member.last_seen])))
          if (value.event_type === 'collaboration.snapshot') setCollab((value as unknown as { items: CollaborationHint[] }).items ?? [])
        } catch { /* Ignore malformed events and keep the last valid snapshot. */ }
      }
      socket.onclose = () => { if (!stopped) { timer = window.setTimeout(connect, retry); retry = Math.min(retry * 2, 15000) } }
      socket.onerror = () => socket?.close()
    }
    connect()
    socketRef.current = socket
    return () => { stopped = true; if (timer) window.clearTimeout(timer); socket?.close(); socketRef.current = undefined; setPresence({}); setCollab([]) }
  }, [project?.id, screen, token, loadMessages])

  const refresh = useCallback(async () => {
    const generation = ++refreshGeneration.current
    try {
      const [me, projects, invites, mine, notificationItems, unread] = await Promise.all([
        teamRequest<User>('/auth/me', token), teamRequest<Project[]>('/projects', token),
        teamRequest<Invite[]>('/invitations', token), teamRequest<Task[]>('/my-work', token),
        teamRequest<Notification[]>('/notifications?limit=20', token), teamRequest<{ count: number }>('/notifications/unread-count', token),
      ])
      const tasks = (await Promise.all(projects.map(p => teamRequest<Task[]>(pp(p.id) + '/tasks', token)))).flat()
      if (generation !== refreshGeneration.current) return
      setData({ me, projects, invites, mine, tasks })
      setNotifications(notificationItems); setUnreadNotifications(unread.count)
      setError('')
      setRevision(r => r + 1)
    } catch (err) {
      if (generation !== refreshGeneration.current) return
      if (err instanceof TeamError && err.status === 401) signOut(true)
      else setError(displayError(err))
    } finally { if (generation === refreshGeneration.current) setLoading(false) }
  }, [token, signOut])
  useEffect(() => {
    void refresh()
    function visible() { if (document.visibilityState === 'visible') void refresh() }
    document.addEventListener('visibilitychange', visible)
    window.addEventListener('focus', visible)
    const timer = window.setInterval(visible, 30000)
    return () => {
      document.removeEventListener('visibilitychange', visible)
      window.removeEventListener('focus', visible)
      window.clearInterval(timer)
      refreshGeneration.current += 1
    }
  }, [refresh])
  useEffect(() => {
    let pendingG = false
    const onKey = (event: KeyboardEvent) => {
      const target = event.target as HTMLElement
      if (target.isContentEditable || ['INPUT', 'TEXTAREA', 'SELECT'].includes(target.tagName)) return
      if ((event.ctrlKey || event.metaKey) && event.key.toLowerCase() === 'k') { event.preventDefault(); setScreen('Projects') }
      if (event.key.toLowerCase() === 'n') { setScreen('Projects'); setCreate(true) }
      if (event.key.toLowerCase() === 'r') { void refresh() }
      if (event.key.toLowerCase() === 'g') { pendingG = true; window.setTimeout(() => { pendingG = false }, 800); return }
      if (pendingG && event.key.toLowerCase() === 'p') { setScreen('Projects'); pendingG = false }
      if (pendingG && event.key.toLowerCase() === 'c') { window.location.href = '?workspace=compute'; pendingG = false }
    }
    window.addEventListener('keydown', onKey)
    return () => window.removeEventListener('keydown', onKey)
  }, [refresh])
  useEffect(() => {
    let alive = true
    setActivity([])
    setActivityError('')
    if (!activityProject || (!active && screen !== 'Activity')) return
    setActivityLoading(true)
    teamRequest<Activity[]>(pp(activityProject) + '/activity', token)
      .then(events => { if (alive) setActivity(events) })
      .catch(err => {
        if (!alive) return
        if (err instanceof TeamError && err.status === 401) signOut(true)
        else setActivityError(displayError(err))
      }).finally(() => { if (alive) setActivityLoading(false) })
    return () => { alive = false }
  }, [activityProject, screen, active, revision, token, signOut])

  async function action(work: () => Promise<unknown>, after?: () => void) {
    setBusy(true)
    try { await work(); after?.(); await refresh() }
    catch (err) {
      if (err instanceof TeamError && err.status === 401) signOut(true)
      else {
        if (err instanceof TeamError && err.status === 409) setConflict(true)
        else setError(displayError(err))
        window.requestAnimationFrame(() => errorAlert.current?.focus())
      }
    } finally { setBusy(false) }
  }

  function openTask(id: string) {
    setActive(id)
    window.requestAnimationFrame(() => document.getElementById('team-task-detail')?.focus())
  }

  function navigate(next: Screen) { setScreen(next); setActive(undefined); setCreate(false); setNavOpen(false) }
  return <div className="team team-shell">
    <aside id="team-sidebar" className={'sidebar team-sidebar ' + (navOpen ? 'open' : '')}>
      <div className="team-brand"><Boxes size={22} /> TaskGrid</div>
      <nav aria-label="Team workspace">
        {screens.map(([label, Icon]) => <button key={label} aria-current={screen === label ? 'page' : undefined} onClick={() => navigate(label)}><Icon size={17} />{label}</button>)}
      </nav>
    </aside>
    {navOpen && <button className="scrim" aria-label="Close menu" onClick={() => setNavOpen(false)} />}
    <div className="main-area">
      <header className="team-top">
        <button className="mobile-menu" aria-label="Toggle navigation" aria-expanded={navOpen} aria-controls="team-sidebar" onClick={() => setNavOpen(!navOpen)}>Menu</button>
        <span className="team-breadcrumb">Workspace <ChevronRight size={14} /> {screen}</span>
        <div className="team-top-notifications"><button className="notification-bell" aria-label={`${unreadNotifications} unread notifications`} onClick={() => setNotificationsOpen(value => !value)}>🔔{unreadNotifications > 0 && <span>{unreadNotifications}</span>}</button>{notificationsOpen && <NotificationCenter items={notifications} close={() => setNotificationsOpen(false)} markRead={async id => { await teamRequest('/notifications/' + encodeURIComponent(id) + '/read', token, 'POST'); await refresh() }} markUnread={async id => { await teamRequest('/notifications/' + encodeURIComponent(id) + '/unread', token, 'POST'); await refresh() }} readAll={async () => { await teamRequest('/notifications/read-all', token, 'POST'); await refresh() }} />}</div><div className="team-top-user"><span>{data?.me.name}</span><small>Session ends {new Date(session.expires_at).toLocaleTimeString([], { hour: 'numeric', minute: '2-digit' })}</small></div>
        <button onClick={() => signOut()}><LogOut size={15} /> Sign out</button>
      </header>
      <main className="team-page">
        <header className="team-heading"><h1>{screen}</h1><button onClick={() => void refresh()}><RefreshCw size={15} /> Refresh</button></header>
        {error && <div className="team-error" role="alert" tabIndex={-1} ref={errorAlert}><CircleAlert size={18} />{error} <button onClick={() => void refresh()}>Retry</button></div>}
        {conflict && <div className="team-error" role="alert"><strong>This task changed elsewhere.</strong><span>Reload the latest version before saving.</span><button onClick={() => { setConflict(false); void refresh() }}>Reload latest</button><button onClick={() => setConflict(false)}>Keep editing</button></div>}
        {loading && <p className="team-muted" role="status">Loading workspace...</p>}
        {data && <>
          {screen === 'My Work' && <>
            {data.invites.length > 0 && <section className="team-surface team-invitations"><h2>Invitations</h2>
              {data.invites.map(invite => <div className="team-row" key={invite.id}><strong>{invite.project_name}</strong><button className="team-primary" disabled={busy} onClick={() => void action(async () => { await teamRequest<Project>('/invitations/' + encodeURIComponent(invite.id) + '/accept', token, 'POST') })}>Accept invitation</button></div>)}
            </section>}
            <section className="team-surface"><h2>Assigned to you</h2>
              <TaskList tasks={data.mine} projects={data.projects} open={openTask} empty="You have no assigned tasks." />
            </section>
          </>}
          {screen === 'Projects' && <section className="team-surface"><h2>New project</h2>
            <form className="team-inline" onSubmit={e => {
              e.preventDefault()
              const form = e.currentTarget
              const fields = new FormData(form)
              void action(async () => {
                const template = String(fields.get('template') ?? '')
                const p = template ? await teamRequest<Project>('/projects/from-template', token, 'POST', { name: fields.get('name'), timezone: fields.get('timezone'), template, start_date: new Date(String(fields.get('start_date'))).toISOString() }, crypto.randomUUID()) : await teamRequest<Project>('/projects', token, 'POST', { name: fields.get('name'), timezone: fields.get('timezone') })
                setProjectId(p.id)
                setActive(undefined)
                setCreate(false)
                form.reset()
              })
            }}><label>Project name<input name="name" required maxLength={140} /></label><label>Template<select name="template"><option value="">Blank project</option><option value="software_sprint">Software sprint</option><option value="distributed_data_processing">Distributed data processing</option><option value="research">Research</option><option value="ml_pipeline">ML pipeline</option><option value="incident_response">Incident response</option><option value="course_project">Course project</option></select></label><label>Start date<input name="start_date" type="date" defaultValue={new Date().toISOString().slice(0, 10)} /></label><label>Time zone<input name="timezone" defaultValue={zone} required /></label><button className="team-primary" disabled={busy}>Create project</button></form>
          </section>}
          {screen !== 'My Work' && screen !== 'Deadlines' && (project ? <label className="team-project-select">Project
            <select value={project.id} onChange={e => { setProjectId(e.target.value); setActive(undefined); setCreate(false) }}>
              {data.projects.map(p => <option key={p.id} value={p.id}>{p.name}</option>)}
            </select>
          </label> : <p className="team-muted">Create a project or accept an invitation to get started.</p>)}

          {project && screen === 'Projects' && <>
            <div className="team-board-head"><h2>{project.name}</h2><span className="team-muted">{isLead ? 'Project lead' : 'Project member'} &middot; {project.timezone}</span>
              {isLead && <button className="team-primary" onClick={() => { setCreate(true); setActive(undefined) }}>New task</button>}
            </div>
            <ProjectDashboard project={project} tasks={projectTasks} />
            {isLead && <form className="team-inline team-invite-form" onSubmit={e => {
              e.preventDefault()
              const form = e.currentTarget
              const email = new FormData(form).get('email')
              void action(() => teamRequest(pp(project.id) + '/invitations', token, 'POST', { email }), () => {
                form.reset()
                setInviteSent(true)
              })
            }}><label>Invite teammate by email<input name="email" type="email" required /></label><button disabled={busy}>Send invitation</button>
              {inviteSent && <span className="team-note" role="status">In-app invitation sent.</span>}
            </form>}
            {create && isLead && <section className="team-surface"><h2>New task</h2><TaskForm key={project.id} project={project} tasks={projectTasks} submit={body => action(() => teamRequest(pp(project.id) + '/tasks', token, 'POST', body), () => setCreate(false))} busy={busy} /><button className="team-link" onClick={() => setCreate(false)}>Cancel</button></section>}
            <ProjectBoard project={project} tasks={projectTasks} allProjects={data.projects} open={openTask} action={action} token={token} />
            <HistoricalReplay project={project} token={token} />
            <DependencyGraph project={project} token={token} />
          </>}
          {project && screen === 'Workload' && <Workload key={project.id} project={project} tasks={projectTasks} userId={data.me.id} userEmail={data.me.email ?? data.me.id} lead={isLead} busy={busy} token={token} update={(id, body) => action(() => teamRequest(pp(project.id) + '/members/' + encodeURIComponent(id), token, 'PUT', body))} />}
          {project && screen === 'Chat' && <Chat project={project} messages={messages} loading={chatLoading} presence={presence} collab={collab} signal={(kind, target) => socketRef.current?.send(JSON.stringify({ kind, target }))} send={async body => { await teamRequest<ChatMessage>(pp(project.id) + '/messages', token, 'POST', { body }); await loadMessages() }} />}
          {screen === 'Deadlines' && <Deadlines data={data} open={openTask} />}
          {screen === 'System Health' && <SystemHealth token={token} />}
          {project && screen === 'Activity' && !selected && <section className="team-surface"><h2>Project activity</h2><History events={activity} project={project} tasks={projectTasks} error={activityError} loading={activityLoading} retry={refresh} /></section>}
          {selected && selectedProject && <TaskDetail key={selected.id} task={selected} project={selectedProject} tasks={data.tasks.filter(t => t.project_id === selectedProject.id)} user={data.me}
            token={token} close={() => setActive(undefined)} events={activity} activityError={activityError} activityLoading={activityLoading} retry={refresh}
            busy={busy} action={action} />}
        </>}
      </main>
    </div>
  </div>
}

function taskFlags(task: Task) {
  const flags: string[] = []
  if (task.blocked) flags.push('Blocked')
  if (task.status !== 'Done') {
    const delta = new Date(task.due_at).getTime() - Date.now()
    if (delta < 0) flags.push('Overdue')
    else if (delta <= 72 * 60 * 60 * 1000) flags.push('Due soon')
  }
  return flags
}

function formatDue(value: string, timezone?: string) {
  return new Intl.DateTimeFormat(undefined, { dateStyle: 'medium', timeStyle: 'short', timeZone: timezone }).format(new Date(value))
}

function TaskList({ tasks, projects, open, empty, compact }: { tasks: Task[]; projects: Project[]; open: (id: string) => void; empty: string; compact?: boolean }) {
  if (!tasks.length) return <p className="team-empty">{empty}</p>
  return <ul className={'team-tasks' + (compact ? ' team-compact' : '')}>{tasks.map(task => {
    const project = projects.find(p => p.id === task.project_id)
    const assignee = project?.members.find(m => m.user_id === task.assignee)
    return <li key={task.id}><button className="team-task" onClick={() => open(task.id)}>
      <span className="team-task-copy"><strong>{task.title}</strong>
        <span className="team-muted">{compact ? (assignee?.name ?? 'Unassigned') : project?.name} &middot; {formatDue(task.due_at, project?.timezone)}</span>
      </span>
      <span className="team-pills">{!compact && <span className="team-pill">{task.status}</span>}{taskFlags(task).map(flag => <span key={flag} className="team-pill team-warning">{flag}</span>)}</span>
      <ChevronRight size={15} />
    </button></li>
  })}</ul>
}

function ProjectBoard({ project, tasks, allProjects, open, action, token }: { project: Project; tasks: Task[]; allProjects: Project[]; open: (id: string) => void; action: Action; token: string }) {
  const [query, setQuery] = useState('')
  const [priority, setPriority] = useState('')
  const [dragged, setDragged] = useState<string>()
  const visible = tasks.filter(task => (!query || `${task.title} ${task.description}`.toLowerCase().includes(query.toLowerCase())) && (!priority || String(task.priority) === priority))
  const done = tasks.filter(t => t.status === 'Done').length
  async function move(task: Task, status: Status) {
    if (task.status === status || task.blocked && status === 'Done') return
    await action(() => teamRequest(pp(project.id) + '/tasks/' + encodeURIComponent(task.id), token, 'PUT', { ...bodyOf(task), status }))
  }
  return <>
    <section className="team-surface team-board-tools"><div className="team-inline"><label>Search tasks<input value={query} onChange={e => setQuery(e.target.value)} placeholder="Search by title or description" /></label><label>Priority<select value={priority} onChange={e => setPriority(e.target.value)}><option value="">All priorities</option>{[1, 2, 3, 4, 5].map(p => <option key={p}>{p}</option>)}</select></label></div><div className="team-progress"><strong>{done}/{tasks.length || 0} completed</strong><span><i style={{ width: `${tasks.length ? done / tasks.length * 100 : 0}%` }} /></span></div></section>
    <section className="team-board" aria-label="Project board">{statuses.map(status => <div className="team-column" key={status} data-status={status} onDragOver={e => e.preventDefault()} onDrop={() => { const task = tasks.find(t => t.id === dragged); if (task) void move(task, status); setDragged(undefined) }}><h3><span className="team-status-dot" />{status}<span className="team-count">{visible.filter(t => t.status === status).length}</span></h3><ul className="team-tasks team-compact">{visible.filter(t => t.status === status).map(task => <li key={task.id} draggable onDragStart={() => setDragged(task.id)}><button className="team-task" onClick={() => open(task.id)}><span className="team-task-copy"><strong>{task.title}</strong><span className="team-muted">Priority {task.priority} · {task.assignee ? allProjects.flatMap(p => p.members).find(m => m.user_id === task.assignee)?.name || 'Assigned' : 'Unassigned'}</span></span><ChevronRight size={15} /></button></li>)}</ul>{!visible.some(t => t.status === status) && <p className="team-empty">No tasks</p>}</div>)}</section>
  </>
}

function ProjectDashboard({ project, tasks }: { project: Project; tasks: Task[] }) {
  const completed = tasks.filter(t => t.status === 'Done').length
  const overdue = tasks.filter(t => t.status !== 'Done' && new Date(t.due_at).getTime() < Date.now()).length
  const blocked = tasks.filter(t => t.blocked).length
  const assignedHours = tasks.reduce((sum, task) => sum + (task.estimated_hours ?? 0), 0)
  const capacity = project.members.reduce((sum, member) => sum + (member.capacity ?? 0), 0)
  const health = overdue > 0 || blocked > 0 || capacity > 0 && assignedHours > capacity ? 'At risk' : 'Healthy'
  const reasons = [overdue && `${overdue} overdue task${overdue === 1 ? '' : 's'}`, blocked && `${blocked} blocked task${blocked === 1 ? '' : 's'}`, capacity > 0 && assignedHours > capacity && 'Team capacity exceeded'].filter(Boolean)
  const cards = [{ label: 'Tasks', value: tasks.length, icon: ClipboardList }, { label: 'Completed', value: completed, icon: CheckCircle2 }, { label: 'Overdue', value: overdue, icon: Clock3 }, { label: 'Blocked', value: blocked, icon: AlertTriangle }, { label: 'Members', value: project.members.length, icon: Users }]
  return <section className="team-dashboard" aria-label={`${project.name} dashboard`}><div className="team-dashboard-cards">{cards.map(({ label, value, icon: Icon }) => <article className="team-dashboard-card" key={label}><Icon size={17} /><span>{label}</span><strong>{value}</strong></article>)}</div><div className="team-dashboard-bottom"><div><div className="team-progress-label"><strong>Completion</strong><span>{tasks.length ? Math.round(completed / tasks.length * 100) : 0}%</span></div><div className="team-progress-track"><i style={{ width: `${tasks.length ? completed / tasks.length * 100 : 0}%` }} /></div></div><div className={`team-health ${health === 'At risk' ? 'risk' : ''}`}><strong>{health}</strong><span>{reasons.length ? reasons.join(' · ') : `No immediate risks in ${project.name}.`}</span></div></div></section>
}

function bodyOf(task: Task, assignee = task.assignee): TaskInput {
  const { title, description, due_at, priority, estimated_hours, status, blocker, dependencies, required_skill } = task
  return { title, description, due_at, priority, estimated_hours, status, blocker, dependencies, required_skill, assignee, task_kind: task.task_kind, compute_task_id: task.compute_task_id, compute_task_type: task.compute_task_type, compute_payload: task.compute_payload, version: task.version }
}

function localInput(iso: string) {
  const date = new Date(iso)
  return new Date(date.getTime() - date.getTimezoneOffset() * 60000).toISOString().slice(0, 16)
}

function TaskForm({ task, project, tasks, submit, busy }: { task?: Task; project: Project; tasks: Task[]; submit: (body: TaskInput) => void; busy: boolean }) {
  return <form className="team-form" onSubmit={e => {
    e.preventDefault()
    const values = new FormData(e.currentTarget)
    const field = (name: string) => String(values.get(name) ?? '')
    const date = field('due_at')
    submit({
      title: field('title').trim(), description: field('description'), assignee: field('assignee') || null,
      due_at: task && localInput(task.due_at) === date ? task.due_at : new Date(date).toISOString(),
      priority: Number(field('priority')), estimated_hours: field('estimated_hours') === '' ? null : Number(field('estimated_hours')),
      status: (field('status') || 'To Do') as Status, blocker: task?.blocker ?? '',
      dependencies: values.getAll('dependencies').map(String), required_skill: field('required_skill').trim() || null,
      task_kind: field('task_kind') as 'human' | 'compute' | 'hybrid',
      compute_task_type: field('compute_task_type') || null,
      compute_payload: (() => { try { return JSON.parse(field('compute_payload') || '{}') } catch { return {} } })(),
    })
  }}>
    <label>Title<input name="title" defaultValue={task?.title} required maxLength={140} /></label>
    <label>Description<textarea name="description" defaultValue={task?.description} maxLength={4000} rows={3} /></label>
    <div className="team-fields">
      <label>Assignee<select name="assignee" id="team-task-assignee" defaultValue={task?.assignee ?? ''}><option value="">Unassigned</option>{project.members.map(m => <option key={m.user_id} value={m.user_id}>{m.name}</option>)}</select></label>
      <label>Due date ({zone})<input name="due_at" type="datetime-local" required defaultValue={task ? localInput(task.due_at) : undefined} /></label>
      <label>Priority<select name="priority" defaultValue={task?.priority ?? 3}>{[1, 2, 3, 4, 5].map(n => <option key={n}>{n}</option>)}</select></label>
      <label>Estimated hours<input name="estimated_hours" type="number" min="0" max="168" step="any" defaultValue={task?.estimated_hours ?? ''} /></label>
      <label>Required skill<input name="required_skill" defaultValue={task?.required_skill ?? ''} maxLength={140} /></label>
      <label>Task type<select name="task_kind" defaultValue={task?.task_kind ?? 'human'}><option value="human">Human</option><option value="compute">Compute</option><option value="hybrid">Hybrid</option></select></label>
      <label>Compute workload<select name="compute_task_type" defaultValue={task?.compute_task_type ?? 'fibonacci'}><option value="fibonacci">Fibonacci</option><option value="prime_count">Prime count</option><option value="factorial">Factorial</option><option value="array_sort">Array sort</option><option value="sha256">SHA-256</option><option value="delay">Delay</option></select></label>
      {task && <label>Status<select name="status" defaultValue={task.status}>{statuses.map(status => <option key={status}>{status}</option>)}</select></label>}
    </div>
    <label>Dependencies<select name="dependencies" multiple defaultValue={task?.dependencies ?? []}>{tasks.filter(t => t.id !== task?.id).map(t => <option key={t.id} value={t.id}>{t.title}</option>)}</select></label>
    <label>Compute payload (JSON)<textarea name="compute_payload" defaultValue={JSON.stringify(task?.compute_payload ?? (task?.compute_task_type === 'fibonacci' ? { n: 20 } : {}), null, 2)} rows={3} /></label>
    <button className="team-primary" disabled={busy}>{task ? 'Save task' : 'Create task'}</button>
  </form>
}

type Action = (work: () => Promise<unknown>, after?: () => void) => Promise<void>
function TaskDetail({ task, project, tasks, user, token, close, events, activityError, activityLoading, retry, busy, action }:
  { task: Task; project: Project; tasks: Task[]; user: User; token: string; close: () => void; events: Activity[]; activityError: string; activityLoading: boolean; retry: () => void; busy: boolean; action: Action }) {
  const lead = project.members.some(m => m.user_id === user.id && m.role === 'lead')
  const assignee = project.members.find(m => m.user_id === task.assignee)
  const [suggestion, setSuggestion] = useState<Suggestion>()
  const [edit, setEdit] = useState(false)
  const [comments, setComments] = useState<TaskComment[]>([])
  const [commentBody, setCommentBody] = useState('')
  const [commentsLoading, setCommentsLoading] = useState(true)
  const [commentsError, setCommentsError] = useState('')
  useEffect(() => {
    const escape = (e: KeyboardEvent) => { if (e.key === 'Escape') close() }
    window.addEventListener('keydown', escape)
    return () => window.removeEventListener('keydown', escape)
  }, [close])
  useEffect(() => { let alive = true; setCommentsLoading(true); teamRequest<TaskComment[]>(tp(task) + '/comments', token).then(value => { if (alive) setComments(value) }).catch(error => { if (alive) setCommentsError(error instanceof Error ? error.message : 'Unable to load comments') }).finally(() => { if (alive) setCommentsLoading(false) }); return () => { alive = false } }, [task.id, token])
  async function addComment(e: FormEvent) { e.preventDefault(); const body = commentBody.trim(); if (!body) return; await action(async () => { const item = await teamRequest<TaskComment>(tp(task) + '/comments', token, 'POST', { body }); setComments(old => [...old, item]); setCommentBody('') }) }
  async function removeComment(id: string) { await action(async () => { await teamRequest(tp(task) + '/comments/' + encodeURIComponent(id), token, 'DELETE'); setComments(old => old.filter(comment => comment.id !== id)) }) }
  return <section className="team-surface team-detail" id="team-task-detail" tabIndex={-1} aria-label="Task details">
    <header className="team-board-head"><div><p className="team-muted">{project.name}</p><h2>{task.title}</h2></div><button onClick={close}>Close details</button></header>
    <p>{task.description || 'No description.'}</p>
    <div className="team-pills"><span className="team-pill">{task.status}</span><span className="team-pill">{assignee?.name ?? 'Unassigned'}</span><span className="team-pill">Due {formatDue(task.due_at, project.timezone)}</span>{taskFlags(task).map(f => <span key={f} className="team-pill team-warning">{f}</span>)}</div>
    {task.task_kind !== 'human' && <section className="team-note"><h3>Distributed execution</h3><p>{task.compute_task_id ? <>Linked compute job <code>{task.compute_task_id}</code>. Open the Compute console to monitor the worker, lease and result.</> : 'This task is ready to run on the worker pool.'}</p>{lead && !task.compute_task_id && <button className="team-primary" disabled={busy} onClick={() => void action(() => teamRequest(pp(project.id) + '/tasks/' + encodeURIComponent(task.id) + '/run', token, 'POST', { task_type: task.compute_task_type || 'fibonacci', payload: task.compute_payload || { n: 20 }, priority: task.priority }))}>Run on workers</button>}</section>}
    {(task.blocker || task.dependencies.length > 0) && <section className="team-note"><h3>Blockers and dependencies</h3>{task.blocker && <p>{task.blocker}</p>}
      <ul>{task.dependencies.map(id => {
        const dependency = tasks.find(t => t.id === id)
        return <li key={id}>{dependency?.title ?? 'Unavailable task'} &middot; {dependency?.status === 'Done' ? 'Done' : 'Unfinished'}</li>
      })}</ul>
    </section>}
    {task.assignee === user.id && <form className="team-form" key={task.status + task.blocker} onSubmit={e => {
      e.preventDefault()
      const fields = new FormData(e.currentTarget)
      void action(() => teamRequest(tp(task) + '/progress', token, 'PUT', { status: fields.get('status'), blocker: fields.get('blocker') }))
    }}>
      <label>Task status<select name="status" defaultValue={task.status}>{statuses.map(s => <option key={s}>{s}</option>)}</select></label>
      <label>Blocker note<textarea name="blocker" defaultValue={task.blocker} maxLength={1000} /></label>
      <button className="team-primary" disabled={busy}>Update progress</button>
    </form>}
    {lead && <div className="team-actions">
      <button onClick={() => setEdit(!edit)}>{edit ? 'Close editor' : 'Edit or assign task'}</button>
      {!task.assignee && <button disabled={busy} onClick={() => void action(async () => setSuggestion(await teamRequest<Suggestion>(tp(task) + '/suggestion', token)))}>Suggest assignee</button>}
    </div>}

    {edit && <TaskForm key={JSON.stringify(bodyOf(task))} task={task} project={project} tasks={tasks} busy={busy} submit={body => void action(() => teamRequest(tp(task), token, 'PUT', body), () => setEdit(false))} />}
    <section className="team-comments"><h3>Comments</h3>{commentsError && <div className="team-error" role="alert">{commentsError}</div>}{commentsLoading && <p className="team-muted" role="status">Loading comments…</p>}{!commentsLoading && !comments.length && <p className="team-empty">No comments yet. Mention a teammate with @name.</p>}{comments.map(comment => <article className="team-comment" key={comment.id}><div className="team-chat-avatar" aria-hidden="true">{comment.author_name.slice(0, 1).toUpperCase()}</div><div><div className="team-chat-meta"><strong>{comment.author_name}</strong><time dateTime={comment.created_at}>{new Date(comment.created_at).toLocaleString()}</time></div><p>{comment.body}</p>{comment.author_id === user.id && <button className="team-link" onClick={() => void removeComment(comment.id)}>Delete</button>}</div></article>)}<form className="team-chat-compose" onSubmit={addComment}><label className="sr-only" htmlFor="task-comment">Comment</label><textarea id="task-comment" value={commentBody} onChange={e => setCommentBody(e.target.value)} rows={3} maxLength={4000} placeholder="Write a comment. Use @name to mention a project member…" required /><button className="team-primary" disabled={!commentBody.trim()}>Comment</button></form></section>
    {lead && !task.assignee && suggestion && <section className="team-note">
      <h3>Assignment suggestion</h3><p>{suggestion.message}</p>
      {suggestion.recommended && <p><strong>{suggestion.recommended.name}</strong> &middot; {suggestion.recommended.reason}</p>}
      {suggestion.candidates.length > 0 && <ul>{suggestion.candidates.map(candidate => <li key={candidate.user_id}>{candidate.name} &middot; {candidate.reason}</li>)}</ul>}
      <div className="team-actions">
        {suggestion.recommended && <button className="team-primary" disabled={busy} onClick={() => {
          const id = suggestion.recommended?.user_id
          if (id) void action(() => teamRequest(tp(task), token, 'PUT', bodyOf(task, id)), () => setSuggestion(undefined))
        }}>Confirm assignment</button>}
        <button onClick={() => { setEdit(true); window.requestAnimationFrame(() => document.getElementById('team-task-assignee')?.focus()) }}>Choose someone else</button>
      </div>
    </section>}
    <section><h3>Task activity</h3><History project={project} tasks={tasks} events={events.filter(e => e.task_id === task.id)} error={activityError} loading={activityLoading} retry={retry} /></section>
  </section>
}

function History({ project, tasks, events, error, loading, retry }: { project: Project; tasks: Task[]; events: Activity[]; error: string; loading: boolean; retry: () => void }) {
  const names: Record<string, string> = { assignee: 'Changed assignment', due_at: 'Changed deadline', status: 'Changed status', blocker: 'Updated blocker' }
  if (error) return <div role="alert" className="team-error">{error}<button onClick={retry}>Retry</button></div>
  if (loading) return <p role="status" className="team-muted">Loading activity...</p>
  if (!events.length) return <p className="team-empty">No activity yet.</p>
  return <ul className="team-history">{events.map((event, index) => {
    const actor = project.members.find(m => m.user_id === event.actor_id)?.name ?? event.actor_id
    const title = tasks.find(t => t.id === event.task_id)?.title ?? 'Task'
    return <li key={event.task_id + event.at + index}><strong>{actor}</strong><span>{Object.keys(event.changes).map(ch => names[ch] ?? 'Updated task').join(', ')} for <b>{title}</b></span><time dateTime={event.at}>{formatDue(event.at, project.timezone)}</time></li>
  })}</ul>
}

function Workload({ project, tasks, userId, userEmail, lead, busy, token, update }: { project: Project; tasks: Task[]; userId: string; userEmail: string; lead: boolean; busy: boolean; token: string; update: (id: string, body: { capacity: number | null; skills: string[] }) => Promise<void> }) {
  const [date, setDate] = useState(() => weekStart(new Date(), project.timezone))
  const dateValue = date ? new Date(date + 'T12:00:00Z') : null
  if (dateValue) dateValue.setUTCDate(dateValue.getUTCDate() - (dateValue.getUTCDay() + 6) % 7)
  const week = dateValue?.toISOString().slice(0, 10) ?? ''
  return <section className="team-surface"><h2>Team workload</h2>
    <label className="team-project-select">Week containing<input type="date" value={date} onChange={e => setDate(e.target.value)} /></label>
    <p className="team-muted">Week of {week || 'the selected date'} in {project.timezone}. Hours include unfinished tasks due this week.</p>
    <div className="team-workload">{project.members.map(m => {
      const assignments = tasks.filter(t => t.assignee === m.user_id && t.status !== 'Done' && weekStart(new Date(t.due_at), project.timezone) === week)
      const unknown = assignments.some(t => t.estimated_hours === null)
      const assigned = assignments.reduce((n, t) => n + (t.estimated_hours ?? 0), 0)
      const utilization = m.capacity === null || m.capacity === 0 ? null : assigned / m.capacity * 100
      const loadTone = utilization === null ? 'unknown' : utilization > 100 ? 'over' : utilization >= 80 ? 'warn' : 'good'
      const hours = (n: number) => new Intl.NumberFormat(undefined, { maximumFractionDigits: 2 }).format(n) + ' h'
      return <article key={m.user_id} className="team-member"><div className="team-member-heading"><div className="team-chat-avatar" aria-hidden="true">{m.name.slice(0, 1).toUpperCase()}</div><div><h3>{m.name}</h3><small className="team-muted">{m.email ?? m.user_id}</small></div></div>
        <dl><dt>Assigned</dt><dd>{unknown ? 'Unknown (' + hours(assigned) + ' estimated)' : hours(assigned)}</dd>
        <dt>Weekly capacity</dt><dd>{m.capacity === null ? 'Unknown' : hours(m.capacity)}</dd>
        <dt>Remaining</dt><dd>{unknown || m.capacity === null ? 'Unknown' : hours(m.capacity - assigned)}</dd>
        <dt>Utilisation</dt><dd className={`team-utilisation ${loadTone}`}>{utilization === null ? 'Set capacity' : `${Math.round(utilization)}% · ${loadTone === 'over' ? 'Overloaded' : loadTone === 'warn' ? 'Near limit' : 'Healthy'}`}</dd></dl>
        {utilization !== null && <div className="team-capacity-bar" aria-label={`${Math.round(utilization)} percent utilised`}><i className={loadTone} style={{ width: `${Math.min(100, utilization)}%` }} /></div>}
        {(lead || m.user_id === userId) && <details><summary>{m.user_id === userId && !lead ? 'Edit your capacity and skills' : 'Edit capacity and skills'}</summary><form className="team-form" onSubmit={e => {
          e.preventDefault()
          const values = new FormData(e.currentTarget)
          const capacity = String(values.get('capacity') ?? '')
          void update(m.user_id, { capacity: capacity ? Number(capacity) : null, skills: String(values.get('skills') ?? '').split(',').map(s => s.trim()).filter(Boolean) })
        }}>
          <label>Capacity (hours)<input name="capacity" type="number" min="0" max="168" step="any" defaultValue={m.capacity ?? ''} /></label>
          <label>Skills (comma-separated)<input name="skills" defaultValue={m.skills.join(', ')} /></label>
          <button disabled={busy}>Save member settings</button>
        </form></details>}
      </article>
    })}</div>
    <MergeAccount token={token} email={userEmail} />
  </section>
}

function MergeAccount({ token, email }: { token: string; email: string }) {
  const [open, setOpen] = useState(false)
  const [secondary, setSecondary] = useState('')
  const [primaryCode, setPrimaryCode] = useState('')
  const [secondaryCode, setSecondaryCode] = useState('')
  const [preview, setPreview] = useState<any>(null)
  const [message, setMessage] = useState('')
  const [busy, setBusy] = useState(false)
  async function submit(path: string) {
    setBusy(true); setMessage('')
    try { const result = await teamRequest<any>('/account-merge/' + path, token, 'POST', { secondary_email: secondary, primary_code: primaryCode, secondary_code: secondaryCode }); setPreview(result); setMessage(path === 'preview' ? 'Preview ready. Confirm only after checking the summary.' : 'Accounts merged successfully. Refresh to load the updated membership.') }
    catch (error) { setMessage(error instanceof Error ? error.message : 'Unable to merge accounts') }
    finally { setBusy(false) }
  }
  return <details className="team-merge" open={open} onToggle={event => setOpen((event.currentTarget as HTMLDetailsElement).open)}><summary>Merge another account into {email}</summary><p className="team-muted">Both accounts must verify a fresh email code. Names are never used to identify accounts.</p><form className="team-form" onSubmit={e => { e.preventDefault(); void submit('preview') }}><label>Secondary account email<input type="email" value={secondary} onChange={e => setSecondary(e.target.value)} required /></label><label>Your fresh email code<input inputMode="numeric" value={primaryCode} onChange={e => setPrimaryCode(e.target.value)} pattern="[0-9]{6,10}" required /></label><label>Secondary account fresh code<input inputMode="numeric" value={secondaryCode} onChange={e => setSecondaryCode(e.target.value)} pattern="[0-9]{6,10}" required /></label><button disabled={busy}>{busy ? 'Checking…' : 'Preview merge'}</button></form>{preview && <div className="team-note"><strong>Merge preview</strong><span>{preview.projects} projects · {preview.memberships} memberships · {preview.tasks} tasks · {preview.messages} messages · {preview.activity} activity records</span><button className="team-primary" disabled={busy} onClick={() => void submit('confirm')}>Confirm merge</button></div>}{message && <p className="team-note" role="status">{message}</p>}</details>
}

function Deadlines({ data, open }: { data: Data; open: (id: string) => void }) {
  const [projectId, setProjectId] = useState('')
  const [assignee, setAssignee] = useState('')
  const [status, setStatus] = useState('')
  const members = [...new Map(data.projects.filter(p => !projectId || p.id === projectId).flatMap(p => p.members.map(m => [m.member_id ?? m.user_id, m] as const))).values()]
  const dates = new Map<string, Task[]>()
  const visible = data.tasks.filter(t => {
    const member = data.projects.flatMap(p => p.members).find(m => m.user_id === t.assignee || m.member_id === t.assignee)
    return (!projectId || t.project_id === projectId) && (!assignee || (assignee === ':none' ? !t.assignee : member?.member_id === assignee || member?.user_id === assignee)) && (!status || t.status === status)
  })
  for (const task of visible) {
    const timezone = data.projects.find(p => p.id === task.project_id)?.timezone
    const day = new Intl.DateTimeFormat('sv-SE', { dateStyle: 'short', timeZone: timezone }).format(new Date(task.due_at))
    dates.set(day, [...(dates.get(day) ?? []), task])
  }
  return <section className="team-surface"><h2>Upcoming and past deadlines</h2>
    <div className="team-inline">
      <label>Project<select value={projectId} onChange={e => { setProjectId(e.target.value); setAssignee('') }}><option value="">All projects</option>{data.projects.map(p => <option key={p.id} value={p.id}>{p.name}</option>)}</select></label>
      <label>Assignee<select value={assignee} onChange={e => setAssignee(e.target.value)}><option value="">Everyone</option><option value=":none">Unassigned</option>{members.map(m => <option key={m.member_id ?? m.user_id} value={m.member_id ?? m.user_id}>{m.name}</option>)}</select></label>
      <label>Status<select value={status} onChange={e => setStatus(e.target.value)}><option value="">Any status</option>{statuses.map(s => <option key={s}>{s}</option>)}</select></label>
    </div>
    {!dates.size && <p className="team-empty">No deadlines match these filters.</p>}
    {[...dates.entries()].sort(([a], [b]) => a.localeCompare(b)).map(([day, tasks]) => <section className="team-date-group" key={day}><h3>{new Date(day + 'T12:00:00').toLocaleDateString(undefined, { dateStyle: 'full' })}</h3><TaskList tasks={tasks} projects={data.projects} open={open} empty="" /></section>)}
  </section>
}

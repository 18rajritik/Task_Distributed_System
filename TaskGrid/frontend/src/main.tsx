import React, { lazy, Suspense } from 'react'
import { createRoot } from 'react-dom/client'
import TeamApp from './TeamApp'
import './style.css'
import './team.css'

const ComputeApp = lazy(() => import('./App'))
const compute = new URLSearchParams(window.location.search).get('workspace') === 'compute'

class AppErrorBoundary extends React.Component<React.PropsWithChildren, { hasError: boolean }> {
  state = { hasError: false }
  static getDerivedStateFromError() { return { hasError: true } }
  componentDidCatch(error: Error) { console.error('TaskGrid render error', error) }
  render() {
    if (!this.state.hasError) return this.props.children
    return <main className="app-error" role="alert" aria-live="assertive"><div className="app-error-card"><p className="eyebrow">TASKGRID / RECOVERY</p><h1>Something went wrong</h1><p>The workspace could not render this view. Reload the page to try again.</p><button className="button primary" onClick={() => window.location.reload()}>Reload workspace</button></div></main>
  }
}

createRoot(document.getElementById('root')!).render(
  <React.StrictMode>
    <AppErrorBoundary><Suspense fallback={<main className="app-loading" role="status" aria-live="polite">Loading TaskGrid…</main>}>{compute ? <ComputeApp /> : <TeamApp />}</Suspense></AppErrorBoundary>
  </React.StrictMode>,
)

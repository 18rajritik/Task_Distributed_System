import React, { lazy, Suspense } from 'react'
import { createRoot } from 'react-dom/client'
import TeamApp from './TeamApp'
import './style.css'
import './team.css'

const ComputeApp = lazy(() => import('./App'))
const compute = new URLSearchParams(window.location.search).get('workspace') === 'compute'

createRoot(document.getElementById('root')!).render(
  <React.StrictMode>
    <Suspense fallback={<p role="status">Loading TaskGrid...</p>}>
      {compute ? <ComputeApp /> : <TeamApp />}
    </Suspense>
  </React.StrictMode>,
)

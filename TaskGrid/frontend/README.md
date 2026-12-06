# TaskGrid frontend

Responsive operations console for the TaskGrid FastAPI service.

## Local development

Start the backend and its dependencies from the TaskGrid directory with `docker compose up --build -d`, then run the frontend:

```powershell
cd frontend
npm install
npm run dev
```

Open `http://localhost:5173`. Vite proxies API, health, and WebSocket requests to `http://127.0.0.1:8000`. Set `VITE_API_URL` and `VITE_WS_URL` in `frontend/.env.local` only when using a separately hosted API. Browser authentication credentials are not bundled.

## Compose

The `frontend` Compose service builds a production bundle, serves the SPA with Nginx, and proxies `/api`, `/health`, and `/ws` through the backend alias. The default browser address is `http://localhost:5173`. Override the published port with `FRONTEND_HOST_PORT`.

## Build

```powershell
npm run build
```

Task, worker, scheduler, log, metric, and benchmark information is requested from the backend. The topology view describes logical relationships only. Benchmark runs require idle, registered workers and operator-provided hardware details. There are no simulated execution results.

## Team workspace

The default page serves the team workspace. Add `?workspace=compute` to the app
URL to open the existing compute console.

Start the FastAPI app and MongoDB as described in
[the team API guide](../docs/team-api.md), then run from this directory:

```sh
npm ci
npm run dev
npm run build
```

Vite proxies requests to `http://127.0.0.1:8000` in development. Set
`TASKGRID_PROXY_URL` if the local API uses another port. Set `VITE_API_URL` to
the deployed API origin at build time for GitHub Pages, and add the Pages
origin to the API's CORS configuration. The team workspace needs the backend
version with the `/api/team` routes. GitHub Actions builds use the existing
`/Task_Distributed_System/` base path.

The API provides project task lists, activity, member profiles, and assignment
suggestions. The frontend derives workload from unfinished tasks in each
project's local deadline week. Task detail uses the project task list. Sign-out
clears the current browser session. The API has no token revocation endpoint,
so issued tokens remain valid until their server-side expiration.

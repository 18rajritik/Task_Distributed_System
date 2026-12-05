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

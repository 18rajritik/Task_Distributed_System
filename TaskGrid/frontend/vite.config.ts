import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'

const backend = process.env.TASKGRID_PROXY_URL || 'http://127.0.0.1:8000'

export default defineConfig({
  base: process.env.GITHUB_ACTIONS === 'true' ? '/Task_Distributed_System/' : '/',
  plugins: [react()],
  server: {
    host: '0.0.0.0',
    proxy: {
      '/api': { target: backend, changeOrigin: true },
      '/health': { target: backend, changeOrigin: true },
      '/ws': { target: backend, ws: true },
    },
  },
})

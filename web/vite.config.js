import { defineConfig } from 'vite';
import react from '@vitejs/plugin-react';

// The page talks only to the coordinator's existing HTTP API. Vite forwards
// those paths to it, so the browser sees a single origin: the coordinator
// needs no CORS rules and there is no backend of the page's own. The page
// itself routes with the URL hash (#/runs/<id>), so its routes never collide
// with the API's /runs. Every top-level API path must be listed here.
const coordinator = process.env.COORDINATOR_URL ?? 'http://localhost:8080';
const proxy = Object.fromEntries(
  ['/runs', '/cluster', '/workers', '/tasks', '/metrics'].map((path) => [path, { target: coordinator, changeOrigin: true }]),
);

export default defineConfig({
  plugins: [react()],
  server: { port: 5173, proxy },
  preview: { port: 4173, proxy },
  test: { environment: 'node' },
});

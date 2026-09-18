import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

// Dev proxy so the browser talks to one origin: the Order API on :8000 and the
// market-data service (REST + WebSocket) on :8001.
export default defineConfig({
  plugins: [react()],
  server: {
    port: 5173,
    proxy: {
      "/api": { target: "http://localhost:8000", changeOrigin: true, rewrite: (p) => p.replace(/^\/api/, "") },
      "/md": { target: "http://localhost:8001", changeOrigin: true, rewrite: (p) => p.replace(/^\/md/, "") },
      "/ws": { target: "ws://localhost:8001", ws: true },
    },
  },
});

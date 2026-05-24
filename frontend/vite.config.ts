import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

// The gateway lives at GATEWAY_URL (defaults to localhost for bare-metal dev;
// docker-compose injects the in-network service URL). All API + WebSocket
// traffic is proxied so the SPA is always same-origin — no CORS, no hardcoded
// hosts baked into the bundle.
const gateway = process.env.GATEWAY_URL || "http://localhost:8100";

export default defineConfig({
  plugins: [react()],
  server: {
    host: "0.0.0.0",
    port: 8180,
    proxy: {
      "/v1": { target: gateway, changeOrigin: true, ws: true },
      "/healthz": { target: gateway, changeOrigin: true },
    },
  },
  preview: {
    host: "0.0.0.0",
    port: 8180,
    proxy: {
      "/v1": { target: gateway, changeOrigin: true, ws: true },
      "/healthz": { target: gateway, changeOrigin: true },
    },
  },
});

import { defineConfig } from "vitest/config";
import react from "@vitejs/plugin-react";

const bridgeHttpTarget = process.env.VITE_BRIDGE_URL || "http://127.0.0.1:8000";
const bridgeWsTarget =
  process.env.VITE_BRIDGE_WS_URL ||
  bridgeHttpTarget.replace(/^http:\/\//, "ws://").replace(/^https:\/\//, "wss://");

export default defineConfig({
  plugins: [react()],
  server: {
    host: "127.0.0.1",
    port: 5173,
    proxy: {
      "/api": {
        target: bridgeHttpTarget,
        changeOrigin: true,
      },
      "/ws": {
        target: bridgeWsTarget,
        ws: true,
        changeOrigin: true,
      },
    },
  },
  test: {
    environment: "node",
    include: ["tests/**/*.test.ts", "tests/**/*.test.tsx"],
  },
});

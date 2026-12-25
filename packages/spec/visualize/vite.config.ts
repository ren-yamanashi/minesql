import react from "@vitejs/plugin-react";
import { defineConfig } from "vite-plus";

export default defineConfig({
  plugins: [react()],
  resolve: {
    // graphology, which @likec4/layouts uses, extends Node's events, and a browser has none
    alias: { "node:events": "events/", events: "events/" },
  },
  build: { target: "esnext" },
  server: { port: 5310, strictPort: true },
  run: {
    tasks: {
      "export-model": {
        command: "node scripts/export-model.ts",
        cache: false,
      },
      check: {
        command: ["node scripts/export-model.ts", "tsc --noEmit"],
        cache: false,
      },
      test: {
        command: ["node scripts/export-model.ts", "vp test run"],
        cache: false,
      },
    },
  },
});

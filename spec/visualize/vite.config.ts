import react from "@vitejs/plugin-react";
import { defineConfig } from "vite-plus";
import { keepArrangement } from "./scripts/keep-arrangement";

export default defineConfig({
  plugins: [react(), keepArrangement()],
  build: { target: "esnext" },
  server: { port: 5310, strictPort: true },
  run: {
    tasks: {
      "export-model": {
        command: "node scripts/export-model.ts",
        cache: false,
      },
      "write-texts": {
        command: ["node scripts/export-model.ts", "node scripts/page-texts.ts write"],
        cache: false,
      },
      check: {
        command: [
          "node scripts/export-model.ts",
          "node scripts/check-coverage.ts",
          "node scripts/page-texts.ts",
          "tsc --noEmit",
        ],
        cache: false,
      },
      test: {
        command: ["node scripts/export-model.ts", "vp test run"],
        cache: false,
      },
    },
  },
});

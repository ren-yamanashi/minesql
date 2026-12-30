// The configuration of the tests that break-simulation.ts runs: one file is broken as it is loaded, not on the disk.
import react from "@vitejs/plugin-react";
import { defineConfig } from "vite-plus";
import { broken, type Break } from "./breaks";

const { file, one } = JSON.parse(process.env.BREAK ?? "{}") as { file?: string; one?: Break };

export default defineConfig({
  // The cache of the loaded files would give every run the code of the first one
  test: { fsModuleCache: false },
  plugins: [
    {
      name: "break-simulation",
      enforce: "pre",
      transform(code: string, id: string) {
        if (one === undefined || id.split("?")[0] !== file) return;
        console.log("BROKEN");
        return { code: broken(code, one), map: null };
      },
    },
    react(),
  ],
});

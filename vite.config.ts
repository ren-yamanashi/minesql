import { defineConfig } from "vite-plus";

export default defineConfig({
  run: {
    tasks: {
      test: {
        command: "vp run -r test",
        cache: false,
      },
      lint: {
        command: "vp run -r lint",
        cache: false,
      },
      dev: {
        command: "vp run -r dev",
        cache: false,
      },
      build: {
        command: "vp run -r build",
        cache: false,
      },
      check: {
        command: "vp run -r check",
        cache: false,
      },
    },
  },
});

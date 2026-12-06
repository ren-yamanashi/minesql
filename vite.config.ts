import { defineConfig } from "vite-plus";

export default defineConfig({
  fmt: {
    printWidth: 120,
    ignorePatterns: ["__legacy/**", "pnpm-lock.yaml", "**/dist/**", "**/.generated/**"],
  },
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
        command: ["vp fmt --check", "vp run -r check"],
        cache: false,
      },
      fmt: {
        command: "vp fmt",
        cache: false,
      },
      "fmt:check": {
        command: "vp fmt --check",
        cache: false,
      },
    },
  },
});

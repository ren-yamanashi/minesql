import { defineConfig } from "vite-plus";

// packages/spec-viz is no longer maintained and does not follow the specification's changes, so check, test and lint skip it
const packages = "--filter './packages/*' --filter '!./packages/spec-viz'";

export default defineConfig({
  fmt: {
    printWidth: 120,
    ignorePatterns: ["__legacy/**", "pnpm-lock.yaml", "**/dist/**", "**/.generated/**"],
  },
  run: {
    tasks: {
      test: {
        command: `vp run ${packages} test`,
        cache: false,
      },
      lint: {
        command: `vp run ${packages} lint`,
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
        command: ["vp fmt --check", `vp run ${packages} check`],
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

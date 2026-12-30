import { defineConfig } from "vite-plus";

// server is left out until its implementation starts. Add `--filter ./server` then, so that its tests and its lint run
const packages = "--filter './spec/*'";

export default defineConfig({
  fmt: {
    printWidth: 120,
    ignorePatterns: ["__legacy/**", "pnpm-lock.yaml", "**/dist/**", "**/.generated/**", "spec/visualize/texts.json"],
  },
  run: {
    tasks: {
      test: {
        command: `vp run ${packages} test`,
        cache: false,
      },
      // CI runs the tests of the site on machines of their own
      "test:except-visualize": {
        command: `vp run ${packages} --filter '!./spec/visualize' test`,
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
      "check:tla": {
        command: "vp run --filter ./spec/model check:tla",
        cache: false,
      },
      "check:review": {
        command: "vp run --filter ./spec/model check:review",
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

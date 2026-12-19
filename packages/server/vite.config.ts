import { defineConfig } from "vite-plus";

export default defineConfig({
  run: {
    tasks: {
      test: {
        command: "go test ./internal/...",
        cache: false,
      },
      "test:v": {
        command: "go test -v ./internal/...",
        cache: false,
      },
      "test:cov": {
        command: "bash scripts/test-cov.sh",
        cache: false,
      },
      lint: {
        // vp runs the lint of each package at once, and golangci-lint exits when another one holds its lock
        command: "golangci-lint run --allow-serial-runners",
        cache: false,
      },
      clean: {
        command: "go clean -testcache",
        cache: false,
      },
      doc: {
        command: "bash scripts/doc.sh",
        cache: false,
      },
    },
  },
});

import { defineConfig } from "vite-plus";

export default defineConfig({
  run: {
    tasks: {
      check: {
        command: [
          "go tool cue fmt --check --files .",
          "go tool cue vet -c ./models/...",
          "go run ./cmd/spec-model check",
          "go run ./cmd/spec-model review verify",
        ],
        cache: false,
      },
      test: {
        command: "go test ./...",
        cache: false,
      },
      lint: {
        command: "golangci-lint run",
        cache: false,
      },
      fmt: {
        command: "go tool cue fmt --files .",
        cache: false,
      },
    },
  },
});

import { defineConfig } from "vite-plus";

export default defineConfig({
  run: {
    tasks: {
      check: {
        command: [
          "go tool cue fmt --check --files .",
          "go tool cue vet -c ./models/...",
          "go run ./cmd/spec-model check",
          "go run ./cmd/page-texts check",
        ],
        cache: false,
      },
      // Not in check: a record is made once, when a change is ready to merge, and the other checks stay usable before that
      "check:review": {
        command: "go run ./cmd/spec-model review verify",
        cache: false,
      },
      // Not in check: it needs Docker and takes several minutes
      "compare:mysql": {
        command: "python3 mysql-compare/compare.py",
        cache: false,
      },
      // Not in check: it needs Docker and, once, a download of the model checker
      "check:tla": {
        command: "python3 tla/check.py",
        cache: false,
      },
      test: {
        command: "go test ./...",
        cache: false,
      },
      lint: {
        // vp runs the lint of each package at once, and golangci-lint exits when another one holds its lock
        command: "golangci-lint run --allow-serial-runners",
        cache: false,
      },
      fmt: {
        command: "go tool cue fmt --files .",
        cache: false,
      },
    },
  },
});

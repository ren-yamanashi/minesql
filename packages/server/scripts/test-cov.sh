#!/usr/bin/env bash
set -euo pipefail

go test -coverprofile=coverage.out ./internal/...
go tool cover -html=coverage.out -o coverage.html
open coverage.html

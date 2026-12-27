#!/usr/bin/env bash
set -euo pipefail

echo "Starting godoc server at http://localhost:6060"
echo "Press Ctrl+C to stop"
(sleep 1 && open http://localhost:6060/pkg/github.com/ren-yamanashi/minesql/internal/storage/file/) &
godoc -http=:6060

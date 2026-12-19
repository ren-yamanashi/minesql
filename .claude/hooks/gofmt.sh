#!/bin/bash
set -e

input=$(cat)
tool_name=$(printf '%s' "$input" | jq -r '.tool_name // empty')

case "$tool_name" in
  Edit|Write|NotebookEdit)
    target=$(printf '%s' "$input" | jq -r '.tool_input.file_path // empty')
    ;;
  *)
    exit 0
    ;;
esac

if [[ "$target" == *.go ]] && [[ -f "$target" ]]; then
  gofmt -w "$target" >/dev/null 2>&1 || true
fi

exit 0

#!/usr/bin/env bash
set -euo pipefail

code=true
readme=true
if [ "${GITHUB_EVENT_NAME:-}" = pull_request ]; then
  files=$(git diff --no-renames --name-only HEAD^1 HEAD)
  if [ -n "$files" ] && ! grep -qvE '(\.md$|^assets/)' <<<"$files"; then
    code=false
    grep -qE '(^|/)README\.md$' <<<"$files" || readme=false
  fi
fi
echo "code=$code"
echo "readme=$readme"

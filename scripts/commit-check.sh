#!/bin/sh
# Check commit subjects and forbid AI co-author lines in a commit range.
# Usage: sh scripts/commit-check.sh [<git range>]
# With no range, checks the last 5 non-merge commits reachable from HEAD.
set -eu
if [ "$#" -gt 1 ]; then
  echo "usage: sh scripts/commit-check.sh [<git range>]" >&2
  exit 2
fi
cd "$(dirname "$0")/.."
if [ "$#" -eq 1 ]; then
  commits=$(git rev-list --no-merges "$1") || {
    echo "commit-check: bad range: $1" >&2
    exit 2
  }
else
  commits=$(git rev-list --no-merges -n 5 HEAD)
fi
count=0
failed=0
for commit in $commits; do
  count=$((count + 1))
  subject=$(git log -1 --format=%s "$commit")
  if ! printf '%s\n' "$subject" | grep -Eq '^(feat|fix|docs|style|refactor|perf|test|build|ci|chore|revert)(\([a-z0-9._/-]+\))?!?: [a-z0-9`]'; then
    echo "commit-check: $commit subject must be lowercase conventional: $subject" >&2
    failed=$((failed + 1))
  fi
  if git log -1 --format=%B "$commit" | grep -Eiq '^co-authored-by:.*(claude|anthropic|openai|chatgpt|copilot|codex|gemini|cursor|windsurf|aider|devin|llm|assistant|(^|[^a-z])ai([^a-z]|$))'; then
    echo "commit-check: $commit has a forbidden AI co-author line" >&2
    failed=$((failed + 1))
  fi
done
if [ "$failed" -ne 0 ]; then
  echo "commit-check: $failed violation(s) in $count commit(s)" >&2
  exit 1
fi
echo "commit-check: $count commit(s) ok"

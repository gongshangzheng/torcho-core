#!/usr/bin/env bash
# Prepare a fresh Orca workspace for this repository.
#
# Git does not share submodules between worktrees, so a new worktree starts with
# an empty vendor/ghostty and cargo cannot build ghostty-vt until the submodule is
# present. This script fills it in; it is idempotent, so running it in a worktree
# that already has the submodule costs one no-op git call.
set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$root"

git submodule update --init --depth 1 vendor/ghostty

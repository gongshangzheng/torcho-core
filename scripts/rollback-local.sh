#!/bin/sh
# Restores the most recent (or explicitly named) installation backup created by
# scripts/install-local.sh and restarts the core cleanly unless
# HC_INSTALL_NO_RESTART=1.
set -eu
cd "$(dirname "$0")/.."

share_base="$HOME/.local/share/torcho-core"
rollback_root="${HC_ROLLBACK_DIR:-$share_base/backups}"
backup="${1:-$rollback_root/latest}"

if [ ! -d "$backup" ]; then
  echo "rollback-local: backup directory not found: $backup" >&2
  exit 1
fi

if [ -n "${HC_INSTALL_DIR:-}" ]; then
  bin="$HC_INSTALL_DIR"
elif [ -f "$backup/install_dir.txt" ]; then
  bin=$(cat "$backup/install_dir.txt")
else
  bin="$HOME/.local/bin"
fi
mkdir -p "$bin"

restore_entry() {
  name="$1"
  entry="$bin/$name"
  if [ -f "$backup/$name.symlink" ]; then
    target=$(cat "$backup/$name.symlink")
    ln -sfn "$target" "$entry"
  elif [ -f "$backup/$name.bin" ]; then
    install -m 755 "$backup/$name.bin" "$entry.new"
    mv -f "$entry.new" "$entry"
  elif [ -f "$backup/$name.absent" ]; then
    rm -f "$entry"
  fi
}

if [ "$(uname -s)" = Darwin ]; then
  if [ ! -d "$backup/Torcho Core.app" ]; then
    echo "rollback-local: archived Torcho Core.app not found in $backup" >&2
    exit 1
  fi
  codesign --verify --strict "$backup/Torcho Core.app"
  "$backup/Torcho Core.app/Contents/MacOS/herdr-core" --hc-install-bundle \
    "$backup/Torcho Core.app/Contents/MacOS/herdr-core" \
    "$bin/hc"
  restore_entry hc
  restore_entry torcho
  if [ -L "$bin/herdr-core" ]; then
    rm -f "$bin/herdr-core"
  fi
else
  restore_entry herdr-core
  restore_entry hc
  restore_entry torcho
fi

if [ "${HC_INSTALL_NO_RESTART:-0}" != "1" ]; then
  if [ "$(uname -s)" = Darwin ]; then
    sh scripts/restart-core.sh "$bin/hc"
  else
    sh scripts/restart-core.sh "$bin/herdr-core"
  fi
fi

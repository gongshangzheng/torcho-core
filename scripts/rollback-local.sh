#!/bin/sh
# Restores the most recent (or explicitly named) installation backup created by
# scripts/install-local.sh and restarts the core cleanly unless
# HC_INSTALL_NO_RESTART=1.
set -eu
cd "$(dirname "$0")/.."

share_base="$HOME/.local/share/herdr-core"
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
  if [ ! -d "$backup/Herdr Core.app" ]; then
    echo "rollback-local: archived Herdr Core.app not found in $backup" >&2
    exit 1
  fi
  codesign --verify --strict "$backup/Herdr Core.app"
  "$backup/Herdr Core.app/Contents/MacOS/herdr-core" --hc-install-bundle \
    "$backup/Herdr Core.app/Contents/MacOS/herdr-core" \
    "$bin/herdr-core"
  restore_entry hc
  restore_entry torcho
else
  restore_entry herdr-core
  restore_entry hc
  restore_entry torcho
fi

if [ -f "$backup/sidebar/meta.txt" ]; then
  sh scripts/install-sidebar.sh --restore "$backup/sidebar"
elif [ -f "$backup/meta.txt" ]; then
  sh scripts/install-sidebar.sh --restore "$backup"
elif [ -f "$rollback_root/latest-sidebar/meta.txt" ]; then
  sh scripts/install-sidebar.sh --restore "$rollback_root/latest-sidebar"
fi

if [ "${HC_INSTALL_NO_RESTART:-0}" != "1" ]; then
  sh scripts/restart-core.sh "$bin/herdr-core"
fi

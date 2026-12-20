#!/bin/sh
set -eu

BIN="${TORCHO_CARGO_BIN:-/Volumes/LEGION_PSSD/toolchain/cargo/bin}"
LOCK_PATH="${TORCHO_WINDOW_LOCK_PATH:-/Volumes/LEGION_PSSD/toolchain/cargo/window/cargo-window.lock}"
REPO="$(cd "$(dirname "$0")/.." && pwd)"
HELPER="$BIN/cargo-window-lock"
TOOLS="cargo rustc rustdoc cargo-clippy clippy-driver cargo-fmt cargo-miri"
MARKER="cargo-window-lock proxy"

is_wrapper() {
  [ -f "$1" ] && [ ! -L "$1" ] && grep -q "$MARKER" "$1" 2>/dev/null
}

install_wrapper() {
  tool="$1"
  target="$BIN/$tool"
  backup="$target.rustup-proxy"
  if [ -e "$target" ] || [ -L "$target" ]; then
    if ! is_wrapper "$target"; then
      if [ ! -e "$backup" ] && [ ! -L "$backup" ]; then
        cp -P "$target" "$backup"
      fi
    fi
  fi
  tmp="$BIN/.$tool.cargo-window-lock.$$"
  cp "$REPO/scripts/cargo-window-proxy" "$tmp"
  chmod 0755 "$tmp"
  mv -f "$tmp" "$target"
}

uninstall_wrapper() {
  tool="$1"
  target="$BIN/$tool"
  backup="$target.rustup-proxy"
  if is_wrapper "$target"; then
    rm -f "$target"
    if [ -e "$backup" ] || [ -L "$backup" ]; then
      mv -f "$backup" "$target"
    fi
  elif [ -e "$target" ] || [ -L "$target" ]; then
    if [ -e "$backup" ] || [ -L "$backup" ]; then
      echo "cargo-window-lock-install: $target is not our wrapper; backup left at $backup" >&2
      return 1
    fi
  elif [ -e "$backup" ] || [ -L "$backup" ]; then
    mv -f "$backup" "$target"
  fi
}

show_status() {
  for tool in $TOOLS; do
    target="$BIN/$tool"
    backup="$target.rustup-proxy"
    if is_wrapper "$target"; then
      if [ -e "$backup" ] || [ -L "$backup" ]; then
        echo "$tool: wrapped (backup $backup)"
      else
        echo "$tool: wrapped (no backup)"
      fi
    else
      echo "$tool: not wrapped"
    fi
  done
  if [ -f "$HELPER" ]; then
    echo "helper: $HELPER"
  else
    echo "helper: missing"
  fi
  if command -v "$HELPER" >/dev/null 2>&1; then
    "$HELPER" status || true
  fi
}

case "${1:-}" in
  install)
    command -v python3 >/dev/null 2>&1 || { echo "python3 is required" >&2; exit 1; }
    [ -x "$BIN/rustup" ] || { echo "rustup not found at $BIN/rustup" >&2; exit 1; }
    mkdir -p "$(dirname "$LOCK_PATH")"
    chmod u+rwx "$(dirname "$LOCK_PATH")"
    [ -e "$LOCK_PATH" ] || : > "$LOCK_PATH"
    chmod u+rw "$LOCK_PATH"
    tmp_helper="$BIN/.cargo-window-lock.$$"
    cp "$REPO/scripts/cargo-window-lock" "$tmp_helper"
    chmod 0755 "$tmp_helper"
    mv -f "$tmp_helper" "$HELPER"
    for tool in $TOOLS; do
      install_wrapper "$tool"
    done
    echo "installed cargo-window-lock wrappers in $BIN"
    ;;
  uninstall)
    rc=0
    for tool in $TOOLS; do
      uninstall_wrapper "$tool" || rc=1
    done
    rm -f "$HELPER"
    [ "$rc" -eq 0 ] || exit "$rc"
    echo "restored original rustup proxies in $BIN"
    ;;
  status)
    show_status
    ;;
  *)
    echo "usage: $0 install|uninstall|status" >&2
    exit 2
    ;;
esac

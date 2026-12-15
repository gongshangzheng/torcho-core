#!/bin/sh
# Builds release binaries (herdr-core and torcho) from the Cargo-configured
# target directory, archives the previous installation for one-command rollback,
# installs into ~/.local/bin (or HC_INSTALL_DIR), and restarts the core cleanly
# unless HC_INSTALL_NO_RESTART=1.
set -eu

token_file_mode() {
  if [ "$(uname -s)" = Darwin ]; then
    stat -f %Lp "$1"
  else
    stat -c %a "$1"
  fi
}

prepare_coordinator_token() {
  token_dir="${XDG_CONFIG_HOME:-$HOME/.config}/torcho"
  token_file="$token_dir/coordinator.token"
  old_token="${XDG_CONFIG_HOME:-$HOME/.config}/herdr-core/coordinator.token"
  mkdir -p "$token_dir"
  chmod 700 "$token_dir"
  if [ -e "$token_file" ]; then
    return 0
  fi
  if [ -e "$old_token" ]; then
    if [ "$(token_file_mode "$old_token")" != "600" ]; then
      echo "install-local: refusing to migrate $old_token: mode is not 0600" >&2
      exit 1
    fi
    mv "$old_token" "$token_file"
    chmod 600 "$token_file"
    if [ "$(token_file_mode "$token_file")" != "600" ]; then
      echo "install-local: migrated token $token_file is not mode 0600" >&2
      exit 1
    fi
    return 0
  fi
  if ! command -v openssl >/dev/null 2>&1; then
    echo "install-local: openssl is required to generate a coordinator token" >&2
    exit 1
  fi
  token_tmp="$token_dir/.coordinator.token.tmp.$$"
  if ! (umask 077; openssl rand -hex 32 > "$token_tmp"); then
    rm -f "$token_tmp"
    echo "install-local: failed to generate a coordinator token" >&2
    exit 1
  fi
  chmod 600 "$token_tmp"
  mv "$token_tmp" "$token_file"
  chmod 600 "$token_file"
  if [ "$(token_file_mode "$token_file")" != "600" ]; then
    echo "install-local: generated token $token_file is not mode 0600" >&2
    exit 1
  fi
}

case "$0" in
  install-local.sh|*/install-local.sh) : ;;
  *) return 0 2>/dev/null || exit 0 ;;
esac

cd "$(dirname "$0")/.."
prepare_coordinator_token

target_dir=$(cargo metadata --no-deps --format-version 1 | python3 -c 'import json, sys; print(json.load(sys.stdin)["target_directory"])')
if [ -z "$target_dir" ]; then
  echo "install-local: could not resolve Cargo target_directory via cargo metadata" >&2
  exit 1
fi

nice -n 10 cargo build --locked --release --bins

bin="${HC_INSTALL_DIR:-$HOME/.local/bin}"
share_base="$HOME/.local/share/herdr-core"
rollback_root="${HC_ROLLBACK_DIR:-$share_base/backups}"
mkdir -p "$bin" "$rollback_root"

ts="$(date -u +%Y%m%dT%H%M%SZ)-$$"
backup="$rollback_root/$ts"
mkdir -p "$backup"
printf '%s\n' "$bin" > "$backup/install_dir.txt"

if [ "$(uname -s)" = Darwin ]; then
  if [ -d "$share_base/active/Herdr Core.app" ]; then
    /usr/bin/ditto "$share_base/active/Herdr Core.app" "$backup/Herdr Core.app"
  elif [ -d "$share_base/Herdr Core.app" ] && [ ! -L "$share_base/Herdr Core.app" ]; then
    /usr/bin/ditto "$share_base/Herdr Core.app" "$backup/Herdr Core.app"
  fi
fi

archive_entry() {
  name="$1"
  entry="$bin/$name"
  if [ -L "$entry" ]; then
    readlink "$entry" > "$backup/$name.symlink"
  elif [ -f "$entry" ]; then
    cp -p "$entry" "$backup/$name.bin"
  else
    : > "$backup/$name.absent"
  fi
}

archive_entry herdr-core
archive_entry hc
archive_entry torcho
ln -sfn "$backup" "$rollback_root/latest"

if [ "$(uname -s)" = Darwin ]; then
  app="$target_dir/release/Herdr Core.app"
  rm -rf "$app"
  sh scripts/mac-bundle "$target_dir/release/herdr-core" "$app"
  bash scripts/mac-sign "$app"
  codesign --verify --strict "$app"
  "$app/Contents/MacOS/herdr-core" --hc-install-bundle "$app/Contents/MacOS/herdr-core" "$bin/herdr-core"
else
  install -m 755 "$target_dir/release/herdr-core" "$bin/herdr-core.new"
  mv -f "$bin/herdr-core.new" "$bin/herdr-core"
fi

[ -e "$bin/hc" ] || [ -L "$bin/hc" ] || ln -s herdr-core "$bin/hc"
install -m 755 "$target_dir/release/torcho" "$bin/torcho.new"
if [ "$(uname -s)" = Darwin ]; then
  bash scripts/mac-sign "$bin/torcho.new" dev.herdr.torcho
fi
mv -f "$bin/torcho.new" "$bin/torcho"

# Skill steps run through the installed copy only: executing the build output
# directly can raise a macOS TCC prompt on the external volume.
if [ "${HC_INSTALL_NO_SKILL:-0}" = "1" ]; then
  echo "install-local: skipping torcho skill refresh (HC_INSTALL_NO_SKILL=1)"
else
  skill_dir="$HOME/.agents/skills/torcho"
  if [ -e "$skill_dir" ]; then
    cp -R "$skill_dir" "$backup/torcho-skill"
  else
    : > "$backup/torcho-skill.absent"
  fi
  "$bin/torcho" skill install --global
  "$bin/torcho" skill check --global
fi

sh scripts/install-sidebar.sh "$backup"

if [ "${HC_INSTALL_NO_RESTART:-0}" != "1" ]; then
  sh scripts/restart-core.sh "$bin/herdr-core"
fi

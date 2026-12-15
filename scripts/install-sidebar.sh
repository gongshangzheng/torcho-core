#!/bin/sh
# Deploys torcho's sidebar bundle into a Herdr Desktop config root and can
# restore a backup: install-sidebar.sh [<install backup dir>] | --restore <sidebar backup>
set -eu

say() { printf '%s\n' "$*"; }
fail() { printf '%s\n' "install-sidebar: $*" >&2; exit 1; }

if [ "${1:-}" = "--restore" ]; then
  [ "$#" -eq 2 ] || fail "usage: install-sidebar.sh --restore <sidebar backup>"
  backup="$2"
  meta="$backup/meta.txt"
  [ -f "$meta" ] || fail "backup metadata not found: $meta"
  get() { sed -n "s/^$1=//p" "$meta"; }
  root=$(get root)
  [ -n "$root" ] || fail "backup metadata names no config root: $meta"

  mods_kind=$(get mods_kind)
  case "$mods_kind" in
    symlink)
      rm -rf "$root/mods"
      ln -s "$(get mods_target)" "$root/mods"
      [ "$(readlink "$root/mods")" = "$(get mods_target)" ] || fail "mods symlink was not restored"
      ;;
    dir)
      rm -rf "$root/mods"
      cp -RL "$backup/mods" "$root/mods"
      diff -r "$backup/mods" "$root/mods" >/dev/null || fail "mods content differs after restore"
      ;;
    absent) rm -rf "$root/mods" ;;
    *) fail "unknown mods kind in $meta" ;;
  esac

  mkdir -p "$root/layouts"
  layout_kind=$(get layout_kind)
  case "$layout_kind" in
    file)
      rm -f "$root/layouts/main-roles.json"
      cp "$backup/layouts/main-roles.json" "$root/layouts/main-roles.json"
      cmp -s "$backup/layouts/main-roles.json" "$root/layouts/main-roles.json" || fail "layout differs after restore"
      ;;
    absent) rm -f "$root/layouts/main-roles.json" ;;
    *) fail "unknown layout kind in $meta" ;;
  esac

  settings_kind=$(get settings_kind)
  case "$settings_kind" in
    symlink)
      rm -f "$root/settings.json"
      ln -s "$(get settings_target)" "$root/settings.json"
      [ "$(readlink "$root/settings.json")" = "$(get settings_target)" ] || fail "settings symlink was not restored"
      cmp -s "$backup/settings.original.json" "$root/settings.json" || fail "settings content differs after restore"
      ;;
    real)
      rm -f "$root/settings.json"
      cp "$backup/settings.original.json" "$root/settings.json"
      cmp -s "$backup/settings.original.json" "$root/settings.json" || fail "settings differs after restore"
      ;;
    absent) rm -f "$root/settings.json" ;;
    *) fail "unknown settings kind in $meta" ;;
  esac

  shared_kind=$(get shared_kind)
  case "$shared_kind" in
    file)
      rm -f "$root/shared.json"
      cp "$backup/shared.original.json" "$root/shared.json"
      cmp -s "$backup/shared.original.json" "$root/shared.json" || fail "shared differs after restore"
      ;;
    absent) rm -f "$root/shared.json" ;;
    *) fail "unknown shared kind in $meta" ;;
  esac
  say "install-sidebar: restored sidebar state from $backup"
  exit 0
fi

if [ "${HC_INSTALL_NO_SIDEBAR:-0}" = "1" ]; then
  say "install-sidebar: skipping sidebar deployment (HC_INSTALL_NO_SIDEBAR=1)"
  exit 0
fi
if [ "$(id -u)" = "0" ]; then
  say "install-sidebar: skipping sidebar deployment (root install; Herdr Desktop config is user level)"
  exit 0
fi

root="${HERDR_APP_CONFIG_DIR:-$HOME/.config/herdr-app}"
rollback_root="${HC_ROLLBACK_DIR:-$HOME/.local/share/herdr-core/backups}"
script_dir=$(CDPATH= cd -- "$(dirname "$0")" && pwd)
if [ -n "${HERDR_SIDEBAR_BUNDLE:-}" ]; then
  bundle="$HERDR_SIDEBAR_BUNDLE"
elif [ -d "$script_dir/../packaging/herdr-sidebar" ]; then
  bundle=$(CDPATH= cd -- "$script_dir/../packaging/herdr-sidebar" && pwd)
elif [ -d "$script_dir/herdr-sidebar" ]; then
  bundle="$script_dir/herdr-sidebar"
else
  fail "sidebar bundle not found beside $script_dir"
fi
[ -d "$bundle/mods/sheet-side-roles" ] && [ -f "$bundle/layouts/main-roles.json" ] &&
  [ -f "$bundle/settings-fragment.json" ] || fail "sidebar bundle is incomplete: $bundle"

ts="$(date -u +%Y%m%dT%H%M%SZ)-$$"
if [ "$#" -ge 1 ]; then
  backup="${1%/}/sidebar"
else
  backup="$rollback_root/sidebar-$ts"
fi
mkdir -p "$backup/layouts" "$root/layouts"

mods_kind=absent
mods_target=
if [ -L "$root/mods" ]; then
  mods_kind=symlink
  mods_target=$(readlink "$root/mods")
  cp -RL "$root/mods" "$backup/mods"
elif [ -d "$root/mods" ]; then
  mods_kind=dir
  cp -RL "$root/mods" "$backup/mods"
elif [ -e "$root/mods" ]; then
  fail "$root/mods is neither a directory nor a symlink"
fi

layout_kind=absent
if [ -e "$root/layouts/main-roles.json" ] || [ -L "$root/layouts/main-roles.json" ]; then
  layout_kind=file
  cp -L "$root/layouts/main-roles.json" "$backup/layouts/main-roles.json"
fi

settings_kind=absent
settings_target=
if [ -L "$root/settings.json" ]; then
  settings_kind=symlink
  settings_target=$(readlink "$root/settings.json")
  [ -f "$root/settings.json" ] || fail "settings symlink does not resolve to a file: $settings_target"
  cp -L "$root/settings.json" "$backup/settings.original.json"
elif [ -f "$root/settings.json" ]; then
  settings_kind=real
  cp "$root/settings.json" "$backup/settings.original.json"
elif [ -e "$root/settings.json" ]; then
  fail "$root/settings.json is not a regular file"
fi

shared_kind=absent
if [ -L "$root/shared.json" ]; then
  shared_kind=file
  cp -L "$root/shared.json" "$backup/shared.original.json"
elif [ -f "$root/shared.json" ]; then
  shared_kind=file
  cp "$root/shared.json" "$backup/shared.original.json"
fi

{
  printf 'root=%s\n' "$root"
  printf 'mods_kind=%s\n' "$mods_kind"
  printf 'mods_target=%s\n' "$mods_target"
  printf 'layout_kind=%s\n' "$layout_kind"
  printf 'settings_kind=%s\n' "$settings_kind"
  printf 'settings_target=%s\n' "$settings_target"
  printf 'shared_kind=%s\n' "$shared_kind"
  printf 'bundle=%s\n' "$bundle"
} > "$backup/meta.txt"
mkdir -p "$rollback_root"
ln -sfn "$backup" "$rollback_root/latest-sidebar"
say "install-sidebar: backed up existing sidebar state to $backup"

trap 'rc=$?; if [ "$rc" -ne 0 ] && [ "${SIDEBAR_COMMITTED:-0}" != "1" ]; then printf "%s\n" "install-sidebar: deployment failed; rolling back from $backup" >&2; trap - EXIT; sh "$0" --restore "$backup" || printf "%s\n" "install-sidebar: rollback failed; backup kept at $backup" >&2; exit "$rc"; fi' EXIT

if [ "$mods_kind" = "symlink" ]; then
  staged="$root/.mods.install.$$"
  rm -rf "$staged"
  mkdir -p "$staged"
  cp -RL "$root/mods/." "$staged/"
  rm -rf "$staged/sheet-side-roles"
  cp -R "$bundle/mods/sheet-side-roles" "$staged/sheet-side-roles"
  rm "$root/mods"
  mv "$staged" "$root/mods"
  say "install-sidebar: materialized mods as a real directory and reported symlink target $mods_target"
else
  mkdir -p "$root/mods"
  rm -rf "$root/mods/sheet-side-roles"
  cp -R "$bundle/mods/sheet-side-roles" "$root/mods/sheet-side-roles"
fi

rm -f "$root/layouts/main-roles.json"
cp "$bundle/layouts/main-roles.json" "$root/layouts/main-roles.json"

if [ "$settings_kind" = "symlink" ]; then
  staged="$root/.settings.install.$$"
  cp -L "$root/settings.json" "$staged"
  rm "$root/settings.json"
  mv "$staged" "$root/settings.json"
  say "install-sidebar: replaced settings symlink with a real copy (source link target $settings_target)"
fi
python3 - "$root/settings.json" "$bundle/settings-fragment.json" <<'PY'
import json, os, sys
settings_path, fragment_path = sys.argv[1], sys.argv[2]
settings = {}
if os.path.exists(settings_path):
    with open(settings_path, encoding="utf-8") as f:
        settings = json.load(f)
with open(fragment_path, encoding="utf-8") as f:
    fragment = json.load(f)
layouts = settings.get("layouts")
if not isinstance(layouts, dict):
    layouts = {}
for name, entry in fragment.get("layouts", {}).items():
    layouts[name] = entry
settings["layouts"] = layouts
tmp = settings_path + ".tmp"
with open(tmp, "w", encoding="utf-8") as f:
    json.dump(settings, f, indent=2)
    f.write("\n")
os.replace(tmp, settings_path)
PY
say "install-sidebar: merged layouts.main-roles into $root/settings.json"

herdr_app() { HERDR_APP_HOME="$root" herdr-app "$@"; }
if command -v herdr-app >/dev/null 2>&1 && herdr_app status >/dev/null 2>&1 &&
  herdr_app commands 2>/dev/null | grep -q '"layout.switch"'; then
  herdr_app do layout.switch '{"name":"main-roles"}' >/dev/null ||
    fail "herdr-app layout.switch main-roles failed"
  say "install-sidebar: activated layout main-roles through herdr-app layout.switch"
else
  if [ -L "$root/shared.json" ]; then
    staged="$root/.shared.install.$$"
    cp -L "$root/shared.json" "$staged"
    rm "$root/shared.json"
    mv "$staged" "$root/shared.json"
  fi
  python3 - "$root/shared.json" <<'PY'
import json, os, sys
path = sys.argv[1]
shared = {}
if os.path.exists(path):
    with open(path, encoding="utf-8") as f:
        shared = json.load(f)
shared["layout"] = "main-roles"
tmp = path + ".tmp"
with open(tmp, "w", encoding="utf-8") as f:
    json.dump(shared, f, indent=2)
    f.write("\n")
os.replace(tmp, path)
PY
  say "install-sidebar: activated layout main-roles in $root/shared.json (herdr-app not running or layout.switch unavailable)"
fi

if command -v herdr-app >/dev/null 2>&1; then
  say "install-sidebar: checking mod with herdr-app check $root/mods/sheet-side-roles"
  herdr_app check "$root/mods/sheet-side-roles" || fail "herdr-app check failed for $root/mods/sheet-side-roles"
else
  say "install-sidebar: herdr-app is not on PATH; skipped herdr-app check"
fi

SIDEBAR_COMMITTED=1
say "install-sidebar: deployed bundle $bundle to $root; backup: $backup"
say "install-sidebar: Herdr Desktop was not restarted; restart it if the sidebar mod does not reload on its own"

#!/bin/sh
# Builds release binaries (herdr-core and torcho) from the Cargo-configured
# target directory, archives the previous installation for one-command rollback,
# installs into ~/.local/bin (or HC_INSTALL_DIR), writes PROVENANCE.json
# (sealed inside Torcho Core.app on macOS with build hashes, and at
# ~/.local/share/torcho-core/PROVENANCE.json with installed binary hashes),
# adds a herdr-core link to the active bundle when that entry is absent,
# preserves an existing herdr-core with a notice, and restarts the core cleanly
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
  mkdir -p "$token_dir"
  chmod 700 "$token_dir"
  if [ -e "$token_file" ]; then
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

link_herdr_core() {
  if [ -e "$1/herdr-core" ] || [ -L "$1/herdr-core" ]; then
    echo "install-local: keeping existing $1/herdr-core; not overwriting it"
  else
    ln -s "$2/current/Contents/MacOS/herdr-core" "$1/herdr-core"
  fi
}

bundle_version() {
  python3 - "$1" <<'EOF'
import plistlib, sys
with open(sys.argv[1], "rb") as f:
    print(plistlib.load(f).get("CFBundleShortVersionString", ""))
EOF
}

write_provenance() {
  prov_out="$1"
  prov_version="$2"
  prov_build_time="$3"
  prov_herdr_build="$4"
  prov_torcho_build="$5"
  prov_herdr_installed="$6"
  prov_torcho_installed="$7"
  prov_entry="$8"
  prov_bundle="$9"
  prov_branch=$(git rev-parse --abbrev-ref HEAD)
  prov_commit=$(git rev-parse HEAD)
  prov_dirty=false
  if [ -n "$(git status --porcelain)" ]; then
    prov_dirty=true
  fi
  prov_worktree=$(git rev-parse --show-toplevel)
  prov_cargo=$(cargo --version)
  prov_rustc=$(rustc --version)
  mkdir -p "$(dirname "$prov_out")"
  prov_tmp="$prov_out.tmp.$$"
  if ! python3 - "$prov_tmp" \
    "$prov_version" \
    "$prov_branch" \
    "$prov_commit" \
    "$prov_dirty" \
    "$prov_worktree" \
    "$prov_build_time" \
    "$prov_cargo" \
    "$prov_rustc" \
    "$prov_herdr_build" \
    "$prov_torcho_build" \
    "$prov_herdr_installed" \
    "$prov_torcho_installed" \
    "$prov_entry" \
    "$prov_bundle" <<'EOF'
import hashlib, json, sys

def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()

(
    out_path,
    version,
    branch,
    commit,
    dirty,
    worktree,
    build_time,
    cargo_version,
    rustc_version,
    herdr_build,
    torcho_build,
    herdr_installed,
    torcho_installed,
    entry,
    bundle_path,
) = sys.argv[1:]

record = {
    "package": "torcho-core",
    "version": version,
    "profile": "release-local",
    "sourceBranch": branch,
    "sourceCommit": commit,
    "sourceCommitShort": commit[:8],
    "sourceDirty": dirty == "true",
    "sourceWorktree": worktree,
    "buildTime": build_time,
    "cargoVersion": cargo_version,
    "rustcVersion": rustc_version,
    "herdrCoreBuildSha256": sha256_file(herdr_build),
    "torchoBuildSha256": sha256_file(torcho_build),
    "entry": entry,
}
if herdr_installed:
    record["herdrCoreSha256"] = sha256_file(herdr_installed)
if torcho_installed:
    record["torchoSha256"] = sha256_file(torcho_installed)
if bundle_path:
    record["bundlePath"] = bundle_path

with open(out_path, "w", encoding="utf-8") as f:
    json.dump(record, f, indent=2)
    f.write("\n")
EOF
  then
    rm -f "$prov_tmp"
    echo "install-local: failed to write $prov_out" >&2
    exit 1
  fi
  mv -f "$prov_tmp" "$prov_out"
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

nice -n 10 cargo build --locked --profile release-local --bins
build_time=$(date -u +%Y-%m-%dT%H:%M:%SZ)

bin="${HC_INSTALL_DIR:-$HOME/.local/bin}"
share_base="$HOME/.local/share/torcho-core"
rollback_root="${HC_ROLLBACK_DIR:-$share_base/backups}"
mkdir -p "$bin" "$rollback_root"

ts="$(date -u +%Y%m%dT%H%M%SZ)-$$"
backup="$rollback_root/$ts"
mkdir -p "$backup"
printf '%s\n' "$bin" > "$backup/install_dir.txt"

if [ "$(uname -s)" = Darwin ]; then
  if [ -d "$share_base/active/Torcho Core.app" ]; then
    /usr/bin/ditto "$share_base/active/Torcho Core.app" "$backup/Torcho Core.app"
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
  app="$target_dir/release-local/Torcho Core.app"
  active_app="$share_base/active/Torcho Core.app"
  rm -rf "$app"
  sh scripts/mac-bundle "$target_dir/release-local/herdr-core" "$app" dev.herdr.core "$target_dir/release-local/torcho"
  app_version=$(bundle_version "$app/Contents/Info.plist")
  # Write before signing so codesign seals PROVENANCE.json inside the bundle.
  # Bundle signing re-signs CFBundleExecutable (herdr-core) to hash CodeResources,
  # so post-sign binary hashes can only live outside the bundle in share_base.
  write_provenance \
    "$app/Contents/Resources/PROVENANCE.json" \
    "$app_version" \
    "$build_time" \
    "$target_dir/release-local/herdr-core" \
    "$target_dir/release-local/torcho" \
    "" \
    "" \
    "$bin/hc" \
    "$active_app"
  bash scripts/mac-sign "$app"
  codesign --verify --strict "$app"
  "$app/Contents/MacOS/herdr-core" --hc-install-bundle "$app/Contents/MacOS/herdr-core" "$bin/hc"
  link_herdr_core "$bin" "$share_base"
  write_provenance \
    "$share_base/PROVENANCE.json" \
    "$app_version" \
    "$build_time" \
    "$target_dir/release-local/herdr-core" \
    "$target_dir/release-local/torcho" \
    "$active_app/Contents/MacOS/herdr-core" \
    "$active_app/Contents/MacOS/torcho" \
    "$bin/hc" \
    "$active_app"
else
  install -m 755 "$target_dir/release-local/herdr-core" "$bin/herdr-core.new"
  mv -f "$bin/herdr-core.new" "$bin/herdr-core"
  install -m 755 "$target_dir/release-local/torcho" "$bin/torcho.new"
  mv -f "$bin/torcho.new" "$bin/torcho"
  [ -e "$bin/hc" ] || [ -L "$bin/hc" ] || ln -s herdr-core "$bin/hc"
  lin_version=$("$bin/herdr-core" --version)
  lin_version=${lin_version#hc }
  write_provenance \
    "$share_base/PROVENANCE.json" \
    "$lin_version" \
    "$build_time" \
    "$target_dir/release-local/herdr-core" \
    "$target_dir/release-local/torcho" \
    "$bin/herdr-core" \
    "$bin/torcho" \
    "$bin/hc" \
    ""
fi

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
  "$bin/torcho" config skill install --global
  "$bin/torcho" config skill check --global
fi

if [ "${HC_INSTALL_NO_RESTART:-0}" != "1" ]; then
  if [ "$(uname -s)" = Darwin ]; then
    sh scripts/restart-core.sh "$bin/hc"
  else
    sh scripts/restart-core.sh "$bin/herdr-core"
  fi
fi

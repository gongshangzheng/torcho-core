#!/bin/sh
# Builds a previous release (a git ref) and checks that updating from it to
# this tree keeps every terminal and machine running: tests/upgrade.rs.
# Usage: scripts/upgrade-test.sh <ref>   (CI: the last release tag)
set -eu
ref=${1:?usage: scripts/upgrade-test.sh <git ref of the previous release>}
root=$(git rev-parse --show-toplevel)
sha=$(git -C "$root" rev-parse --short "$ref")
dir=/var/tmp/hc-upgrade/$sha
bin=$dir/herdr-core
torcho=$dir/torcho
has_torcho=$(git -C "$root" show "$ref:crates/herdr-core/Cargo.toml" | grep -c '^name = "torcho"$' || true)
if [ ! -x "$bin" ] || { [ "$has_torcho" -gt 0 ] && [ ! -x "$torcho" ]; }; then
    src=/var/tmp/hc-upgrade/$sha-src
    rm -rf "$src"
    git -C "$root" worktree add --detach "$src" "$ref"
    # Ghostty: this checkout's when the ref pins the same commit, else fetched.
    if [ "$(git -C "$root" ls-tree "$ref" vendor/ghostty)" = "$(git -C "$root" ls-tree HEAD vendor/ghostty)" ]; then
        rmdir "$src/vendor/ghostty" && ln -s "$root/vendor/ghostty" "$src/vendor/ghostty"
    else
        git -C "$src" submodule update --init --depth 1 vendor/ghostty
    fi
    bins="--bin herdr-core"
    if [ "$has_torcho" -gt 0 ]; then bins="$bins --bin torcho"; else rm -f /var/tmp/hc-upgrade/target/debug/torcho; fi
    (cd "$src" && CARGO_TARGET_DIR=/var/tmp/hc-upgrade/target cargo build --locked -q $bins)
    mkdir -p "$dir"
    cp /var/tmp/hc-upgrade/target/debug/herdr-core "$bin"
    if [ "$has_torcho" -gt 0 ]; then cp /var/tmp/hc-upgrade/target/debug/torcho "$torcho"; fi
    git -C "$root" worktree remove --force "$src"
fi
if [ "$has_torcho" -gt 0 ]; then
    old_hc=$("$bin" --version)
    old_torcho=$("$torcho" --version)
    [ "${old_hc#hc }" = "${old_torcho#torcho }" ] || {
        echo "upgrade-test: previous herdr-core ($old_hc) and torcho ($old_torcho) versions differ" >&2
        exit 1
    }
fi
cd "$root"
HC_OLD_BIN="$bin" cargo test --locked -q --test upgrade -- --nocapture

#!/bin/sh
set -eu

REPO_ROOT="$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)"
SCRIPT="$REPO_ROOT/scripts/install-local.sh"
SCRATCH="$(mktemp -d /var/tmp/install-local-provenance-test.XXXXXX)"
trap 'rm -rf "$SCRATCH"' EXIT INT TERM

bash -n "$SCRIPT"
sh -n "$SCRIPT"

mkdir -p "$SCRATCH/stubs" "$SCRATCH/repo" "$SCRATCH/app/Contents/MacOS" "$SCRATCH/share"
cat > "$SCRATCH/stubs/cargo" <<'EOF'
#!/bin/sh
echo "cargo 1.99.0-stub (000000000 2026-12-31)"
EOF
cat > "$SCRATCH/stubs/rustc" <<'EOF'
#!/bin/sh
echo "rustc 1.99.0-stub (000000000 2026-12-31)"
EOF
chmod +x "$SCRATCH/stubs/cargo" "$SCRATCH/stubs/rustc"

(
  cd "$SCRATCH/repo"
  git init -q -b main
  git config user.email test@example.com
  git config user.name Test
  printf 'fixture\n' > file.txt
  git add file.txt
  git commit -q -m "init"
)

printf 'unsigned-herdr-core' > "$SCRATCH/herdr-core.build"
printf 'unsigned-torcho' > "$SCRATCH/torcho.build"
cp /usr/bin/true "$SCRATCH/app/Contents/MacOS/herdr-core"
cp /usr/bin/true "$SCRATCH/app/Contents/MacOS/torcho"
sed 's/@VERSION@/0.1.23/g; s|<string>dev.herdr.core</string>|<string>dev.herdr.core.test</string>|' \
  "$REPO_ROOT/distribution/macos-Info.plist" > "$SCRATCH/app/Contents/Info.plist"

PATH="$SCRATCH/stubs:$PATH" sh -c '
  set -eu
  script="$1"
  scratch="$2"
  cd "$scratch/repo"
  . "$script"
  version=$(bundle_version "$scratch/app/Contents/Info.plist")
  [ "$version" = "0.1.23" ]
  write_provenance \
    "$scratch/app/Contents/Resources/PROVENANCE.json" \
    "$version" \
    "2026-12-31T10:00:00Z" \
    "$scratch/herdr-core.build" \
    "$scratch/torcho.build" \
    "" \
    "" \
    "$scratch/bin/hc" \
    "$scratch/share/active/Torcho Core.app"
  if [ "$(uname -s)" = Darwin ]; then
    codesign --force --options runtime --identifier dev.herdr.torcho.test --sign - "$scratch/app/Contents/MacOS/torcho"
    codesign --force --options runtime --identifier dev.herdr.core.test --sign - "$scratch/app/Contents/MacOS/herdr-core"
    codesign --force --options runtime --identifier dev.herdr.core.test --sign - "$scratch/app"
    codesign --verify --strict "$scratch/app"
  fi
  write_provenance \
    "$scratch/share/PROVENANCE.json" \
    "$version" \
    "2026-12-31T10:00:00Z" \
    "$scratch/herdr-core.build" \
    "$scratch/torcho.build" \
    "$scratch/app/Contents/MacOS/herdr-core" \
    "$scratch/app/Contents/MacOS/torcho" \
    "$scratch/bin/hc" \
    "$scratch/share/active/Torcho Core.app"
  printf "dirty\n" >> "$scratch/repo/file.txt"
  write_provenance \
    "$scratch/share/PROVENANCE-dirty.json" \
    "$version" \
    "2026-12-31T10:00:01Z" \
    "$scratch/herdr-core.build" \
    "$scratch/torcho.build" \
    "$scratch/app/Contents/MacOS/herdr-core" \
    "$scratch/app/Contents/MacOS/torcho" \
    "$scratch/bin/hc" \
    "$scratch/share/active/Torcho Core.app"
' test-provenance "$SCRIPT" "$SCRATCH"

python3 - "$SCRATCH" <<'EOF'
import hashlib, json, subprocess, sys
from pathlib import Path

scratch = Path(sys.argv[1])

def sha256(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()

commit = subprocess.check_output(["git", "-C", str(scratch / "repo"), "rev-parse", "HEAD"], text=True).strip()
worktree = subprocess.check_output(["git", "-C", str(scratch / "repo"), "rev-parse", "--show-toplevel"], text=True).strip()

bundle = json.loads((scratch / "app/Contents/Resources/PROVENANCE.json").read_text())
assert bundle["package"] == "torcho-core"
assert bundle["version"] == "0.1.23"
assert bundle["profile"] == "release-local"
assert bundle["sourceBranch"] == "main"
assert bundle["sourceCommit"] == commit
assert bundle["sourceCommitShort"] == commit[:8]
assert bundle["sourceDirty"] is False
assert bundle["sourceWorktree"] == worktree
assert bundle["buildTime"] == "2026-12-31T10:00:00Z"
assert bundle["cargoVersion"] == "cargo 1.99.0-stub (000000000 2026-12-31)"
assert bundle["rustcVersion"] == "rustc 1.99.0-stub (000000000 2026-12-31)"
assert bundle["herdrCoreBuildSha256"] == sha256(scratch / "herdr-core.build")
assert bundle["torchoBuildSha256"] == sha256(scratch / "torcho.build")
assert "herdrCoreSha256" not in bundle
assert "torchoSha256" not in bundle
assert bundle["entry"] == str(scratch / "bin/hc")
assert bundle["bundlePath"] == str(scratch / "share/active/Torcho Core.app")

share = json.loads((scratch / "share/PROVENANCE.json").read_text())
assert share["sourceDirty"] is False
assert share["herdrCoreBuildSha256"] == sha256(scratch / "herdr-core.build")
assert share["torchoBuildSha256"] == sha256(scratch / "torcho.build")
assert share["herdrCoreSha256"] == sha256(scratch / "app/Contents/MacOS/herdr-core")
assert share["torchoSha256"] == sha256(scratch / "app/Contents/MacOS/torcho")

dirty = json.loads((scratch / "share/PROVENANCE-dirty.json").read_text())
assert dirty["sourceDirty"] is True
EOF

echo "install-local-provenance-test: ok"

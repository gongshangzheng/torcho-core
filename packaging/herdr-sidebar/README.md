# torcho sidebar bundle (Herdr Desktop)

This directory is torcho's deployment snapshot of the Herdr Desktop sidebar.
`scripts/install-sidebar.sh` deploys it; `scripts/install-local.sh` and the
Unix release installer call that script automatically. MyConf keeps its
dotfiles copy at `~/MyConf/agents/herdr-app/`, but that copy is no longer the
installation path.

## Snapshot source

- Source root: `~/MyConf/agents/herdr-app/`
- Mod source: `~/MyConf/agents/herdr-app/mods/sheet-side-roles/` (all runtime
  files except `.state/`, `backups/`, and other run-state paths)
- Layout source: `~/MyConf/agents/herdr-app/layouts/main-roles.json`
- Settings source: `layouts.main-roles` entry in
  `~/MyConf/agents/herdr-app/settings.json`, stored as
  `settings-fragment.json` for merging into the deployed `settings.json`
- MyConf repository HEAD at snapshot: `0343193492a0f1612e73b8f812e4fb509c02d6e0`
- Last source commit: `7177947b6b525b3e9251051f701a20cf883c392a`
  (`feat(herdr-app): read torcho role and title labels in sheet-side-roles (item67 leaf 2.1)`)
- Snapshot date: 2026-12-16 (CST)

## Contents

- `mods/sheet-side-roles/`: the sidebar mod as currently active in MyConf
- `layouts/main-roles.json`: the main-roles layout
- `settings-fragment.json`: only the `layouts.main-roles` settings entry

## Resync from MyConf

Run from the repository root after pulling or changing MyConf:

```sh
src="${HERDR_SIDEBAR_SOURCE:-$HOME/MyConf/agents/herdr-app}"
rm -rf packaging/herdr-sidebar/mods/sheet-side-roles
cp -R "$src/mods/sheet-side-roles" packaging/herdr-sidebar/mods/sheet-side-roles
find packaging/herdr-sidebar/mods/sheet-side-roles \
  \( -name .state -o -name backups -o -name '*.bak' -o -name '*.bak-*' \) \
  -prune -exec rm -rf {} +
cp "$src/layouts/main-roles.json" packaging/herdr-sidebar/layouts/main-roles.json
python3 - "$src/settings.json" packaging/herdr-sidebar/settings-fragment.json <<'PY'
import json, sys
settings = json.load(open(sys.argv[1], encoding="utf-8"))
fragment = {"layouts": {"main-roles": settings["layouts"]["main-roles"]}}
with open(sys.argv[2], "w", encoding="utf-8") as f:
    json.dump(fragment, f, indent=2)
    f.write("\n")
PY
```

Update the commit hash and snapshot date in this file when resyncing, then
deploy with `sh scripts/install-sidebar.sh` or `sh scripts/install-local.sh`.

## Deploy, verify, and roll back

`scripts/install-sidebar.sh` targets `${HERDR_APP_CONFIG_DIR:-$HOME/.config/herdr-app}`:

- Backs up the prior mods, layout, settings, shared state, and rollback
  metadata (inside `~/.local/share/herdr-core/backups/<install-backup>/sidebar`
  when called by `install-local.sh`, otherwise
  `~/.local/share/herdr-core/backups/sidebar-<timestamp>`).
- Materializes a symlinked `mods` directory as a real directory while keeping
  every unrelated mod, then replaces `mods/sheet-side-roles` from this bundle.
  It never writes through to MyConf.
- Replaces `layouts/main-roles.json` from this bundle.
- Replaces a symlinked `settings.json` with a real copy, then merges the
  `layouts.main-roles` fragment while keeping all other keys.
- Activates layout `main-roles` through `herdr-app layout.switch` when Herdr
  Desktop is running and the command exists, otherwise through the `layout`
  key in `shared.json`.
- Runs `herdr-app check <root>/mods/sheet-side-roles` when `herdr-app` is
  available and rolls back the whole sidebar deployment on failure.

`HC_INSTALL_NO_SIDEBAR=1` skips deployment; root installs skip it and print
the reason. Windows uses `scripts/install-sidebar.ps1`, the PowerShell mirror
of `install-sidebar.sh`, which reads the same `HERDR_APP_CONFIG_DIR`,
`HC_ROLLBACK_DIR`, `HERDR_SIDEBAR_BUNDLE`, and `HC_INSTALL_NO_SIDEBAR`
variables and takes `[<install backup dir>]` or `-Restore <sidebar backup>`.
`scripts/install-local.ps1` and the published Windows zip carry and run it.
Restore with `sh scripts/rollback-local.sh [install backup]` when the backup
contains a sidebar snapshot, or
`sh scripts/install-sidebar.sh --restore <sidebar backup>` (on Windows,
`powershell -File scripts/install-sidebar.ps1 -Restore <sidebar backup>`).

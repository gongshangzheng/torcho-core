## Deploy and manage the Herdr Desktop sidebar

The torcho sidebar bundle ships as a deployment snapshot in
`packaging/herdr-sidebar/`: `mods/sheet-side-roles/`,
`layouts/main-roles.json`, and `settings-fragment.json` carrying only the
`layouts.main-roles` entry. The snapshot's README records the MyConf source
paths, the MyConf commit hash, and the commands that resync the bundle from
`~/MyConf/agents/herdr-app/`. The bundle is the install source; MyConf keeps
its dotfiles copy but is not the installation path.

Both Unix installers deploy the sidebar by default after the skill step.
`sh scripts/install-local.sh` calls `sh scripts/install-sidebar.sh` with the
install backup directory, and the published `distribution/install.sh` runs the
`install-sidebar.sh` carried in the release archive beside `herdr-sidebar/`.
Set `HC_INSTALL_NO_SIDEBAR=1` to skip the sidebar step; root installs skip it
and print the reason because the Herdr Desktop config is user level. Run
`sh scripts/install-sidebar.sh` by itself to deploy or repair the sidebar
without rebuilding binaries. On Windows the installers print that the sidebar
mirror is not implemented in this wave.

The deployment target is `${HERDR_APP_CONFIG_DIR:-$HOME/.config/herdr-app}`.
The script backs up the prior mods content and symlink target,
`layouts/main-roles.json`, `settings.json`, `shared.json`, and rollback
metadata to `~/.local/share/herdr-core/backups/sidebar-<timestamp>` (inside
`<install backup>/sidebar` when called by `scripts/install-local.sh`). It
then deploys these parts:

- `mods/sheet-side-roles`: a symlinked `mods` directory is first materialized
  as a real directory with every existing mod copied and the old symlink target
  recorded, then `sheet-side-roles` is replaced from the bundle. A real `mods`
  directory keeps its other mods untouched. The script never writes through a
  symlink into MyConf.
- `layouts/main-roles.json`: replaced from the bundle after backing up the old
  file.
- `settings.json`: a symlinked file is replaced by a real copy first; then
  `python3` merges the `layouts.main-roles` fragment while preserving every
  other key.
- Layout activation: if `herdr-app` is running and provides `layout.switch`,
  the script runs `herdr-app do layout.switch '{"name":"main-roles"}'`;
  otherwise it merges the `layout` key of `shared.json` to `main-roles`.

After deployment the script runs
`herdr-app check "$HOME/.config/herdr-app/mods/sheet-side-roles"` when
`herdr-app` is on PATH and prints the result; with `HERDR_APP_CONFIG_DIR` set,
use that root's `mods/sheet-side-roles` path. A failing check rolls the whole
sidebar deployment back to the backup and exits non-zero.

Verify a deployment in two steps. First confirm the deployed files match the
bundle in the checkout:

```sh
root="${HERDR_APP_CONFIG_DIR:-$HOME/.config/herdr-app}"
diff -r packaging/herdr-sidebar/mods/sheet-side-roles "$root/mods/sheet-side-roles"
cmp packaging/herdr-sidebar/layouts/main-roles.json "$root/layouts/main-roles.json"
herdr-app check "$root/mods/sheet-side-roles"
```

`torcho skill check --global` only verifies the four installed skill files
(`SKILL.md`, `references/agent-skill-boundaries.org`,
`references/herdr-sidebar.md`, and `.verbatim-manifest.json`); it does not
check or repair the sidebar. Use the
comparison and `herdr-app check` above for the sidebar.

To repair the sidebar, rerun `sh scripts/install-sidebar.sh` or
`sh scripts/install-local.sh`. To roll back, run
`sh scripts/rollback-local.sh [install-backup]`; when that backup contains a
`sidebar` snapshot it restores the mods symlink or directory, layout,
settings, and shared state and verifies the restored content against the
backup. A standalone sidebar backup is restored with
`sh scripts/install-sidebar.sh --restore <sidebar-backup>`. The deployment
script never restarts Herdr Desktop. Herdr Desktop reloads a saved mod in
place; the deployment leaves the running window in place and reports any mod
load error through `herdr-app status` and `herdr-app check`. Restart Herdr
Desktop only when an updated sidebar does not appear in the window.

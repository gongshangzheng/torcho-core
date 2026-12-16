# sheet-side-roles — source and sync notes

This folder is the runtime payload of the `standard-herdr` orchestration preset:
`orch herdr link` turns it into `<herdr-home>/mods/sheet-side-roles` (a directory
link), and `<herdr-home>/layouts/main-roles.json` is seeded from the sibling
`layouts/` folder.

## Upstream

`mod.json` records `cloned_from: { "name": "sheet-side", "version": "0.1.20" }`.
The base is Herdr Desktop's shipped `sheet-side` mod for that version; this copy
is a fork, not a fresh clone. Stated upstream (`mod.json` itself):

```json
{ "place": "none", "cloned_from": { "name": "sheet-side", "version": "0.1.20" } }
```

## Local work in this fork

Added files (absent from the shipped `sheet-side` of 0.1.20):

- `agent-colors.js` — the role padding/colour table
- `agent-status.js` — parent/child status, Background and helper-status model
- `links.js` — `agents.links` reading and pruning
- `nest-menu.js` — "Nest under…" / "Make independent" menu
- `park.js` — parked agents, auto-park timer
- `roles-model.js` — `ROLES` table, `Architect = ROLES[0]`, `roleOf()`
- `row-menu.js` — the per-row right-click menu
- `sort-menu.js` — the list sort menu

Modified files (larger than shipped): `agents.js` (nested rows, status sections,
role badges), `main.js` (wiring), `menus.js`, `spaces.js`, `sidebar.js`.

## torcho label contract

Delegated runs created by torcho (Item 67) label their terminals with
`torcho.role`, `torcho.perm`, `torcho.title` and `torcho.run`; this mod reads
only `torcho.role` and `torcho.title` and never the retired pre-torcho label.

- Role badge precedence: `torcho.role` label -> `pane_name` prefix -> terminal
  name prefix -> Executor. Hand-made terminals keep the `ROLES` word table
  (including `omni`).
- Main row: a present `torcho.title` is shown before any derived title.
  Helper subrow title order: `torcho.title` -> terminal name -> template name
  -> program name -> address.
- The row menu rename writes `torcho.role=<word>`; an empty word writes
  `torcho.role=` to clear it, and regular rows keep the pane title prefix in
  sync. No orphan grouping is added, and unlisted subrows still open through
  `terminal.peek`.
- Helper status: a live helper without an OSC status word (such as a pane-less
  executor that never reports) shows Running with the existing working
  spinner; reported working spins, idle/done/blocked/error keep their own
  marks (error maps to blocked), and finished or non-live helpers stay out of
  the list and the Background classification.

## What is deliberately not in this folder

- `gpui-kit.d.ts` (829.8 KB) and `jsconfig.json` are editor/type aids. Removing
  them keeps `herdr-app check <folder>` passing; they change nothing at runtime.
  Note that `herdr-app check` itself writes both files back into the folder it
  checks, so they are gitignored rather than vendored.
- `README.md` is replaced by this note plus
  `../../references/layout.md` and `../../SKILL.md`.

## Sync rule

Upgrading the Herdr app can change the shipped `sheet-side`. When that happens,
diff the shipped mod against this folder by hand and re-apply the local additions
listed above; there is no automatic upstream merge. Keep `mod.json`'s
`cloned_from` block as recorded by the app.

## Redistribution

This folder is a derivative of a Herdr-shipped mod. Confirm the upstream licence
covers republishing it in this repository before making the repository public;
the preset does not restate or replace that licence.

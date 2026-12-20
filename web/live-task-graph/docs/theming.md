# Theming and accessibility

## Imports

```ts
import '@xyflow/react/dist/style.css';
import '@live-task-graph/react-flow/theme.css';
```

All component styles are scoped under `.ltg-root`; the React Flow base stylesheet is imported by the host (see `examples/torcho-graph/src/main.tsx`). The theme stylesheet uses CSS custom properties on `.ltg-root` and switches to the light palette through `[data-ltg-theme='light']`.

## Theme selection

`theme` accepts `'dark' | 'light' | 'auto'`. `auto` resolves through `prefers-color-scheme` and listens for changes. Pressing `T` toggles between dark and light in the component; the current mode is reflected in `data-ltg-theme` on the root element and passed to consumers through `callbacks.onThemeChange` only when the host wires it (the component also observes its internal toggle).

## CSS variables

| Variable | Role |
| --- | --- |
| `--ltg-bg`, `--ltg-bg-elev` | Page and elevated surface backgrounds |
| `--ltg-panel`, `--ltg-panel-2`, `--ltg-panel-3` | Cards, inspector surfaces, hover layers |
| `--ltg-chip` | Neutral chip and badge fill |
| `--ltg-line`, `--ltg-line-strong` | Borders and separators |
| `--ltg-ink`, `--ltg-ink-2`, `--ltg-ink-3`, `--ltg-ink-4` | Text hierarchy |
| `--ltg-accent`, `--ltg-accent-soft`, `--ltg-accent-ink` | Primary action, selection, focus path highlight |
| `--ltg-blue`, `--ltg-teal`, `--ltg-amber`, `--ltg-rose`, `--ltg-violet`, `--ltg-slate` | State, dependency, conflict and role accents |
| `--ltg-edge-tree`, `--ltg-edge-dep` | Edge strokes |
| `--ltg-dot` | Stage dot grid |
| `--ltg-shadow` | Panel shadows |
| `--ltg-font-sans`, `--ltg-font-mono` | Typography |
| `--ltg-focus` | Keyboard focus ring (`box-shadow`) |

The dark palette mirrors the prototype (`#0a0e13` background, `#e9eff6` ink, `#ff914d` accent, `#6cb6ff` blue, `#4fd1b0` teal, `#ffc266` amber, `#ff7b8a` rose, `#b69cff` violet). The light palette uses `#f2efe7` / `#fffdf8` surfaces with darker contrast-safe accents (`#d95f1e`, `#1f5fa8`, `#0b7562`, `#8a5a0a`, `#b02a3d`).

Hosts can override any variable inside `.ltg-root` or provide a custom node/edge/inspector/toolbar/minimap/replayDock slot.

## Semantic encoding

State is never encoded by color alone:

- Task state badges use square-corner chips with a glyph and text: `○ TODO`, `▸ DOING`, `◷ WAITING`, `✓ DONE`, `⊗ CANCELLED`, `⊘ ABORTED`; a matching left color bar repeats the state.
- Run state chips are pill-shaped with dashes and glyphs: `◇ Admitted`, `◈ Provisioned`, `◉ Executing`, `◍ Settled`, `✓ Verified`, `▣ Reaped`, `⊘ Terminated/Blocked`, `◆ NeedsHuman`. Unassigned leaves show `— 未分配`.
- Role chips use distinct shapes/glyphs: `⬢ M` Manager, `● E` Executor, `◆ V` Verifier and a neutral glyph for other `work_role` values.
- Wait badges are separate chips with glyph and text (`◈ 等待审批`, `◇ 资源冲突`, `◧ 写域冲突`, `↳ 等待依赖`, `▣ 待收割`).
- Edge styles: solid tree edges, dashed dependency edges (teal when satisfied, amber when pending), dotted rose conflict edges labeled `!`. Conflict lines are also labelled in the dependency view cards.
- Replay highlights combine border color and text badges (`新增`, `变化`), and removed nodes render as faded dashed ghosts.

## Responsive layout

- Wide (≥ 1180 px): graph stage plus a 340–372 px inspector sidebar, full toolbar and status bar.
- Medium (≤ 1180 px): inspector narrows to 340 px and the brand subtitle and header metadata collapse.
- Narrow (≤ 900 px): the inspector becomes an off-canvas drawer with a scrim; minimap hides; the inspector opens when a node is selected and is closed by the scrim, `Esc` or the close button. In the dependency view the graph keeps all nodes reachable through the stage scroll/pan.
- Phone (≤ 600 px): the brand name hides, share button hides, the inspector state grid stacks into one column, the toolbar and view tabs scroll horizontally and the bar never forces page-level horizontal scrolling.

## Keyboard map

| Key | Action |
| --- | --- |
| `1`–`5` | Switch to the corresponding visible view in `views` order |
| `/` | Focus the search input; `Enter` selects the first matching node, centers and focuses it |
| `↑` / `↓` | Move DOM focus to the previous/next rendered node card |
| `←` / `→` | Collapse an expanded subtree / expand a collapsed subtree, or jump to the parent / first visible child |
| `Enter` / `Space` | On a focused node card (outside evolution), select the node and open details |
| `F` | Toggle path focus from the root to the selected node; unrelated nodes dim |
| `P` | Pause or resume live follow; paused events accumulate and "回到当前" resumes |
| `T` | Toggle dark/light theme |
| `Esc` | Close help/filter popovers, the mobile drawer, or clear selection |
| `?` | Open the help dialog |
| `Space` / `R` in evolution | Play or pause the replay / restart from the first frame and reset the evolution layout |

## ARIA and semantics

- View tabs use `role="tablist"` and buttons with `aria-selected`; the toolbar uses `role="toolbar"`.
- Node cards use `role="treeitem"`, `aria-selected`, `aria-expanded` (when they have children) and `aria-level`; nested collapse buttons carry `aria-expanded` and stop event propagation. Node cards receive `tabIndex` and visible focus rings.
- The inspector is an `<aside>` with `aria-label`; the filter popover and help dialog use `role="dialog"` and the help modal sets `aria-modal="true"`. The mobile scrim is an accessible close button.
- Connection status, banners, toasts, skeleton loading and the status bar use `role="status"` / `aria-live="polite"`; errors use `role="alert"`.
- Icon buttons have `aria-label`; toggle buttons expose `aria-pressed`.
- The prototype key badge/eyebrow conventions are preserved; auto-generated node copy controls are `.ltg-sr-only` and omitted in readonly mode.

## Motion

`prefers-reduced-motion: reduce` collapses transition and animation durations to near zero, stopping node pulse, shimmer, drawer slide and replay transitions. Replay still advances frames and supports manual stepping. The default motion uses a 1.6 s teal arrival pulse on newly added nodes and 0.15 s border transitions.

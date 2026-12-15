// The right-click menu on an agent row: a colour tag, its role badge,
// whether it is parked, and how long an idle agent waits before it parks itself.
// Opens from the row with { roles: true, pane, address, name, rest, parked,
// pinned, active }, so it can act on the row it was opened from.

import { div, svg } from "gpui-kit";
import { h_flex, v_flex } from "gpui-base";
import { closeOverlay, hc, openOverlay, props, run, setShared } from "herdr";
import { AGENT_COLORS, agentColor, toggleAgentColor } from "./agent-colors.js";
import { setLinkedParent } from "./links.js";
import { roleChip } from "./agents.js";
import { PARK_TIMEOUTS, park, parkTimeout, unpark } from "./park.js";
import { ROLES, roleOf } from "./roles-model.js";

const NONE = { word: "", label: "No role", letter: "–", color: "dim" };
const icon = name => svg(`mods/workspace-chrome/${name}.svg`).size(14).flex_none();

export class RowMenu {
  constructor(options, cx) {
    this.options = options;
    // The row knows the role it settled on (pane name, terminal name, or being a
    // descendant), so the menu highlights that one.
    const current = options.roleLabel ? { label: options.roleLabel } : roleOf(options.name);
    // Helpers can change their role badge and colour, but cannot rename tabs,
    // reparent/detach from their parent, or park.
    this.helper = Boolean(options.helper);
    // Built per render, so the auto-park row shows the value it just set.
    this.items = () => [
      ...[...ROLES.map(role => ({ word: role.word, role })), { word: "", role: NONE }]
        .map(item => ({ ...item, kind: "role" })),
      ...(this.helper ? [] : [
        { kind: "separator" },
        ...this.renameTabItem(),
        this.nestItem(),
        ...this.independentItem(),
        { kind: "separator" },
        this.parkItem(),
        this.autoParkItem(),
      ]),
    ];
    this.at = Math.max(0, this.items().findIndex(item => item.kind === "role" && item.role.label === current?.label));
    this.focus = cx.focus_handle();
    this.focus.focus();
  }

  renameTabItem() {
    const { tab } = this.options;
    if (!tab) return [];
    return [{ kind: "rename-tab", id: "row-rename-tab", icon: "square-pen", label: "Rename tab…", action: () => {
      closeOverlay(props().overlay);
      run("tab.rename", { id: tab });
    } }];
  }

  // The core links a terminal to whoever ran `hc run`; the app's own tabs have no
  // parent, so nesting those is a choice the person makes here.
  nestItem() {
    const { address, candidates = [] } = this.options;
    return { kind: "nest", id: "row-nest", icon: "branch", label: "Nest under…", action: () => {
      openOverlay({ mod: "sheet-side-roles", kind: "popup", width: 260,
        height: Math.min(320, candidates.length * 31 + 16) || 60,
        props: { nest: true, address, candidates, parent: this.options.parent ?? null } });
    } };
  }

  independentItem() {
    const { parent, address } = this.options;
    if (!parent) return [];
    return [{ kind: "independent", id: "row-independent", icon: "minus", label: "Make independent", action: () => {
      setLinkedParent(address, "");
      closeOverlay(props().overlay);
    } }];
  }

  parkItem() {
    const { parked, active, pinned, address } = this.options;
    if (parked) return { kind: "park", id: "row-unpark", icon: "clock", label: "Move back to Idle", action: () => {
      unpark(address);
      closeOverlay(props().overlay);
    } };
    if (active) return { kind: "park", id: "row-park-disabled", icon: "archive", label: "Can't park while active", disabled: true };
    return { kind: "park", id: "row-park", icon: "archive", label: "Move to Parked", action: () => {
      if (pinned) run("terminal.pin", { terminal: address, pinned: false });
      park(address);
      closeOverlay(props().overlay);
    } };
  }

  // One row that cycles the timeout, so the menu stays short and applies at once.
  autoParkItem() {
    const timeout = parkTimeout();
    const next = PARK_TIMEOUTS[(PARK_TIMEOUTS.findIndex(option => option.min === timeout) + 1) % PARK_TIMEOUTS.length];
    const label = PARK_TIMEOUTS.find(option => option.min === timeout)?.label ?? "30 minutes";
    return { kind: "auto", icon: "archive", label: `Auto-park idle: ${label}`, action: () => setShared("agents.parkTimeoutMin", next.min) };
  }

  // Update the torcho.role label so both regular rows and pane-less helpers reflect
  // the new badge; regular rows also keep the pane title prefix in sync.
  rename(word) {
    if (this.options.address) {
      Promise.resolve(hc(["label", this.options.address, `torcho.role=${word}`])).catch(() => {});
    }
    if (!this.helper && this.options.pane) {
      const rest = this.options.rest ?? "";
      run("pane.rename", { pane: this.options.pane, name: word ? `${word}${rest ? `: ${rest}` : ""}` : rest });
    }
    closeOverlay(props().overlay);
  }

  choose(index) {
    const item = this.items()[index];
    if (!item || item.kind === "separator" || item.disabled) return;
    if (item.kind === "role") this.rename(item.word);
    else item.action?.();
  }

  step(from, delta) {
    const items = this.items();
    for (let i = 1; i <= items.length; i++) {
      const at = (from + delta * i + items.length) % items.length;
      const item = items[at];
      if (item.kind !== "separator" && !item.disabled) return at;
    }
    return from;
  }

  // The tag colours on one line above the roles; the swatch an agent already
  // wears is checked, and clicking it again clears the tag.
  swatches(t) {
    const on = agentColor(this.options.address);
    return h_flex().id("agent-colors").h(31).px(4).gap(3).flex_none().items_center()
      .children(AGENT_COLORS.map(([token, label]) => h_flex().id(`agent-color-${token}`).size(22)
        .items_center().justify_center().rounded(4).tooltip(label).cursor_pointer()
        .hover(s => s.bg(t.hover))
        .on_click((_e, cx) => {
          cx.stop_propagation();
          toggleAgentColor(this.options.address, token);
          closeOverlay(props().overlay);
        })
        .child(h_flex().size(16).items_center().justify_center().rounded(3).bg(t[token] ?? t.accent)
          .when(on === token, el => el.child(icon("check").size(10).text_color(t.chrome))))));
  }

  // One row per item, or two role cells side by side: eight roles in one column
  // would make this menu taller than the list it acts on.
  entry(t, item, index, width) {
    const id = item.id ?? (item.role ? `agent-role-${item.role.letter}` : `agent-row-${item.kind}`);
    return h_flex().id(id).h(31).px(8).gap(7).rounded(7).flex_none().items_center()
      .when(width !== undefined, el => el.w(width))
      .text_color(item.disabled ? t.dim : t.foreground)
      .when(!item.disabled, el => el.cursor_pointer().hover(s => s.bg(t.hover)))
      .when(index === this.at, el => el.bg(t.selected))
      .on_click((_e, cx) => {
        if (item.disabled) return;
        this.at = index;
        this.choose(index);
        cx.notify();
      })
      .when(item.role, el => el.child(roleChip(t, item.role, null)))
      .when(!item.role, el => el.child(icon(item.icon).text_color(t.muted)))
      .child(div().flex_1().truncate().child(item.role?.label ?? item.label));
  }

  roleGrid(t, roles, items) {
    const rows = [];
    for (let i = 0; i < roles.length; i += 2) rows.push(roles.slice(i, i + 2));
    return v_flex().flex_none().gap(2).mt(1).children(rows.map(row => h_flex().gap(3)
      .children(row.map(item => this.entry(t, item, items.indexOf(item), 126)))));
  }

  render(t) {
    const items = this.items();
    const roles = items.filter(item => item.kind === "role");
    const rest = items.filter(item => item.kind !== "role");
    return v_flex().id("agent-row-menu").track_focus(this.focus).w_full().min_h(0).p(5).bg(t.popover).text_size(12.8)
      .on_key_down((e, cx) => {
        if (e.key === "escape") closeOverlay(props().overlay);
        else if (e.key === "up") this.at = this.step(this.at, -1);
        else if (e.key === "down") this.at = this.step(this.at, 1);
        else if (e.key === "enter") this.choose(this.at);
        else return;
        cx.stop_propagation();
        cx.notify();
      })
      .child(this.swatches(t))
      .when(roles.length > 0, el => el.child(div().mx(7).my(3).h(1).bg(t.border)))
      .when(roles.length > 0, el => el.child(this.roleGrid(t, roles, items)))
      .children(rest.flatMap(item => item.kind === "separator"
        ? [div().mx(7).my(4).h(1).bg(t.border)]
        : [this.entry(t, item, items.indexOf(item))]));
  }
}

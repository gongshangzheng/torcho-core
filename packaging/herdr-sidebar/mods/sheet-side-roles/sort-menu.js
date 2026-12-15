// The agents list's sort menu: priority, by space, or by colour tag.
// Replaces the shipped `agents` sort menu so the colour mode can exist there.
// It writes the same shared key (`agents.sort`) the other modes already use.

import { div, svg } from "gpui-kit";
import { h_flex, v_flex } from "gpui-base";
import { closeOverlay, props, setShared, shared } from "herdr";

const MODES = [
  { id: "priority", label: "Priority", icon: "clock" },
  { id: "grouped", label: "Grouped by space", icon: "layers" },
  { id: "color", label: "Grouped by colour", icon: "circle-check" },
];

const current = () => shared("agents.sort") ?? "priority";

export class SortMenu {
  constructor(_options, cx) {
    this.at = Math.max(0, MODES.findIndex(mode => mode.id === current()));
    this.focus = cx.focus_handle();
    this.focus.focus();
  }

  pick(mode) {
    setShared("agents.sort", mode.id);
    closeOverlay(props().overlay);
  }

  render(t) {
    const on = current();
    return v_flex().id("agent-sort-menu").track_focus(this.focus).w_full().min_h(0).p(5).bg(t.popover).text_size(12.8)
      .on_key_down((e, cx) => {
        if (e.key === "escape") closeOverlay(props().overlay);
        else if (e.key === "up" || e.key === "down") this.at = (this.at + (e.key === "down" ? 1 : MODES.length - 1)) % MODES.length;
        else if (e.key === "enter") this.pick(MODES[this.at]);
        else return;
        cx.stop_propagation();
        cx.notify();
      })
      .children(MODES.map((mode, i) => h_flex().id(`agent-sort-${mode.id}`).h(31).px(8).gap(9).rounded(7).flex_none()
        .items_center().text_color(t.foreground).cursor_pointer()
        .when(i === this.at, el => el.bg(t.selected)).hover(s => s.bg(t.hover))
        .on_click(() => this.pick(mode))
        .child(svg(`mods/workspace-chrome/${mode.icon}.svg`).size(14).flex_none().text_color(t.muted))
        .child(div().flex_1().truncate().child(mode.label))
        .when(mode.id === on, el => el.child(svg("mods/workspace-chrome/check.svg").size(14).flex_none().text_color(t.foreground)))));
  }
}

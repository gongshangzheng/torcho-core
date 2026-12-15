// "Nest under …": pick the agent this one belongs under in the sidebar.
// The candidates are the agents the row could move under (never itself or one
// of its own descendants), passed in by the list that opened this menu.

import { div } from "gpui-kit";
import { h_flex, v_flex, ScrollHandle } from "gpui-base";
import { closeOverlay, props } from "herdr";
import { setLinkedParent } from "./links.js";
import { roleChip } from "./agents.js";

export class NestMenu {
  constructor(_options, cx) {
    this.at = 0;
    this.scroll = ScrollHandle.new();
    this.focus = cx.focus_handle();
    this.focus.focus();
  }

  pick(candidate) {
    setLinkedParent(props().address, candidate.address);
    closeOverlay(props().overlay);
  }

  render(t) {
    const { candidates = [], parent } = props();
    return v_flex().id("agent-nest-menu").track_focus(this.focus).w_full().min_h(0).p(5).bg(t.popover).text_size(12.8)
      .when(candidates.length > 8, el => el.h(320).overflow_y_scrollbar().mode("hover").track_scroll(this.scroll))
      .on_key_down((e, cx) => {
        if (e.key === "escape") closeOverlay(props().overlay);
        else if (!candidates.length) return;
        else if (e.key === "up" || e.key === "down") {
          this.at = (this.at + (e.key === "down" ? 1 : candidates.length - 1)) % candidates.length;
          this.scroll.scroll_to_item(this.at);
        } else if (e.key === "enter") this.pick(candidates[this.at]);
        else return;
        cx.stop_propagation();
        cx.notify();
      })
      .children(candidates.map((candidate, i) => h_flex().id(`agent-nest-${candidate.address}`).h(31).px(8).gap(9)
        .rounded(7).flex_none().items_center().text_color(t.foreground).cursor_pointer()
        .when(i === this.at, el => el.bg(t.selected)).hover(s => s.bg(t.hover))
        .on_click(() => this.pick(candidate))
        .when(Boolean(candidate.role), el => el.child(roleChip(t, candidate.role, null)))
        .child(div().flex_1().min_w(0).truncate()
          .text_color(candidate.color ? t[candidate.color] ?? t.foreground : t.foreground)
          .child(candidate.label))
        .when(candidate.address === parent, el => el.child(div().text_size(11).text_color(t.dim).child("now")))));
  }
}

import { div, image, svg } from "gpui-kit";
import { h_flex } from "gpui-base";
import { agents, terminals, panes, focused, spaces, hc, notify, openOverlay, run, setAgentOrder, shared, window, layoutOptions } from "herdr";
import { resolveRole, roleOf } from "./roles-model.js";
import { reconcileParked } from "./park.js";
import { AGENT_COLORS, agentColor, colorLabel, pruneAgentColors } from "./agent-colors.js";
import { pruneLinks, readLinks, setLinkedParent } from "./links.js";

// "background" is not a Herdr status: it is a label the program sets
// (`hc label <t> herdr.bg=1`) while it runs a long job, and the list gives it
// its own section between Working and Idle.
const rank = { blocked: 4, done: 3, working: 2, background: 1.5, idle: 1 };
const urgency = status => rank[status] ?? 0;
const sections = { blocked: "Needs you", done: "Done", working: "Working", background: "Background", idle: "Idle" };
export const groupedBySpace = () => shared("agents.sort") === "grouped";

// A role's letter in its colour, beside the row's title.
export function roleChip(t, role, tip = `${role.label} (from the pane name)`) {
  const color = t[role.color] ?? t.accent;
  return h_flex().h(15).px(4).flex_none().rounded(4).items_center().justify_center()
    .bg(`${color}26`).text_color(color).text_size(10).font_semibold()
    .when(Boolean(tip), el => el.tooltip(tip)).child(role.letter);
}

// Keep the same title rules as the shipped Agents list.
const clean = s => (s ?? "").replace(/^(?:\[ [!.] \] |[✋⏳]\uFE0F?(?=\s)|(?!(?:\p{Emoji}\uFE0F|[#*]\u20E3))[^\p{L}\p{N}\p{Ps}\p{Pi}\p{Emoji_Presentation}])+/u, "").trim();

function labelsFor(list, counted = list) {
  const leads = new Map();
  for (const pane of panes()) {
    if (!pane.terminal) continue;
    const lead = leads.get(pane.tab);
    if (!lead || (!lead.program?.agent && (pane.program?.agent || (!lead.focused && pane.focused)))) leads.set(pane.tab, pane);
  }
  const tabs = new Map(spaces().flatMap(s => s.tabs).map(tab => [tab.id, tab]));
  const counts = new Map();
  // Tab counts follow `counted` (the `ordered` rows) as given: a row listed twice there
  // counts twice, exactly as before. The duplicate-detail promotion is keyed by address
  // membership, so one ordered address counts once however often it is listed. Widening
  // `list` to a pinned item's subtree adds titles; it enters neither of these counts.
  for (const a of counted) counts.set(a.tab, (counts.get(a.tab) ?? 0) + 1);
  // Addresses, not object identity: `rows()` may pass rebuilt rows (a pending pin makes
  // a copy), and the counts must still apply to those rows.
  const basis = new Set(counted.map(a => a.address));
  const labels = new Map();
  const seen = new Map();
  for (const a of list) {
    const tab = tabs.get(a.tab);
    const many = counts.get(a.tab) > 1;
    const lead = many ? a : leads.get(a.tab);
    const program = lead?.program?.name;
    const live = clean(lead?.title);
    const path = /^[~/]|^[A-Za-z]:\\/.test((lead?.title ?? "").replace(/^[^\p{L}\p{N}~/]+/u, ""));
    const telling = live && live !== (lead?.terminal ?? lead?.address) && live !== program && !path && !live.includes("@") && live.toLowerCase() !== lead?.program?.key;
    const label = tab ? ((tab.name === program || !tab.named || many) && telling ? live : tab.name) : a.title || a.program?.name || "";
    const detail = /^\d+$/.test(label) ? null : label;
    const key = JSON.stringify([a.space_name, detail]);
    // Only an ordered address adds to the duplicate counts; an added child is titled
    // from the same rule but does not contribute.
    if (basis.has(a.address)) seen.set(key, (seen.get(key) ?? 0) + 1);
    labels.set(a.address, { label, detail, key });
  }
  for (const entry of labels.values()) {
    if (entry.detail === null && seen.get(entry.key) > 1) entry.detail = entry.label;
  }
  return labels;
}

// A title that is not in the table is a data gap, not a reason to fail the whole
// sheet: note it once per address, keep rendering, and let a test assert the count.
const missingTitles = new Set();
const titleGaps = new Set();

export const missingTitleCount = () => missingTitles.size;
export const missingTitleAddresses = () => [...missingTitles];

// True when this address was noted for the first time; the console stays quiet for
// a gap the sheet has already reported.
export function noteMissingTitle(address) {
  const key = String(address ?? "");
  if (!key || missingTitles.has(key)) return false;
  missingTitles.add(key);
  try { console.warn(`[sheet-side-roles] no title for ${key}`); } catch {}
  return true;
}

// The visible stand-in: short, obviously not a name, and traceable to the address.
export const placeholderTitle = address => `?${String(address ?? "").slice(-4)}`;

// Development seam: a test drops a title key to prove the placeholder path without
// touching the label rules.
export function dropTitleForTest(address) { titleGaps.add(String(address)); }
export function restoreTitlesForTest() { titleGaps.clear(); }
export function forgetMissingTitlesForTest() { missingTitles.clear(); }
// The keys `rows()` removes from the title table. A test needs these to compare the
// rendered addresses against the set the sheet actually had, not a pristine `titleSet`.
export const titleGapAddresses = () => [...titleGaps];

// Development-time check at the render boundary: assertable, never throwing. A miss
// is recorded so a test sees the gap; row() still draws the placeholder.
function requireTitle(titles, address) {
  if (titles.has(address)) return true;
  noteMissingTitle(address);
  return false;
}

// Every node the sheet can draw, from the three entry points down the same nested
// agents `memberRows` recurses through, whatever the fold state is. `ordered` cannot
// serve this: it keeps a pinned item to one row by leaving its subtree out, while
// memberRows still draws that subtree under it.
export function collectRenderable(pinned = [], rest = [], setAside = [], childOf, pinnedSet = new Set()) {
  const nodes = [];
  const seen = new Set();
  const walk = item => {
    const address = item?.agent?.address;
    if (!address || seen.has(address)) return;
    seen.add(address);
    nodes.push(item);
    for (const child of childOf?.get?.(address) ?? []) {
      // A pinned child draws at its own place in the list, not under this row.
      if (pinnedSet.has(child.address)) continue;
      // `state` is only meaningful for the three entries; the title set needs the agent.
      walk({ agent: child, state: null });
    }
  };
  for (const item of [...pinned, ...rest, ...setAside]) walk(item);
  return nodes;
}

// The title table the sheet draws from: one map over everything reachable, so a
// missing key means a real data gap and not a subtree that `ordered` left out.
// `counted` defaults to the same list (the old behaviour); `rows()` passes `ordered`, so
// the added children get titles while the tab/space counts stay on the ordered rows.
export function titleSet(pinned, rest, setAside, childOf, pinnedSet, counted) {
  const reachable = collectRenderable(pinned, rest, setAside, childOf, pinnedSet).map(({ agent }) => agent);
  return labelsFor(reachable, counted ?? reachable);
}

function age(ms) {
  const minutes = Math.floor(ms / 60000);
  if (minutes < 1) return "<1m";
  if (minutes < 60) return `${minutes}m`;
  const hours = Math.floor(minutes / 60);
  return hours < 24 ? `${hours}h` : `${Math.floor(hours / 24)}d`;
}

function appIcon(program, size, t) {
  if (!program?.icon) return null;
  return program.tint
    ? svg(program.icon).size(size).flex_none().text_color(t.foreground)
    : image(program.icon).size(size).flex_none();
}

function mark(t, status, compact = false) {
  if (status === "blocked") return h_flex().h(18).px(compact ? 4 : 6).flex_none().items_center().justify_center().rounded(5)
    .bg(t.blocked + "26").text_color(t.blocked).text_size(10.5).font_semibold().child(compact ? "!" : "Needs you");
  const slot = h_flex().w(14).flex_none().items_center().justify_center();
  if (status === "working") return slot.child(svg("mods/workspace-chrome/spinner.svg").size(12).text_color(t.working).spin(900));
  const dot = div().size(7).rounded_full();
  if (status === "idle") return slot.child(dot.border(1.5).border_color(t.idle ?? t.dim));
  return status === "done" ? slot.child(dot.bg(t.done)) : slot;
}

// Agent address -> helpers folded (true) or shown (false), as the person last chose. Read fresh
// each time: several copies of this mod share the store, and none may write over another's click.
function helperChoices() {
  try {
    const value = JSON.parse(localStorage.getItem("helpers.folded") ?? "{}");
    return value && typeof value === "object" && !Array.isArray(value) ? value : {};
  } catch { return {}; }
}
const saveHelperChoices = choices => localStorage.setItem("helpers.folded", JSON.stringify(choices));

export class AgentList {
  constructor(cx, persist) {
    this.persist = persist;
    this.idleOpen = localStorage.getItem("idle.open") === "true";
    this.folded = new Set();
    this.pendingPins = new Map();
    this.writingPins = new Set();
    this.restoringPins = new Set();
    this.parkedOpen = localStorage.getItem("parked.open") === "true";
    try { this.idleSince = JSON.parse(localStorage.getItem("idleSince") ?? "{}"); }
    catch { this.idleSince = {}; }
    if (!this.idleSince || typeof this.idleSince !== "object" || Array.isArray(this.idleSince)) this.idleSince = {};
    try { this.changed = JSON.parse(localStorage.getItem("agents.changed") ?? "{}"); }
    catch { this.changed = {}; }
    if (!this.changed || typeof this.changed !== "object" || Array.isArray(this.changed)) this.changed = {};

    if (persist) cx.timer.every(30000, cx => { if (window()?.visible && agents().length) cx.notify(); });
  }

  restorePins(all) {
    const stored = localStorage.getItem("agents.pendingPins");
    if (!stored) return;
    let pins;
    try { pins = JSON.parse(stored); } catch { return; }
    if (!Array.isArray(pins) || !pins.length) return;

    const live = new Map(all.filter(terminal => terminal.state === "live").map(terminal => [terminal.address, terminal]));
    // The core's label is the confirmation, even if the write was sent earlier.
    const pending = pins.filter(address => {
      if (typeof address !== "string" || !address) return false;
      const terminal = live.get(address);
      if (!terminal || terminal.labels?.["herdr.pinned"]) {
        this.restoringPins.delete(address);
        return !terminal;
      }
      if (!this.restoringPins.has(address)) {
        this.restoringPins.add(address);
        run("terminal.pin", { terminal: address, pinned: true });
      }
      return true;
    });
    if (pending.length !== pins.length) localStorage.setItem("agents.pendingPins", JSON.stringify(pending));
  }

  togglePin(agent, cx) {
    const request = this.pendingPins.get(agent.address);
    this.writePin(agent.address, !(request?.visible ? request.pinned : agent.pinned), cx);
  }

  writePin(address, pinned, cx) {
    const request = { pinned, accepted: false, visible: true };
    this.pendingPins.set(address, request);
    this.hovered = null;
    cx.notify();
    // The feedback can expire while an older request still holds up this one.
    cx.timer.after(4000, cx => {
      if (this.pendingPins.get(address) !== request) return;
      request.visible = false;
      if (request.accepted) this.pendingPins.delete(address);
      cx.notify();
    });

    // Use the same core label as terminal.pin, with a result we can check.
    // Serialize clicks on one row so a slow pin cannot overwrite a newer unpin.
    if (this.writingPins.has(address)) return;
    this.writingPins.add(address);
    cx.spawn(async cx => {
      try {
        for (let next = this.pendingPins.get(address); next; next = this.pendingPins.get(address)) {
          let accepted = false;
          try {
            const result = await hc(["label", address, `herdr.pinned=${next.pinned ? "1" : ""}`]);
            accepted = result.code === 0;
          } catch {}
          if (this.pendingPins.get(address) !== next) continue;
          if (accepted && next.visible) next.accepted = true;
          else this.pendingPins.delete(address);
          cx.notify();
          break;
        }
      } finally {
        this.writingPins.delete(address);
      }
    });
  }

  track(list, now) {
    let dirty = false;
    for (const a of list) {
      const status = a.status === "done" ? "idle" : a.status;
      const previous = this.changed[a.address];
      if ((previous?.s ?? previous?.status) === status) continue;
      this.changed[a.address] = { s: status, at: now };
      dirty = true;
    }
    if (!dirty) return;
    const addresses = new Set(list.map(a => a.address));
    for (const [address, entry] of Object.entries(this.changed)) {
      if (!addresses.has(address) && now - entry.at > 30 * 86400000) {
        delete this.changed[address];
      }
    }
    // A fold outlives its agent only as long as the agent's age record does.
    if (this.persist) {
      const choices = helperChoices();
      const stale = Object.keys(choices).filter(a => !addresses.has(a) && !(a in this.changed));
      if (stale.length) { for (const a of stale) delete choices[a]; saveHelperChoices(choices); }
    }
    if (this.persist) localStorage.setItem("agents.changed", JSON.stringify(this.changed));
  }

  // Continuous unfocused idle time, apart from done, working or blocked, so an agent
  // that keeps reporting work is never parked by the clock.
  trackIdle(list, active, now) {
    let dirty = false;
    for (const a of list) {
      if (a.status === "idle" && !active(a)) {
        // The clock restarts when the person looks at it.
        if (a.focused || !(a.address in this.idleSince)) {
          if (this.idleSince[a.address] !== now) {
            this.idleSince[a.address] = now;
            dirty = true;
          }
        }
      } else if (a.address in this.idleSince) {
        delete this.idleSince[a.address];
        dirty = true;
      }
    }
    if (list.length) {
      const listed = new Set(list.map(a => a.address));
      for (const [address, at] of Object.entries(this.idleSince)) {
        if (!listed.has(address) && now - at > 30 * 86400000) {
          delete this.idleSince[address];
          dirty = true;
        }
      }
    }
    if (dirty && this.persist) localStorage.setItem("idleSince", JSON.stringify(this.idleSince));
  }

  row(t, a, entry, below, now, byPriority, folded, forced, setAside, depth = 0) {
    // A title missing from the table still renders: a visible placeholder, never a
    // role or host name standing in for it, warned once per address.
    const missing = !entry || entry.label === undefined || entry.label === null;
    if (missing) noteMissingTitle(a.address);
    const { label, detail } = missing ? { label: placeholderTitle(a.address), detail: null } : entry;
    const toggle = (_e, cx) => {
      cx.stop_propagation();
      saveHelperChoices({ ...helperChoices(), [a.address]: !folded });
      cx.notify();
    };
    const duration = age(now - this.changed[a.address].at);
    const machine = a.address.includes("/") ? a.address.split("/")[0] : null;
    const pic = appIcon(a.program, 15, t);
    const full = byPriority || a.pinned;
    const paneRole = roleOf(a.pane_name);
    const role = this.roleForAgent(a);
    const color = this.colorOf(a.address);
    const parent = this.parentOfAgent.get(a.address) ?? null;
    // Only a pane name carries a title with it; a role from torcho.role or the
    // terminal name leaves the row's title alone. A torcho.title label, when
    // present, wins over every derived title.
    const labelTitle = clean((a.labels ?? this.labelsOf?.(a.address))?.["torcho.title"]);
    const title = missing ? label
      : labelTitle || paneRole?.rest || (full ? a.space_name || label : detail ?? (/^\d+$/.test(label) ? a.program?.name || label : label));
    // Everything under this row: pane-less helpers and nested agents, at any depth.
    const under = below ?? { count: 0, worst: null };
    const state = this.statusOf ? this.statusOf(a) : a.status;
    return h_flex().id(`agent-${a.address}`).h(30).pl(8 + depth * 14).pr(8).gap(7).rounded(7).flex_none().items_center()
      .when(a.focused, el => el.bg(t.selected))
      .when(this.dragSource && this.dragSource !== a.address && this.hovered === a.address, el => el.border(1).border_color(t.accent))
      .hover(s => s.bg(t.hover)).cursor_pointer()
      .tooltip([role?.label, color && colorLabel(color), a.space_name, detail, machine].filter(Boolean).join(" · "))
      .on_hover((over, cx) => {
        if (over) this.hovered = a.address;
        else if (this.hovered === a.address) this.hovered = null;
        cx.notify();
      })
      .on_mouse_down("left", () => {
        this.dragSource = a.address;
      })
      .on_mouse_up("left", (_e, cx) => {
        const source = this.dragSource;
        const target = this.hovered;
        this.dragSource = null;
        if (source && target && source !== target && this.nestCandidates(source).some(c => c.address === target)) {
          setLinkedParent(source, target);
        }
        cx.notify();
      })
      .on_click(() => run("pane.focus", { pane: a.pane }))
      .on_mouse_down("right", (_e, cx) => {
        cx.stop_propagation();
        this.openMenu({ kind: "popup", width: 268, height: parent ? 389 : 358,
          props: { roles: true, pane: a.pane, tab: a.tab, address: a.address, name: a.pane_name ?? "", rest: paneRole?.rest ?? "",
            parked: Boolean(setAside), pinned: a.pinned, parent, roleLabel: role.label,
            candidates: this.nestCandidates(a.address),
            active: a.status === "working" || a.status === "blocked" } });
      })
      .when(Boolean(pic), el => el.child(div().id(`agent-icon-${a.address}`).flex_none().child(pic)
        .when(under.count > 0 && !forced, icon => icon.on_click(toggle))))
      .child(h_flex().flex_1().min_w(0).items_center().gap(5)
        .when(Boolean(role), el => el.child(roleChip(t, role)))
        .child(div().min_w(0).max_w(full && detail ? 112 : 200).truncate()
          .text_color(color ? t[color] ?? t.foreground : state === "idle" && !a.focused ? t.muted : t.foreground).child(title))
        .when(full && Boolean(detail), el => el.child(div().flex_1().min_w(0).truncate().text_color(t.dim).child(`· ${detail}`))))
      .when(Boolean(machine), el => el.child(div().text_size(10).text_color(t.dim).child(machine)))
      .when(under.count > 0, el => el.child(h_flex().id(`helper-fold-${a.address}`).gap(2).flex_none().items_center()
        .text_size(11.5).text_color(folded ? t[under.worst] ?? t.dim : t.dim)
        .when(!forced, btn => btn.h(18).px(3).rounded(4).cursor_pointer()
          .hover(s => s.bg(t.hover).text_color(t.foreground))
          .on_click(toggle).tooltip(folded ? "Show what's under this" : "Hide what's under this"))
        .child(svg(`mods/workspace-chrome/chevron-${folded ? "right" : "down"}.svg`).size(11))
        .when(folded, btn => btn.child(String(under.count)))))
      .when(this.hovered === a.address, el => el.child(
        div().id(`pin-${a.address}`).p(2).rounded(4).flex_none().text_color(t.dim).cursor_pointer()
          .hover(s => s.bg(t.hover).text_color(t.foreground))
          .tooltip(a.pinned ? "Unpin" : "Pin to the top")
          .on_click((_e, cx) => {
            cx.stop_propagation();
            this.togglePin(a, cx);
          })
          .child(svg(`mods/workspace-chrome/${a.pinned ? "pin-off" : "pin"}.svg`).size(13))))
      .when(this.hovered !== a.address, el => el.child(div().flex_none().text_size(11.5).text_color(t.dim).child(duration)))
      // The mark is this agent's own report: a parent whose child works sits in
      // Working without spinning, and the child below it spins.
      .child(mark(t, a.status, byPriority && !a.pinned));
  }

  // An exception inside a click handler leaves no trace; a toast at least says the
  // menu did not open, and with what.
  openMenu(spec) {
    try {
      openOverlay({ mod: "sheet-side-roles", ...spec });
    } catch (error) {
      notify({ title: "Agents menu did not open", body: String(error?.message ?? error), level: "error", timeout: 8000 });
    }
  }

  roleForAgent(a) {
    return resolveRole({
      labels: a.labels ?? this.labelsOf?.(a.address),
      paneName: a.pane_name,
      terminalName: this.terminalNameOf?.(a.address),
    });
  }

  subRow(t, parent, { terminal: k, status, lines }, shown, listed, byPriority, depth = 0) {
    const pic = appIcon(k.program, 14, t);
    // Precedence: labels["torcho.role"] -> terminal name prefix -> Executor.
    const role = resolveRole({
      labels: k.labels ?? this.labelsOf?.(k.address),
      terminalName: k.name,
    });
    const color = this.colorOf(k.address);
    return h_flex().id(`helper-${parent}-${k.address}`).h(26).pl(28 + depth * 14).pr(8).rounded(7).flex_none().items_center()
      .when(k.address === shown, el => el.bg(t.selected)).hover(s => s.bg(t.hover)).cursor_pointer()
      .on_click(() => run(listed.has(k.address) ? "pane.focus" : "terminal.peek", { terminal: k.address }))
      .on_mouse_down("right", (_e, cx) => {
        cx.stop_propagation();
        this.openMenu({ kind: "popup", width: 268, height: 224,
          props: { roles: true, helper: true, address: k.address, name: k.name ?? "", roleLabel: role.label } });
      })
      .children(lines.map(line => div().self_start().mt(-4).w(9).h(17).mr(4).flex_none()
        .when(Boolean(line), el => el.border_l(1.5).border_color(t.input))
        .when(line === "└" || line === "├", el => el.border_b(1.5).rounded_bl(6))))
      .when(Boolean(pic), el => el.child(div().mr(8).child(pic)))
      .child(roleChip(t, role, `${role.label} (a helper)`))
      .child(div().flex_1().min_w(0).truncate()
        .text_color(color ? t[color] ?? t.foreground : k.address === shown ? t.foreground : t.muted)
        .child((k.labels ?? this.labelsOf?.(k.address))?.["torcho.title"] || k.name || k.template || k.program?.name || k.address))
      .child(mark(t, status, byPriority));
  }

  rows(t, rail) {
    const all = terminals();
    if (this.persist) this.restorePins(all);
    const list = agents().map(agent => {
      const request = this.pendingPins.get(agent.address);
      if (!request?.visible) return agent;
      if (request.accepted && agent.pinned === request.pinned) {
        this.pendingPins.delete(agent.address);
        return agent;
      }
      return { ...agent, pinned: request.pinned };
    });
    // A helper wears its parent's colour tag unless it has one of its own, so a
    // session that spawns workers keeps one colour down the tree.
    // Our links win over the core's parent: they can nest an agent the app made
    // independent, or detach one the core nested.
    const links = readLinks();
    const parentOf = new Map(all.map(t => [t.address,
      t.address in links ? (links[t.address]?.parent || null) : (t.parent ?? null)]));
    pruneLinks(new Set(all.map(t => t.address)));
    this.colorOf = address => {
      const seen = new Set();
      for (let at = address; at && !seen.has(at); at = parentOf.get(at)) {
        seen.add(at);
        const token = agentColor(at);
        if (token) return token;
      }
      return null;
    };
    const listed = new Map(list.map(a => [a.address, a.status]));
    // `hc run --name executor-…` is a name too: it carries a role word even when
    // the pane has no name of its own. `labels["torcho.role"]` still wins over both.
    const terminalName = new Map(all.map(t => [t.address, typeof t.name === "string" ? t.name : null]));
    this.terminalNameOf = address => terminalName.get(address) ?? null;
    const terminalLabels = new Map(all.map(t => [t.address, t.labels ?? null]));
    this.labelsOf = address => terminalLabels.get(address) ?? null;
    const agentSet = new Set(list.map(a => a.address));
    const families = new Map();
    for (const k of all) {
      const parent = parentOf.get(k.address);
      if (!parent || k.state !== "live" || agentSet.has(k.address)) continue;
      if (!families.has(parent)) families.set(parent, []);
      families.get(parent).push(k);
    }
    const tree = (parent, lead = [], seen = new Set()) => {
      const members = (families.get(parent) ?? []).filter(k => !seen.has(k.address));
      return members.flatMap((k, i) => {
        const last = i === members.length - 1;
        const status = listed.get(k.address) ?? (k.status === "error" ? "blocked" : k.status === "done" ? "idle" : k.status);
        const next = new Set(seen).add(k.address);
        return [{ terminal: k, status, lines: [...lead, last ? "└" : "├"] }, ...tree(k.address, [...lead, last ? "" : "│"], next)];
      });
    };
    this.parentOfAgent = parentOf;
    const helpers = new Map(list.map(a => [a.address, tree(a.address)]));
    // Agents nested under another agent: kept apart from helpers, because they
    // own a pane, a status and their own menu.
    const childOf = new Map();
    for (const a of list) {
      const parent = parentOf.get(a.address);
      if (!parent || parent === a.address || !agentSet.has(parent)) continue;
      if (!childOf.has(parent)) childOf.set(parent, []);
      childOf.get(parent).push(a);
    }
    const nestedAgents = new Set([...childOf.values()].flat().map(a => a.address));
    const nested = new Set([...helpers.values()].flatMap(ks => ks.map(k => k.terminal.address)));
    // A branch is as urgent as the most urgent thing in it: a working or blocked
    // agent anywhere below lifts the rows above it into that section. The same
    // walk collects the `herdr.bg` label, so a branch whose worker runs a long
    // job sits in Background.
    // The program says so, on its own terminal: `hc label <t> herdr.bg=1` while
    // a background job runs (the pi extension does this by itself).
    const background = new Set(all.filter(t => {
      const value = t.labels?.["herdr.bg"];
      return typeof value === "string" && !["", "0", "false", "no", "off"].includes(value.toLowerCase());
    }).map(t => t.address));
    const isBackground = address => background.has(address);
    const byAddress = new Map(list.map(a => [a.address, a]));
    const summary = new Map();
    const summarize = (address, seen = new Set()) => {
      const cached = summary.get(address);
      if (cached) return cached;
      const a = byAddress.get(address);
      if (!a || seen.has(address)) {
        return { aggregate: null, background: false, below: { count: 0, statuses: [], worst: null } };
      }
      const next = new Set(seen).add(address);
      const parts = (helpers.get(address) ?? []).map(k => k.status === "done" ? "idle" : k.status);
      let deep = false;
      for (const child of childOf.get(address) ?? []) {
        const sub = summarize(child.address, next);
        parts.push(sub.aggregate ?? child.status, ...sub.below.statuses);
        deep = deep || sub.background;
      }
      const inBackground = isBackground(address) || deep;
      const below = { count: parts.length, statuses: parts, background: inBackground,
        worst: parts.reduce((top, n) => urgency(n) > urgency(top) ? n : top, null) };
      const result = {
        aggregate: [a.status, ...parts].reduce((top, n) => urgency(n) > urgency(top) ? n : top, null),
        background: inBackground,
        below,
      };
      summary.set(address, result);
      return result;
    };
    const status = a => summarize(a.address).aggregate;
    const belowOf = a => summarize(a.address).below;
    // Which section a row belongs to: news first, then an idle branch that is
    // still running something in the background. A branch that reports working
    // stays in Working — Background is only for what has nothing in front.
    const sectionOf = a => {
      const state = status(a) ?? "idle";
      return state === "idle" && summarize(a.address).background ? "background" : state;
    };
    // A background job keeps an agent out of the parked pile while it runs.
    const parkState = a => summarize(a.address).background ? "working" : status(a);
    this.statusOf = status;
    this.nestCandidates = address => {
      const below = new Set();
      const walk = at => (childOf.get(at) ?? []).forEach(child => {
        if (below.has(child.address)) return;
        below.add(child.address);
        walk(child.address);
      });
      walk(address);
      return list.filter(a => a.address !== address && !below.has(a.address)).map(a => ({
        address: a.address,
        label: [a.space_name, clean(a.title) || a.program?.name || a.address].filter(Boolean).join(" · "),
        role: this.roleForAgent(a),
        color: this.colorOf(a.address),
      }));
    };
    const now = Date.now();
    this.track(list, now);
    const active = a => status(a) === "working" || status(a) === "blocked";
    this.trackIdle(list, active, now);
    const parked = reconcileParked(list, parkState, now, this.idleSince);
    const top = list.filter(a => rail || a.pinned || (!nested.has(a.address) && !nestedAgents.has(a.address)))
      .map(a => ({ agent: a, state: sectionOf(a) }));
    const mode = shared("agents.sort") === "color" ? "color" : groupedBySpace() ? "space" : "priority";
    const byPriority = mode === "priority";
    if (byPriority) top.sort((a, b) => urgency(b.state) - urgency(a.state)
      || this.changed[b.agent.address].at - this.changed[a.agent.address].at
      || b.agent.seq - a.agent.seq);
    const pinned = top.filter(item => item.agent.pinned);
    const rest = top.filter(item => !item.agent.pinned && !parked[item.agent.address]);
    const setAside = top.filter(item => !item.agent.pinned && parked[item.agent.address]);

    const pinnedSet = new Set(pinned.map(item => item.agent.address));
    const withChildren = item => [item, ...(pinnedSet.has(item.agent.address) ? [] : (childOf.get(item.agent.address) ?? []))
      .map(child => ({ agent: child, state: status(child) })).flatMap(withChildren)];
    const ordered = [...pinned, ...rest.flatMap(withChildren), ...setAside.flatMap(withChildren)];
    pruneAgentColors(new Set(list.map(a => a.address)));
    setAgentOrder(ordered.map(({ agent }) => agent.address));
    // A fixed cell centered in the rail: the rail is wider where window buttons sit above it.
    if (rail) return ordered.map(({ agent: a }, i) => h_flex().flex_none().justify_center().child(h_flex().id(`agent-${a.address}`).w(36).h(26).px(1).gap(3)
      .rounded(6).flex_none().items_center().when(a.focused, el => el.bg(t.selected)).hover(s => s.bg(t.hover))
      .tooltip([this.roleForAgent(a).label, a.space_name, a.tab_name].filter(Boolean).join(" · "))
      .on_click(() => run("pane.focus", { pane: a.pane }))
      .child(h_flex().flex_1().min_w(0).justify_end().child(appIcon(a.program, 15, t) ?? div().text_color(a.focused ? t.foreground : t.muted).child(String(i + 1))))
      .child(mark(t, a.status, true))));

    // Titles cover everything that can be drawn, not just `ordered`: a pinned item's
    // subtree is rendered by memberRows even though `ordered` keeps it off the list.
    // The ordered rows stay the counting basis: tab counts are the occurrences there,
    // and the duplicate-detail promotion counts an addressed ordered row once.
    const titles = titleSet(pinned, rest, setAside, childOf, pinnedSet, ordered.map(({ agent }) => agent));
    for (const address of titleGaps) titles.delete(address);
    const shown = focused()?.agent;
    const groups = pinned.length ? [{ id: "pinned", label: "Pinned", members: pinned }] : [];
    if (mode === "color") {
      const byColor = new Map();
      for (const item of rest) {
        const token = agentColor(item.agent.address) ?? "";
        if (!byColor.has(token)) byColor.set(token, []);
        byColor.get(token).push(item);
      }
      // Palette order, untagged last, and no heading for a colour nobody wears.
      for (const token of [...AGENT_COLORS.map(([name]) => name), ""]) {
        const members = byColor.get(token);
        if (!members?.length) continue;
        groups.push({ id: `agent-color-${token || "none"}`, label: token ? colorLabel(token) : "No colour",
          members, state: null, color: token || null });
      }
    } else for (const item of rest) {
      const { agent, state } = item;
      const section = state ?? "idle";
      const id = byPriority ? `status-${section}` : `space-${agent.space}`;
      if (groups.at(-1)?.id === id) groups.at(-1).members.push(item);
      else groups.push({ id, label: byPriority ? sections[section] : agent.space_name, members: [item], state: byPriority ? section : null });
    }
    // Parked last, and out of the way: the list above stays what needs attention.
    if (setAside.length) groups.push({ id: "parked", label: "Parked", members: setAside, state: null, parked: true });
    return groups.flatMap(({ id, label, members, state, parked: setAsideGroup, color }) => {
      const idle = state === "idle";
      const open = setAsideGroup ? this.parkedOpen : idle ? this.idleOpen : !this.folded.has(id);
      const top = members.reduce((top, { agent }) => urgency(agent.status) > urgency(top) ? agent.status : top, null);
      const header = h_flex().id(`agent-section-${id}`).mt(4).h(26).px(8).gap(7).flex_none().items_center().text_size(11.5)
        .text_color(color ? t[color] ?? t.muted : idle || setAsideGroup ? t.muted
          : state === "background" ? t.accent : t[state] ?? t.dim)
        .child(div().font_medium().truncate().child(label))
        .when(byPriority || !open, el => el.child(div().text_color(t.dim).child(String(members.length))))
        .rounded(7).hover(s => s.bg(t.hover)).cursor_pointer()
        .on_click((_e, cx) => {
          if (setAsideGroup) {
            this.parkedOpen = !open;
            if (this.persist) localStorage.setItem("parked.open", String(this.parkedOpen));
          } else if (idle) {
            this.idleOpen = !open;
            if (this.persist) localStorage.setItem("idle.open", String(this.idleOpen));
          } else if (open) this.folded.add(id);
          else this.folded.delete(id);
          cx.notify();
        })
        .child(div().flex_1())
        .when(!open && !byPriority && top && top !== "idle", el => el.child(mark(t, top, true)))
        .when(!open || idle, el => el.child(svg(`mods/workspace-chrome/chevron-${open ? "down" : "right"}.svg`).size(13).text_color(t.dim)));
      const choices = helperChoices();
      const memberRows = (agent, depth) => {
        // Whatever this recursion draws must have a title; a miss is recorded, not thrown.
        requireTitle(titles, agent.address);
        const kids = helpers.get(agent.address) ?? [];
        const under = belowOf(agent);
        const forced = under.worst === "blocked";
        // Until the person chooses, the layout's option decides; anything that needs you always shows.
        const folded = (choices[agent.address] ?? layoutOptions().helpers === "folded") && !forced;
        return [this.row(t, agent, titles.get(agent.address), under, now, byPriority, folded, forced, setAsideGroup, depth),
          ...(folded ? [] : [
            ...kids.map(k => this.subRow(t, agent.address, k, shown, listed, byPriority, depth)),
            ...(childOf.get(agent.address) ?? []).filter(child => !pinnedSet.has(child.address))
              .flatMap(child => memberRows(child, depth + 1)),
          ])];
      };
      return [header, ...(open ? members.flatMap(({ agent }) => memberRows(agent, 0)) : [])];
    });
  }
}

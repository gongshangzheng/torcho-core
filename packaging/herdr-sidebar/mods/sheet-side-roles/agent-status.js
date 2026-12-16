const rank = { blocked: 4, done: 3, working: 2, background: 1.5, idle: 1 };
export const urgency = status => rank[status] ?? 0;
// Helper terminals that report no OSC state word are still live processes; the
// row shows them as running without letting them outrank a reported state.
export const activeStatus = status => status === "working" || status === "running";

export function buildAgentModel(list, all, parentOf) {
  const listed = new Map(list.map(a => [a.address, a.status]));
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
      const status = listed.get(k.address)
        ?? (k.status === "error" ? "blocked" : k.status === "done" ? "done" : k.status || "running");
      const next = new Set(seen).add(k.address);
      return [{ terminal: k, status, lines: [...lead, last ? "└" : "├"] }, ...tree(k.address, [...lead, last ? "" : "│"], next)];
    });
  };
  const helpers = new Map(list.map(a => [a.address, tree(a.address)]));
  const childOf = new Map();
  for (const a of list) {
    const parent = parentOf.get(a.address);
    if (!parent || parent === a.address || !agentSet.has(parent)) continue;
    if (!childOf.has(parent)) childOf.set(parent, []);
    childOf.get(parent).push(a);
  }
  const nestedAgents = new Set([...childOf.values()].flat().map(a => a.address));
  const nested = new Set([...helpers.values()].flatMap(ks => ks.map(k => k.terminal.address)));
  const terminals = new Map(all.map(t => [t.address, t]));
  const byAddress = new Map(list.map(a => [a.address, a]));
  const isLive = address => {
    const terminal = terminals.get(address);
    return terminal ? terminal.state === "live" : byAddress.has(address);
  };
  const background = new Set(all.filter(t => {
    const value = t.labels?.["herdr.bg"];
    return typeof value === "string" && !["", "0", "false", "no", "off"].includes(value.toLowerCase());
  }).map(t => t.address));
  const isBackground = address => isLive(address) && background.has(address);
  const summary = new Map();
  const summarize = (address, seen = new Set()) => {
    const cached = summary.get(address);
    if (cached) return cached;
    const a = byAddress.get(address);
    if (!a || seen.has(address)) {
      return { aggregate: null, background: false, below: { count: 0, statuses: [], worst: null } };
    }
    const next = new Set(seen).add(address);
    const helperRows = helpers.get(address) ?? [];
    const parts = helperRows.map(k => k.status === "done" ? "idle" : k.status);
    // Live descendants keep a finished parent in Background without herdr.bg or OSC status.
    let deep = isBackground(address) || helperRows.some(k => isLive(k.terminal.address));
    for (const child of childOf.get(address) ?? []) {
      const sub = summarize(child.address, next);
      parts.push(sub.aggregate ?? child.status, ...sub.below.statuses);
      deep = deep || sub.background || isLive(child.address);
    }
    const below = { count: parts.length, statuses: parts, background: deep,
      worst: parts.reduce((top, n) => urgency(n) > urgency(top) ? n : top, null) };
    const result = {
      aggregate: [a.status, ...parts].reduce((top, n) => urgency(n) > urgency(top) ? n : top, null),
      background: deep,
      below,
    };
    summary.set(address, result);
    return result;
  };
  const status = a => summarize(a.address).aggregate;
  const belowOf = a => summarize(a.address).below;
  const sectionOf = a => {
    const state = status(a) ?? "idle";
    return state === "idle" && summarize(a.address).background ? "background" : state;
  };
  const parkState = a => summarize(a.address).background ? "working" : status(a);
  return { helpers, childOf, nestedAgents, nested, summarize, status, belowOf, sectionOf, parkState };
}

// Where an agent sits in the list, when the person says so: nested under another
// agent, or independent at the top. The core records a parent only for terminals
// started with `hc run`, and cannot be told to change it, so this map is ours.
//
//   agents.links  { child: { parent: "t12", at: ms } }   — parent "" = independent

import { checking, setShared, shared } from "herdr";

const DAY = 86400000;

export function readLinks() {
  const value = shared("agents.links");
  return value && typeof value === "object" && !Array.isArray(value) ? value : {};
}

// `parent` "" detaches the agent from its parent and puts it at the top.
export function setLinkedParent(address, parent) {
  if (checking()) return;
  setShared("agents.links", { ...readLinks(), [address]: { parent: parent ?? "", at: Date.now() } });
}

// Forget links to terminals that are long gone, so the map stays small.
export function pruneLinks(live) {
  if (checking() || !live.size) return;
  const links = readLinks();
  let dirty = false;
  for (const [address, entry] of Object.entries(links)) {
    if (live.has(address)) continue;
    if (Date.now() - (entry?.at ?? 0) > 30 * DAY) {
      delete links[address];
      dirty = true;
    }
  }
  if (dirty) setShared("agents.links", links);
}

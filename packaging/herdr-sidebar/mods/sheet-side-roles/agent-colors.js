// A colour tag per agent, apart from its role badge: the row's title is drawn
// in it, and the list can group by it. The badge is a letter chip, the tag is
// the title's colour, so a cyan executor and a cyan-tagged row still differ.
//
//   agents.colors  { address: { token: "ansi4", at: ms } }

import { checking, setShared, shared } from "herdr";

const DAY = 86400000;

// Ten hues: the six names everyone knows, then their bright variants, so a
// grouped list reads cold to warm in the order the swatches are drawn.
export const AGENT_COLORS = [
  ["ansi4", "Blue"],
  ["ansi6", "Cyan"],
  ["ansi2", "Green"],
  ["ansi3", "Yellow"],
  ["ansi1", "Red"],
  ["ansi5", "Magenta"],
  ["ansi12", "Bright blue"],
  ["ansi14", "Bright cyan"],
  ["ansi10", "Bright green"],
  ["ansi13", "Bright magenta"],
];

export function colorLabel(token) {
  return AGENT_COLORS.find(([name]) => name === token)?.[1] ?? token;
}

export function agentColors() {
  const value = shared("agents.colors");
  return value && typeof value === "object" && !Array.isArray(value) ? value : {};
}

export function agentColor(address) {
  const token = agentColors()[address]?.token;
  return typeof token === "string" ? token : null;
}

// Setting the colour an agent already has clears it, so a swatch is its own off switch.
export function toggleAgentColor(address, token) {
  if (checking()) return;
  const colors = { ...agentColors() };
  if (colors[address]?.token === token) delete colors[address];
  else colors[address] = { token, at: Date.now() };
  setShared("agents.colors", colors);
}

// Forget agents that are a month gone, so the map stays the size of the sidebar.
export function pruneAgentColors(listed) {
  if (checking() || !listed.size) return;
  const colors = agentColors();
  let dirty = false;
  for (const [address, entry] of Object.entries(colors)) {
    if (listed.has(address)) continue;
    if (Date.now() - (entry?.at ?? 0) > 30 * DAY) {
      delete colors[address];
      dirty = true;
    }
  }
  if (dirty) setShared("agents.colors", colors);
}

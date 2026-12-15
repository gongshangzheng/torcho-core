// Parked agents: idle ones set aside at the end of the list, still running.
// The old `agents-with-park` mod's idea, kept on the same shared keys so the
// state the person already has keeps working.
//
//   agents.parked         { address: { at, reason: "manual" | "auto" } }
//   agents.unparkedAt     { address: ms } — a grace period after moving back
//   agents.parkTimeoutMin 30 | 60 | 120 | 0 (off)

import { checking, setShared, shared } from "herdr";

const DAY = 86400000;

export const PARK_TIMEOUTS = [
  { min: 30, label: "30 minutes" },
  { min: 60, label: "1 hour" },
  { min: 120, label: "2 hours" },
  { min: 0, label: "Off" },
];

export function parkTimeout() {
  const value = shared("agents.parkTimeoutMin");
  return typeof value === "number" && value >= 0 ? value : 30;
}

export function readMap(key) {
  const value = shared(key);
  return value && typeof value === "object" && !Array.isArray(value) ? { ...value } : {};
}

export function park(address) {
  const parked = readMap("agents.parked");
  parked[address] = { at: Date.now(), reason: "manual" };
  setShared("agents.parked", parked);
}

export function unpark(address) {
  const parked = readMap("agents.parked");
  delete parked[address];
  setShared("agents.parked", parked);
  const unparkedAt = readMap("agents.unparkedAt");
  unparkedAt[address] = Date.now();
  setShared("agents.unparkedAt", unparkedAt);
}

// Drops agents that came back to life, parks the ones
// idle past the timeout, and forgets entries that are a month gone.
// `statusOf` is an agent's own status plus its helpers'; `idleSince` maps an
// address to when the list first saw it idle and unfocused.
export function reconcileParked(list, statusOf, now, idleSince) {
  const parked = readMap("agents.parked");
  if (checking()) return parked;
  const unparkedAt = readMap("agents.unparkedAt");
  let parkedDirty = false;
  let unparkedDirty = false;
  const active = status => status === "working" || status === "blocked";

  for (const a of list) {
    if (!parked[a.address]) continue;
    // Looking at a parked agent doesn't bring it back; only working does.
    if (!active(statusOf(a))) continue;
    delete parked[a.address];
    parkedDirty = true;
    if (a.address in unparkedAt) {
      delete unparkedAt[a.address];
      unparkedDirty = true;
    }
  }

  const timeoutMs = parkTimeout() * 60000;
  if (timeoutMs > 0) {
    for (const a of list) {
      // Anything working or blocked under it keeps a parent in the list too.
      if (parked[a.address] || a.pinned || a.focused || statusOf(a) !== "idle") continue;
      if (now - (unparkedAt[a.address] ?? 0) >= timeoutMs && now - (idleSince[a.address] ?? 0) >= timeoutMs) {
        parked[a.address] = { at: now, reason: "auto" };
        parkedDirty = true;
      }
    }
  }

  if (list.length) {
    const listed = new Set(list.map(a => a.address));
    for (const [address, entry] of Object.entries(parked)) {
      if (!listed.has(address) && now - (entry?.at ?? 0) > 30 * DAY) {
        delete parked[address];
        parkedDirty = true;
      }
    }
    for (const [address, at] of Object.entries(unparkedAt)) {
      if (!listed.has(address) && now - (typeof at === "number" ? at : 0) > 30 * DAY) {
        delete unparkedAt[address];
        unparkedDirty = true;
      }
    }
  }

  if (parkedDirty) setShared("agents.parked", parked);
  if (unparkedDirty) setShared("agents.unparkedAt", unparkedAt);
  return parked;
}

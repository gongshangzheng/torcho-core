// Which role an agent is: the one thing the list and its right-click menu share.
export const ROLES = [
  { match: /^(?:architect|arch|a)$/i, word: "architect", label: "Architect", letter: "A", color: "ansi11" },
  { match: /^(?:planner|plan|p)$/i, word: "planner", label: "Planner", letter: "P", color: "ansi5" },
  { match: /^(?:omni|o)$/i, word: "omni", label: "Omni", letter: "O", color: "ansi14" },
  { match: /^(?:executor|exec|implementer|e)$/i, word: "executor", label: "Executor", letter: "E", color: "ansi6" },
  { match: /^(?:reviewer|review|rev|r)$/i, word: "reviewer", label: "Reviewer", letter: "R", color: "ansi3" },
  { match: /^(?:explorer|explore|scout|ex|x)$/i, word: "explorer", label: "Explorer", letter: "X", color: "ansi4" },
  { match: /^(?:tester|test|qa|verify|t)$/i, word: "tester", label: "Tester", letter: "T", color: "ansi2" },
  { match: /^(?:writer|write|w)$/i, word: "writer", label: "Writer", letter: "W", color: "ansi1" },
  { match: /^(?:researcher|research|study|search|s)$/i, word: "researcher", label: "Researcher", letter: "S", color: "ansi13" },
];

export const ARCHITECT = ROLES[0];
export const PLANNER = ROLES[1];
export const OMNI = ROLES[2];
export const EXECUTOR = ROLES[3];
export const REVIEWER = ROLES[4];
export const EXPLORER = ROLES[5];
export const TESTER = ROLES[6];
export const WRITER = ROLES[7];
export const RESEARCHER = ROLES[8];

// Only the first separator counts: "reviewer: pr-42" keeps its dash.
export function roleOf(name) {
  const text = (name ?? "").trim();
  if (!text) return null;
  const [, head = text, rest = ""] = /^([^:·|/–—－-]*?)\s*(?:[:·|/–—－-]\s*(.*))?$/u.exec(text) ?? [];
  const role = ROLES.find(entry => entry.match.test(head.trim()));
  if (!role) return null;
  return { ...role, rest: rest.trim() };
}

export function roleForLabel(value) {
  const text = typeof value === "string" ? value.trim() : "";
  if (!text) return null;
  return ROLES.find(entry => entry.match.test(text)) ?? null;
}

// Precedence: labels["torcho.role"] -> pane_name prefix -> terminal name prefix -> Executor.
export function resolveRole({ labels, paneName, terminalName } = {}) {
  return roleForLabel(labels?.["torcho.role"]) ?? roleOf(paneName) ?? roleOf(terminalName) ?? EXECUTOR;
}

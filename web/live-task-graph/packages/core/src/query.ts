import type { GraphDocument, GraphNode, NodeFilterState } from './types.js';

export function nodeSearchText(node: GraphNode, document?: GraphDocument): string {
  const manager = document?.managers.find((item) => item.id === (node.managerId ?? node.assignment?.managerId));
  const runtime = node.runtime;
  const workspace = node.assignment?.workspace;
  return [
    node.id,
    node.position,
    node.title,
    node.goal,
    node.action,
    node.taskState,
    node.domain,
    node.roleHint,
    ...node.files,
    ...node.resources,
    ...node.dependsOn,
    runtime?.runId,
    runtime?.nodeUuid,
    runtime?.agent,
    runtime?.agentUuid,
    runtime?.parentAgentUuid,
    runtime?.sandboxState?.state,
    runtime?.groupMode,
    runtime?.decisionId,
    runtime?.workRole,
    runtime?.roleKind,
    runtime?.state,
    workspace?.name,
    workspace?.branch,
    runtime?.terminal,
    runtime?.session,
    runtime?.model,
    runtime?.currentAction,
    node.wait?.reason,
    node.wait?.type,
    node.wait?.wake,
    node.admission?.detail,
    node.admission?.short,
    ...node.acceptance.map((item) => `${item.text} ${item.command}`),
    ...node.evidence.map((item) => `${item.label ?? ''} ${item.detail ?? ''}`),
    ...node.artifacts,
    manager?.name,
    manager?.agent,
  ]
    .filter(Boolean)
    .join(' ')
    .toLowerCase();
}

export function nodeMatchesSearch(node: GraphNode, query: string, document?: GraphDocument): boolean {
  const trimmed = query.trim().toLowerCase();
  if (!trimmed) return true;
  return nodeSearchText(node, document).includes(trimmed);
}

export function nodeMatchesFilters(node: GraphNode, filters: NodeFilterState): boolean {
  if (filters.taskStates?.length && !filters.taskStates.includes(node.taskState)) return false;
  if (filters.nodeStates?.length) {
    const state = node.runtime?.state;
    if (!state || !filters.nodeStates.includes(state)) return false;
  }
  if (filters.groupModes?.length) {
    const mode = node.runtime?.groupMode ?? node.assignment?.groupMode;
    if (!mode || !filters.groupModes.includes(mode)) return false;
  }
  if (filters.roleKinds?.length) {
    const role = node.runtime?.roleKind ?? node.roleHint ?? '';
    if (!filters.roleKinds.includes(role)) return false;
  }
  if (filters.managerIds?.length) {
    const manager = node.managerId ?? node.assignment?.managerId ?? '';
    if (!filters.managerIds.includes(manager)) return false;
  }
  if (filters.waitTypes?.length) {
    const wait = node.wait?.type ?? 'none';
    if (!filters.waitTypes.includes(wait)) return false;
  }
  if (filters.agents?.length) {
    const agent = node.runtime?.agent ?? '';
    if (!filters.agents.includes(agent)) return false;
  }
  if (filters.domains?.length) {
    const domain = node.domain ?? '';
    if (!filters.domains.includes(domain)) return false;
  }
  return true;
}

export type VisibilityResult = {
  matched: Set<string>;
  visible: Set<string>;
};

export function computeVisibility(
  document: GraphDocument,
  query: string,
  filters: NodeFilterState = {},
): VisibilityResult {
  const byId = new Map(document.nodes.map((node) => [node.id, node]));
  const hasQuery = query.trim().length > 0;
  const matched = new Set<string>();
  for (const node of document.nodes) {
    if (hasQuery && !nodeMatchesSearch(node, query, document)) continue;
    if (!hasQuery && !Object.values(filters).some((value) => value && value.length)) continue;
    if (!nodeMatchesFilters(node, filters)) continue;
    matched.add(node.id);
  }
  const visible = new Set(matched);
  for (const id of matched) {
    let current = byId.get(id)?.parentId ?? null;
    while (current) {
      visible.add(current);
      current = byId.get(current)?.parentId ?? null;
    }
  }
  return { matched, visible };
}

export function hasActiveFilter(filters: NodeFilterState): boolean {
  return Object.values(filters).some((value) => Array.isArray(value) && value.length > 0);
}

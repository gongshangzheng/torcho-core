import type {
  BlockedDownstreamEntry,
  ChangeArtifacts,
  GraphDocument,
  GraphNode,
  NewlyReadyEntry,
  SpecOrgDocument,
  TaskGraphCacheInfo,
  TaskState,
} from '@live-task-graph/core';
import { computeDerived, rebuildEdges } from '@live-task-graph/core';
import { parseStateMachineMmd } from './model-mmd.js';
import { buildSpecGraph, parseSpecOrg } from './spec-org.js';

export * from './cache.js';
export { buildSpecGraph, parseSpecOrg } from './spec-org.js';
export { parseStateMachineMmd } from './model-mmd.js';

export const SUPPORTED_TASK_DOCUMENT_VERSIONS = [1] as const;
export const TASK_STATES: TaskState[] = ['TODO', 'DOING', 'WAITING', 'DONE', 'CANCELLED', 'ABORTED'];

export type TaskDocumentDiagnostic = {
  severity: 'error' | 'warning';
  code: string;
  message: string;
  taskIds: string[];
};

export type TaskDocumentAcceptance = {
  id: string;
  text: string;
  command: string;
};

/**
 * tspec task document node identified strictly by a single stable `id`.
 * Legacy `position` selectors are intentionally omitted.
 */
export type TaskDocumentNode = {
  id: string;
  parentId: string | null;
  childIds?: string[];
  kind: 'change' | 'scope' | 'leaf' | 'direct';
  title: string;
  goal?: string;
  action?: string;
  state: TaskState;
  materializedState?: TaskState;
  taskRole?: string | null;
  driver?: string | null;
  files?: string[];
  resources?: string[];
  dependsOn?: string[];
  acceptance?: TaskDocumentAcceptance[];
  evidenceRefs?: string[];
  artifactRefs?: string[];
};

export type TaskDocument = {
  formatVersion: number;
  change: string;
  source?: {
    path?: string;
    sha256?: string;
    taskModel?: string;
    validator?: string;
  };
  cache?: TaskGraphCacheInfo;
  nodes: TaskDocumentNode[];
  newlyReady?: NewlyReadyEntry[];
  blockedDownstream?: BlockedDownstreamEntry[];
  diagnostics?: TaskDocumentDiagnostic[];
};

export type TspecChangeBundle = {
  taskDocument: TaskDocument;
  proposalOrg?: string;
  designOrg?: string;
  tasksOrg?: string;
  modelMmd?: string;
  modelMmdPath?: string;
  fsms?: ChangeArtifacts['fsms'];
  specs?: SpecOrgDocument[];
};

export type TaskDocumentValidation = {
  ok: boolean;
  diagnostics: TaskDocumentDiagnostic[];
};

export class TaskDocumentError extends Error {
  readonly code: string;
  readonly diagnostics: TaskDocumentDiagnostic[];

  constructor(code: string, message: string, diagnostics: TaskDocumentDiagnostic[]) {
    super(message);
    this.name = 'TaskDocumentError';
    this.code = code;
    this.diagnostics = diagnostics;
  }
}

export function validateTaskDocument(input: unknown): TaskDocumentValidation {
  const diagnostics: TaskDocumentDiagnostic[] = [];
  const push = (code: string, message: string, taskIds: string[] = []) => {
    diagnostics.push({ severity: 'error', code, message, taskIds });
  };
  if (!input || typeof input !== 'object') {
    push('task_document_invalid', '任务文档必须是对象');
    return { ok: false, diagnostics };
  }
  const doc = input as Partial<TaskDocument>;
  if (
    typeof doc.formatVersion !== 'number' ||
    !SUPPORTED_TASK_DOCUMENT_VERSIONS.includes(doc.formatVersion as 1)
  ) {
    push('unsupported_format_version', `不支持的 formatVersion: ${String(doc.formatVersion)}`);
  }
  if (typeof doc.change !== 'string' || !doc.change) push('task_document_invalid', '缺少 change');
  if (!Array.isArray(doc.nodes)) {
    push('task_document_invalid', '缺少 nodes 数组');
    return { ok: false, diagnostics };
  }
  for (const diagnostic of doc.diagnostics ?? []) {
    if (diagnostic.severity === 'error') diagnostics.push(diagnostic);
  }
  const ids = new Set<string>();
  for (const node of doc.nodes) {
    if (!node || typeof node.id !== 'string' || !node.id) {
      push('task_document_invalid', '节点缺少稳定 ID');
      continue;
    }
    if (ids.has(node.id)) push('duplicate_node_id', `重复节点 ID: ${node.id}`, [node.id]);
    ids.add(node.id);
    if (!TASK_STATES.includes(node.state)) {
      push('task_document_invalid', `节点 ${node.id} 状态非法: ${String(node.state)}`, [node.id]);
    }
    if (node.materializedState && !TASK_STATES.includes(node.materializedState)) {
      push('task_document_invalid', `节点 ${node.id} materializedState 非法`, [node.id]);
    }
  }
  const byId = new Map(
    doc.nodes.filter((n) => n && typeof n.id === 'string').map((n) => [n.id, n]),
  );
  for (const node of doc.nodes) {
    const taskIds = [node.id];
    if (node.parentId) {
      if (!byId.has(node.parentId)) {
        push('unknown_parent', `节点 ${node.id} 引用未知父节点 ${node.parentId}`, taskIds);
      }
      if (node.parentId === node.id) push('parent_cycle', `节点 ${node.id} 指向自身`, taskIds);
    }
    if (Array.isArray(node.childIds)) {
      for (const childId of node.childIds) {
        const child = byId.get(childId);
        if (!child) {
          push('unknown_child', `节点 ${node.id} 的 childIds 引用未知节点 ${childId}`, taskIds);
        } else if (child.parentId !== node.id) {
          push(
            'parent_child_conflict',
            `节点 ${node.id} 的 childIds 与 ${childId}.parentId 不一致`,
            taskIds,
          );
        }
      }
      for (const candidate of doc.nodes) {
        if (candidate.parentId === node.id && !node.childIds.includes(candidate.id)) {
          push(
            'parent_child_conflict',
            `节点 ${node.id} 的 childIds 缺少 ${candidate.id}`,
            taskIds,
          );
        }
      }
    }
    for (const dep of node.dependsOn ?? []) {
      if (!byId.has(dep)) push('unknown_dependency', `节点 ${node.id} 依赖未知节点 ${dep}`, taskIds);
    }
    for (const accept of node.acceptance ?? []) {
      if (
        !accept ||
        typeof accept.id !== 'string' ||
        typeof accept.text !== 'string' ||
        typeof accept.command !== 'string'
      ) {
        push('task_document_invalid', `节点 ${node.id} 的验收条件结构非法`, taskIds);
      }
    }
  }
  for (const node of doc.nodes) {
    const seen = new Set<string>();
    let current: TaskDocumentNode | undefined = node;
    while (current?.parentId) {
      if (seen.has(current.id)) {
        push('parent_cycle', `父子关系存在环: ${current.id}`, [node.id]);
        break;
      }
      seen.add(current.id);
      current = byId.get(current.parentId);
    }
  }
  for (const node of doc.nodes) {
    const seen = new Set<string>();
    const stack = [...(node.dependsOn ?? [])];
    while (stack.length) {
      const id = stack.pop() as string;
      if (id === node.id) {
        push('dependency_cycle', `依赖关系存在环: ${node.id}`, [node.id]);
        break;
      }
      if (seen.has(id)) continue;
      seen.add(id);
      stack.push(...(byId.get(id)?.dependsOn ?? []));
    }
  }
  return {
    ok: diagnostics.every((diagnostic) => diagnostic.severity !== 'error'),
    diagnostics,
  };
}

export type TspecAdapterOptions = {
  title?: string;
  planVersion?: string;
  planSha?: string;
  stateRevision?: number;
  generatedAt?: string;
  artifacts?: ChangeArtifacts;
  modelMmdPath?: string;
};

export function toGraphDocument(input: unknown, options: TspecAdapterOptions = {}): GraphDocument {
  const validation = validateTaskDocument(input);
  if (!validation.ok) {
    const error = validation.diagnostics.find((diagnostic) => diagnostic.severity === 'error');
    throw new TaskDocumentError(
      'task_document_invalid',
      error?.message ?? 'task document invalid',
      validation.diagnostics,
    );
  }
  const doc = input as TaskDocument;
  const nodes: GraphNode[] = doc.nodes.map((node) => ({
    id: node.id,
    parentId: node.parentId,
    kind: node.kind,
    title: node.title,
    goal: node.goal,
    action: node.action,
    taskState: node.materializedState ?? node.state,
    taskStateSource: 'openspec',
    files: node.files ?? [],
    resources: node.resources ?? [],
    dependsOn: node.dependsOn ?? [],
    acceptance: (node.acceptance ?? []).map((item) => ({
      id: item.id,
      text: item.text,
      command: item.command,
      status: 'pending' as const,
    })),
    evidence: (node.evidenceRefs ?? []).map((ref) => ({
      id: ref,
      kind: 'reference',
      status: 'referenced',
      label: 'tspec 证据引用',
      at: '',
    })),
    artifacts: node.artifactRefs ?? [],
    managerId: null,
    domain: null,
    roleHint: node.taskRole ?? null,
  }));
  const derived = computeDerived(nodes);
  const sha = doc.cache?.sourceSha256 ?? doc.source?.sha256 ?? options.planSha ?? 'tspec-task-document';
  const artifacts = options.artifacts;
  const specGraph = artifacts?.specs?.length
    ? artifacts.specs.length === 1
      ? parseSpecOrg(artifacts.specs[0]!)
      : buildSpecGraph(artifacts.specs)
    : undefined;
  const fsm = artifacts?.fsms?.[0];
  const stateMachineGraph = fsm
    ? parseStateMachineMmd(fsm.content, fsm.path)
    : artifacts?.modelMmd
      ? parseStateMachineMmd(artifacts.modelMmd, options.modelMmdPath)
      : undefined;

  return {
    protocolVersion: 1,
    id: doc.change,
    title: options.title ?? doc.change,
    revision: options.stateRevision ?? 0,
    planVersion: options.planVersion ?? 'v1',
    planSha: options.planSha ?? sha.slice(0, 12),
    stateRevision: options.stateRevision ?? 0,
    generatedAt: options.generatedAt ?? new Date(0).toISOString(),
    redaction: { enabled: false, manifest: [] },
    source: {
      adapter: 'tspec',
      bridge: 'readonly-local',
      taskModel: doc.source?.taskModel,
      validator: doc.source?.validator ?? 'tspec strict',
      repo: doc.source?.path,
    },
    ...(doc.cache ? { cache: doc.cache } : {}),
    ...(doc.newlyReady ? { newlyReady: doc.newlyReady } : {}),
    ...(doc.blockedDownstream ? { blockedDownstream: doc.blockedDownstream } : {}),
    ...(specGraph ? { specGraph } : {}),
    ...(stateMachineGraph ? { stateMachineGraph } : {}),
    ...(artifacts?.fsms?.length ? { stateMachineGraphs: artifacts.fsms.map((item) => ({ name: item.name, graph: parseStateMachineMmd(item.content, item.path), mode: item.content.match(/^%%\s*tspec-fsm:\s*mode=(delta|full)\b/m)?.[1] })) } : {}),
    ...(artifacts ? { artifacts } : {}),
    nodes,
    edges: rebuildEdges(nodes, []),
    conflicts: [],
    managers: [],
    timeline: [],
    versions: [],
    evidenceChains: [],
    derived,
  };
}

export function parseTspecBundle(
  bundle: TspecChangeBundle,
  options: Omit<TspecAdapterOptions, 'artifacts' | 'modelMmdPath'> = {},
): GraphDocument {
  return toGraphDocument(bundle.taskDocument, {
    ...options,
    modelMmdPath: bundle.modelMmdPath,
    artifacts: {
      ...(bundle.proposalOrg !== undefined ? { proposalOrg: bundle.proposalOrg } : {}),
      ...(bundle.designOrg !== undefined ? { designOrg: bundle.designOrg } : {}),
      ...(bundle.tasksOrg !== undefined ? { tasksOrg: bundle.tasksOrg } : {}),
      ...(bundle.modelMmd !== undefined ? { modelMmd: bundle.modelMmd } : {}),
      ...(bundle.fsms !== undefined ? { fsms: bundle.fsms } : {}),
      ...(bundle.specs !== undefined ? { specs: bundle.specs } : {}),
    },
  });
}

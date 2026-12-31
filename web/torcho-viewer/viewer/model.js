/**
 * @typedef {'global'|'change'} Scope
 * @typedef {'specs'|'fsms'|'tasks'|'nodes'|'agents'|'worktrees'|'groups'|'decisions'|'terminals'|'roles'} SurfaceKind
 * @typedef {'planner'|'reviewer'|'worker'} PermissionTier
 * @typedef {'neutral'|'good'|'warn'|'bad'} Tone
 *
 * @typedef {Object} ChangeSummary
 * @property {string} id
 * @property {string} title
 * @property {string} revision
 *
 * @typedef {Object} ViewDescriptor
 * @property {string} id
 * @property {SurfaceKind} kind
 * @property {Scope} scope
 * @property {string} label
 * @property {string} description
 *
 * @typedef {Object} SurfaceBadge
 * @property {string} label
 * @property {string} value
 * @property {Tone} tone
 *
 * @typedef {Object} SurfaceDetail
 * @property {string} label
 * @property {string} value
 *
 * @typedef {Object} SurfaceRelation
 * @property {string} kind
 * @property {string} from
 * @property {string} to
 * @property {string} [label]
 *
 * @typedef {Object} SurfaceRow
 * @property {string} id
 * @property {string} title
 * @property {string} [subtitle]
 * @property {string} [status]
 * @property {SurfaceBadge[]} [badges]
 * @property {SurfaceDetail[]} [details]
 * @property {SurfaceRelation[]} [relations]
 * @property {boolean} [referenceOnly]
 *
 * @typedef {Object} Surface
 * @property {string} id
 * @property {SurfaceKind} kind
 * @property {Scope} scope
 * @property {string|null} changeId
 * @property {string} title
 * @property {string|null} missing
 * @property {string[]} notes
 * @property {SurfaceRow[]} rows
 *
 * @typedef {Object} SnapshotNode
 * @property {string} id
 * @property {string} [parentId]
 * @property {string} kind
 * @property {string} title
 * @property {string} [status]
 * @property {Record<string, unknown>} [data]
 *
 * @typedef {Object} SnapshotEdge
 * @property {string} id
 * @property {string} from
 * @property {string} to
 * @property {string} kind
 * @property {Record<string, unknown>} [data]
 *
 * @typedef {Object} Snapshot
 * @property {number} schemaVersion
 * @property {{id: string, title: string}} change
 * @property {string} revision
 * @property {SnapshotNode[]} nodes
 * @property {SnapshotEdge[]} edges
 *
 * @typedef {Object} NodeCommand
 * @property {string} outcome
 * @property {number|null} [exit_code]
 * @property {string} [observed_at]
 *
 * @typedef {Object} DecisionTreeReference
 * @property {string} tree_id
 * @property {string} [node_uuid]
 * @property {string} [current_question]
 * @property {string[]} [chosen_path]
 * @property {string} [deadline]
 * @property {string} [leaf_action]
 *
 * @typedef {Object} NodeFacts
 * @property {string} [state]
 * @property {number} [attempt]
 * @property {string} [waitReason]
 * @property {string} [wait_reason]
 * @property {string} [acceptance_gate]
 * @property {string} [deterministic_receipt]
 * @property {string} [assignment]
 * @property {string} [admissionBlock]
 * @property {string[]} [evidence]
 * @property {NodeCommand} [command]
 * @property {string} [outcome]
 * @property {number|null} [exit_code]
 * @property {string} [observed_at]
 * @property {DecisionTreeReference} [decision_tree]
 *
 * @typedef {Record<string, unknown>} RuntimeEntity
 *
 * @typedef {Object} Overlay
 * @property {number} schemaVersion
 * @property {{id: string, title: string}} change
 * @property {string} baseRevision
 * @property {string} producedAt
 * @property {Record<string, NodeFacts>} nodes
 * @property {RuntimeEntity[]} [agents]
 * @property {RuntimeEntity[]} [worktrees]
 * @property {RuntimeEntity[]} [groups]
 * @property {DecisionTreeReference[]} [decisionTrees]
 * @property {RuntimeEntity[]} [terminals]
 * @property {RuntimeEntity[]} [machines]
 * @property {RuntimeEntity[]} [handoffs]
 *
 * @typedef {Object} RequirementView
 * @property {string} name
 * @property {string} text
 * @property {{name: string, raw: string}[]} scenarios
 *
 * @typedef {Object} GlobalSpec
 * @property {string} id
 * @property {string} title
 * @property {string} path
 * @property {string} purpose
 * @property {RequirementView[]} requirements
 *
 * @typedef {Object} DeltaOperation
 * @property {'ADDED'|'MODIFIED'|'REMOVED'|'RENAMED'} operation
 * @property {string} name
 * @property {string} [from]
 * @property {string} [raw]
 *
 * @typedef {Object} ChangeSpec
 * @property {string} capability
 * @property {string} path
 * @property {DeltaOperation[]} deltaOperations
 *
 * @typedef {Object} GlobalSpecs
 * @property {'global'} scope
 * @property {GlobalSpec[]} specs
 *
 * @typedef {Object} ChangeSpecs
 * @property {'change'} scope
 * @property {string} change
 * @property {ChangeSpec[]} specs
 *
 * @typedef {Object} FsmNode
 * @property {string} id
 * @property {string} label
 * @property {string} [kind]
 * @property {string} [text]
 *
 * @typedef {Object} FsmEdge
 * @property {string} id
 * @property {string} from
 * @property {string} to
 * @property {string} [kind]
 * @property {string} [label]
 *
 * @typedef {Object} FsmGraph
 * @property {string} id
 * @property {'fsm'} kind
 * @property {string} title
 * @property {string} lifecycle
 * @property {string} mode
 * @property {string} path
 * @property {FsmNode[]} nodes
 * @property {FsmEdge[]} edges
 *
 * @typedef {Object} GlobalFsms
 * @property {'global'} scope
 * @property {FsmGraph[]} fsms
 *
 * @typedef {Object} ChangeFsms
 * @property {'change'} scope
 * @property {string} change
 * @property {FsmGraph[]} fsms
 *
 * @typedef {Object} RoleSummary
 * @property {string} role
 * @property {boolean} exists
 * @property {PermissionTier} permission
 * @property {string[]} skills
 * @property {string} [error]
 *
 * @typedef {Object} RoleProfile
 * @property {string} role
 * @property {PermissionTier} permission
 * @property {string[]} skills
 * @property {string} body
 * @property {string} content
 * @property {string} path
 * @property {boolean} exists
 *
 * @typedef {Object} RolesPayload
 * @property {string[]} legalRoles
 * @property {RoleSummary[]} roles
 *
 * @typedef {Object} RoleDraft
 * @property {PermissionTier} permission
 * @property {string} skills
 * @property {string} body
 *
 * @typedef {Object} RoleEditor
 * @property {RolesPayload} payload
 * @property {string} selectedRole
 * @property {RoleDraft} [draft]
 * @property {string} [path]
 * @property {boolean} exists
 * @property {string} [error]
 * @property {string} [status]
 *
 * @typedef {Object} SurfaceSources
 * @property {Snapshot} [snapshot]
 * @property {Overlay} [overlay]
 * @property {GlobalSpecs|ChangeSpecs} [specs]
 * @property {GlobalFsms|ChangeFsms} [fsms]
 * @property {string|null} [changeId]
 */

/** @type {ViewDescriptor[]} */
export const GLOBAL_VIEWS = [
  { id: 'global-specs', kind: 'specs', scope: 'global', label: 'Baseline Specs', description: 'Baseline capabilities, requirements and scenarios' },
  { id: 'global-fsms', kind: 'fsms', scope: 'global', label: 'Baseline FSMs', description: 'Baseline state machines with lifecycle and transitions' },
  { id: 'roles', kind: 'roles', scope: 'global', label: 'Roles', description: 'User role profiles under the torcho-core config directory' },
];

/** @type {ViewDescriptor[]} */
export const CHANGE_VIEWS = [
  { id: 'change-specs', kind: 'specs', scope: 'change', label: 'Delta Specs', description: 'Delta requirements isolated from the baseline' },
  { id: 'change-fsms', kind: 'fsms', scope: 'change', label: 'Delta FSMs', description: 'Change-local state machines' },
  { id: 'change-tasks', kind: 'tasks', scope: 'change', label: 'Task Graph', description: 'Task dependencies, waves and acceptance facts' },
  { id: 'change-nodes', kind: 'nodes', scope: 'change', label: 'Runtime Nodes', description: 'Node lifecycle and deterministic command results' },
  { id: 'change-agents', kind: 'agents', scope: 'change', label: 'Agents', description: 'Agent parent tree, bindings and handoff metadata' },
  { id: 'change-worktrees', kind: 'worktrees', scope: 'change', label: 'Worktrees', description: 'Worktree, branch, agent bindings, retention and preflight' },
  { id: 'change-groups', kind: 'groups', scope: 'change', label: 'Groups', description: 'Group mode, owner and member edges' },
  { id: 'change-decisions', kind: 'decisions', scope: 'change', label: 'Decision Trees', description: 'Reference cards only; no answering or editing' },
  { id: 'change-terminals', kind: 'terminals', scope: 'change', label: 'Terminal / Machine', description: 'Terminal identity, status and machine ownership' },
];

/**
 * @param {string|undefined} viewId
 * @param {string|null|undefined} activeChangeId
 * @returns {ViewDescriptor|undefined}
 */
export function resolveView(viewId, activeChangeId) {
  const view = [...GLOBAL_VIEWS, ...CHANGE_VIEWS].find((entry) => entry.id === viewId);
  if (!view) return undefined;
  if (view.scope === 'change' && !activeChangeId) return undefined;
  return view;
}

/**
 * @param {ChangeSummary[]} changes
 * @param {string|null|undefined} activeChangeId
 * @param {string|undefined} activeViewId
 */
export function buildNav(changes, activeChangeId, activeViewId) {
  const change = changes.find((entry) => entry.id === activeChangeId);
  const activeView = resolveView(activeViewId, change?.id) ?? GLOBAL_VIEWS[0];
  return {
    changes,
    activeChangeId: change?.id ?? null,
    activeChangeTitle: change?.title ?? null,
    activeView,
    globalViews: GLOBAL_VIEWS,
    changeViews: change ? CHANGE_VIEWS : [],
  };
}

/**
 * @param {string|null} changeId
 * @param {string} viewId
 */
export function buildQuery(changeId, viewId) {
  const params = new URLSearchParams();
  if (changeId) params.set('change', changeId);
  params.set('view', viewId);
  return `?${params.toString()}`;
}

/**
 * @param {unknown} value
 * @returns {value is Record<string, unknown>}
 */
function isRecord(value) {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

/**
 * @param {unknown} value
 * @returns {Record<string, unknown>}
 */
function recordValue(value) {
  return isRecord(value) ? value : {};
}

/**
 * @param {unknown} value
 * @returns {unknown[]}
 */
function listValue(value) {
  return Array.isArray(value) ? value : [];
}

/**
 * @param {unknown} value
 * @returns {string|undefined}
 */
function textValue(value) {
  return typeof value === 'string' && value.trim() ? value : undefined;
}

/**
 * @param {unknown} value
 * @returns {number|undefined}
 */
function numberValue(value) {
  return typeof value === 'number' && Number.isFinite(value) ? value : undefined;
}

/**
 * @param {unknown} value
 * @returns {string|undefined}
 */
function formatValue(value) {
  if (typeof value === 'string') return value;
  if (typeof value === 'number' || typeof value === 'boolean') return String(value);
  if (Array.isArray(value)) {
    const parts = value.map(formatValue).filter((part) => part !== undefined);
    return parts.length > 0 ? parts.join(', ') : undefined;
  }
  if (isRecord(value)) return JSON.stringify(value);
  return undefined;
}

/**
 * @param {string} label
 * @param {unknown} value
 * @returns {SurfaceDetail|null}
 */
function detail(label, value) {
  const rendered = formatValue(value);
  return rendered === undefined || rendered === '' ? null : { label, value: rendered };
}

/**
 * @param {Array<SurfaceDetail|null>} details
 * @returns {SurfaceDetail[]}
 */
function details(details) {
  return details.filter((entry) => entry !== null);
}

/**
 * @param {string} label
 * @param {unknown} value
 * @param {Tone} [tone]
 * @returns {SurfaceBadge}
 */
function badge(label, value, tone = 'neutral') {
  return { label, value: formatValue(value) ?? 'not observed', tone };
}

/**
 * @param {string} kind
 * @param {string} from
 * @param {string} to
 * @param {string} [label]
 * @returns {SurfaceRelation}
 */
function relation(kind, from, to, label) {
  return { kind, from, to, ...(label === undefined ? {} : { label }) };
}

/**
 * @param {string} state
 * @returns {Tone}
 */
function stateTone(state) {
  if (state === 'active' || state === 'verifying') return 'warn';
  if (state === 'failed' || state === 'cancelled') return 'bad';
  if (state === 'done' || state === 'completed' || state === 'ready') return 'good';
  return 'neutral';
}

/**
 * @param {string} outcome
 * @returns {Tone}
 */
function outcomeTone(outcome) {
  if (outcome === 'success') return 'good';
  if (outcome === 'failure') return 'bad';
  if (outcome === 'timeout' || outcome === 'cancelled') return 'warn';
  return 'neutral';
}

/**
 * @param {string} viewId
 * @param {Scope} scope
 * @param {string|null} changeId
 * @param {SurfaceKind} kind
 * @param {string} title
 * @returns {Surface}
 */
function surface(viewId, scope, changeId, kind, title) {
  return { id: viewId, kind, scope, changeId, title, missing: null, notes: [], rows: [] };
}

/**
 * @param {Surface} view
 * @param {string} missing
 * @returns {Surface}
 */
function missingSurface(view, missing) {
  return { ...view, missing };
}

/**
 * @param {ViewDescriptor} view
 * @param {SurfaceSources} sources
 * @returns {Surface}
 */
export function buildSurface(view, sources) {
  const changeId = sources.changeId ?? null;
  switch (view.kind) {
    case 'specs':
      return buildSpecsSurface(view, changeId, sources.specs);
    case 'fsms':
      return buildFsmsSurface(view, changeId, sources.fsms);
    case 'tasks':
      return buildTasksSurface(view, changeId, sources.snapshot);
    case 'nodes':
      return buildNodesSurface(view, changeId, sources.snapshot, sources.overlay);
    case 'agents':
      return buildAgentsSurface(view, changeId, sources.overlay);
    case 'worktrees':
      return buildWorktreesSurface(view, changeId, sources.overlay);
    case 'groups':
      return buildGroupsSurface(view, changeId, sources.overlay);
    case 'decisions':
      return buildDecisionsSurface(view, changeId, sources.overlay);
    case 'terminals':
      return buildTerminalsSurface(view, changeId, sources.overlay);
    case 'roles':
      return missingSurface(surface(view.id, view.scope, null, view.kind, view.label), 'Roles are rendered by the role editor.');
  }
}

/**
 * @param {ViewDescriptor} view
 * @param {string|null} changeId
 * @param {GlobalSpecs|ChangeSpecs|undefined} payload
 * @returns {Surface}
 */
function buildSpecsSurface(view, changeId, payload) {
  const result = surface(view.id, view.scope, changeId, view.kind, view.label);
  if (!payload) return missingSurface(result, 'Spec data has not been loaded.');
  if (payload.scope !== view.scope) {
    return missingSurface(result, `Spec payload scope ${payload.scope} does not match ${view.scope}.`);
  }
  const rows = payload.scope === 'global'
    ? payload.specs.map((spec) => ({
      id: spec.id,
      title: spec.title,
      subtitle: spec.path,
      details: details([
        detail('Purpose', spec.purpose),
        ...spec.requirements.map((requirement) => detail(`Requirement: ${requirement.name}`, requirement.text)),
        ...spec.requirements.flatMap((requirement) => requirement.scenarios.map((scenario) => detail(`Scenario: ${scenario.name}`, scenario.raw))),
      ]),
      relations: [],
    }))
    : payload.specs.map((spec) => ({
      id: spec.capability,
      title: spec.capability,
      subtitle: spec.path,
      badges: spec.deltaOperations.map((operation) => badge(operation.operation, operation.name, operation.operation === 'REMOVED' ? 'warn' : 'neutral')),
      details: details(spec.deltaOperations.map((operation) => detail(
        operation.operation === 'RENAMED' ? `RENAMED: ${operation.from ?? '?'} -> ${operation.name}` : `${operation.operation}: ${operation.name}`,
        operation.raw,
      ))),
      relations: [],
    }));
  return {
    ...result,
    rows,
    missing: rows.length === 0 ? (payload.scope === 'global' ? 'No baseline specs were read.' : 'No delta specs were read.') : null,
    notes: [payload.scope === 'global' ? 'Global baseline specs; read-only.' : 'Change delta specs; kept separate from baseline specs.'],
  };
}

/**
 * @param {ViewDescriptor} view
 * @param {string|null} changeId
 * @param {GlobalFsms|ChangeFsms|undefined} payload
 * @returns {Surface}
 */
function buildFsmsSurface(view, changeId, payload) {
  const result = surface(view.id, view.scope, changeId, view.kind, view.label);
  if (!payload) return missingSurface(result, 'FSM data has not been loaded.');
  if (payload.scope !== view.scope) {
    return missingSurface(result, `FSM payload scope ${payload.scope} does not match ${view.scope}.`);
  }
  const rows = payload.fsms.map((fsm) => ({
    id: fsm.id,
    title: fsm.title,
    subtitle: fsm.path,
    badges: [badge('Lifecycle', fsm.lifecycle), badge('Mode', fsm.mode), badge('Nodes', fsm.nodes.length)],
    details: details([
      detail('States', fsm.nodes.map((node) => `${node.id} (${node.label})`)),
      ...fsm.nodes.filter((node) => node.text !== undefined).map((node) => detail(`State ${node.id}`, node.text)),
    ]),
    relations: fsm.edges.map((edge) => relation(edge.kind ?? 'transition', edge.from, edge.to, edge.label)),
  }));
  return {
    ...result,
    rows,
    missing: rows.length === 0 ? (payload.scope === 'global' ? 'No baseline FSMs were read.' : 'No change FSMs were read.') : null,
    notes: [payload.scope === 'global' ? 'Global baseline state machines; read-only.' : 'Change-local state machines; kept separate from baseline FSMs.'],
  };
}

/**
 * @param {ViewDescriptor} view
 * @param {string|null} changeId
 * @param {Snapshot|undefined} snapshot
 * @returns {Surface}
 */
function buildTasksSurface(view, changeId, snapshot) {
  const result = surface(view.id, view.scope, changeId, view.kind, view.label);
  if (!snapshot) return missingSurface(result, 'The task-graph snapshot has not been loaded.');
  const rows = snapshot.nodes.map((node) => ({
    id: node.id,
    title: node.title,
    subtitle: `${node.kind}${node.parentId === undefined ? '' : ` in ${node.parentId}`}`,
    status: node.status,
    badges: [badge('Kind', node.kind), ...(node.status === undefined ? [badge('Status', 'not observed')] : [badge('Status', node.status, stateTone(node.status))])],
    details: details(Object.entries(node.data ?? {}).map(([key, value]) => detail(key, value))),
    relations: snapshot.edges.filter((edge) => edge.from === node.id).map((edge) => relation(
      edge.kind,
      edge.from,
      edge.to,
      edge.data?.resolved === false ? 'unresolved' : undefined,
    )),
  }));
  return {
    ...result,
    rows,
    missing: snapshot.nodes.length === 0 ? 'The task-graph snapshot contains no nodes.' : null,
    notes: [`Snapshot revision ${snapshot.revision || 'not observed'}; task facts are served unchanged.`],
  };
}

/**
 * @param {NodeFacts} facts
 * @returns {NodeCommand|undefined}
 */
function nodeCommand(facts) {
  if (facts.command !== undefined) return facts.command;
  if (facts.outcome === undefined) return undefined;
  return {
    outcome: facts.outcome,
    ...(facts.exit_code === undefined ? {} : { exit_code: facts.exit_code }),
    ...(facts.observed_at === undefined ? {} : { observed_at: facts.observed_at }),
  };
}

/**
 * @param {NodeCommand|undefined} command
 * @returns {SurfaceBadge[]}
 */
function commandBadges(command) {
  if (!command) return [badge('Command outcome', 'not observed')];
  const outcome = command.outcome;
  const exitCode = typeof command.exit_code === 'number' ? command.exit_code : null;
  return [
    badge('Command outcome', outcome, outcomeTone(outcome)),
    badge('Exit code', exitCode === null ? 'none' : exitCode, exitCode === 0 ? 'good' : exitCode === null ? 'neutral' : 'bad'),
  ];
}

/**
 * @param {RuntimeEntity} entity
 * @param {string} key
 * @returns {string|undefined}
 */
function entityText(entity, key) {
  return textValue(entity[key]);
}

/**
 * @param {RuntimeEntity} handoff
 * @returns {{id: string|undefined, from: string|undefined, to: string|undefined, node: string|undefined, phase: string|undefined, summary: string|undefined}}
 */
function handoffFields(handoff) {
  const record = recordValue(handoff.record);
  const request = recordValue(record.request);
  return {
    id: textValue(request.handoff_id) ?? textValue(record.handoff_id) ?? textValue(handoff.handoff_id) ?? textValue(handoff.id),
    from: textValue(request.source_agent_uuid) ?? textValue(record.source_agent_uuid) ?? textValue(handoff.source_agent_uuid) ?? textValue(handoff.from_agent_uuid),
    to: textValue(request.target_agent_uuid) ?? textValue(record.target_agent_uuid) ?? textValue(handoff.target_agent_uuid) ?? textValue(handoff.to_agent_uuid),
    node: textValue(request.node_uuid) ?? textValue(handoff.node_id),
    phase: textValue(record.phase) ?? textValue(handoff.phase),
    summary: textValue(request.summary) ?? textValue(record.summary) ?? textValue(handoff.summary),
  };
}

/**
 * @param {Overlay|undefined} overlay
 * @param {string} nodeId
 * @param {string} [agentId]
 * @returns {SurfaceDetail[]}
 */
function handoffDetails(overlay, nodeId, agentId) {
  return details(listValue(overlay?.handoffs).map((entry, index) => {
    const fields = handoffFields(recordValue(entry));
    if (fields.node !== nodeId && fields.from !== agentId && fields.to !== agentId) return null;
    const parts = [
      fields.from ?? 'unknown source',
      '->',
      fields.to ?? 'unknown target',
      fields.node === undefined ? '' : `on ${fields.node}`,
      fields.phase === undefined ? '' : `(${fields.phase})`,
      fields.summary === undefined ? '' : fields.summary,
    ].filter(Boolean);
    return detail(`Handoff ${fields.id ?? index + 1}`, parts.join(' '));
  }));
}

/**
 * @param {ViewDescriptor} view
 * @param {string|null} changeId
 * @param {Snapshot|undefined} snapshot
 * @param {Overlay|undefined} overlay
 * @returns {Surface}
 */
function buildNodesSurface(view, changeId, snapshot, overlay) {
  const result = surface(view.id, view.scope, changeId, view.kind, view.label);
  if (!snapshot) return missingSurface(result, 'The task-graph snapshot has not been loaded.');
  const rows = snapshot.nodes.map((node) => {
    const facts = overlay?.nodes[node.id];
    const command = facts ? nodeCommand(facts) : undefined;
    const decision = facts?.decision_tree;
    return {
      id: node.id,
      title: node.title,
      subtitle: `${node.kind} ${node.id}`,
      status: facts?.state,
      badges: [
        facts?.state === undefined ? badge('Lifecycle', 'not observed') : badge('Lifecycle', facts.state, stateTone(facts.state)),
        ...(facts?.attempt === undefined ? [] : [badge('Attempt', facts.attempt)]),
        ...commandBadges(command),
      ],
      details: details([
        detail('Lifecycle state', facts?.state),
        detail('Attempt', facts?.attempt),
        detail('Wait reason', facts?.waitReason ?? facts?.wait_reason),
        detail('Acceptance gate', facts?.acceptance_gate),
        detail('Deterministic receipt', facts?.deterministic_receipt),
        detail('Assignment', facts?.assignment),
        detail('Admission block', facts?.admissionBlock),
        detail('Evidence', facts?.evidence),
        detail('Command observed at', command?.observed_at),
        detail('Decision tree', decision?.tree_id),
        ...(overlay && facts === undefined ? [detail('Runtime facts', 'not observed for this node')] : []),
        ...handoffDetails(overlay, node.id),
      ]),
      relations: decision?.tree_id === undefined ? [] : [relation('decision_tree_reference', node.id, decision.tree_id, decision.current_question)],
    };
  });
  return {
    ...result,
    rows,
    missing: snapshot.nodes.length === 0 ? 'The task-graph snapshot contains no nodes.' : null,
    notes: overlay === undefined
      ? ['No runtime overlay is configured; lifecycle and command facts are not observed.']
      : [`Runtime overlay on base revision ${overlay.baseRevision}, produced at ${overlay.producedAt}. Lifecycle and command results are separate facts.`],
  };
}

/**
 * @param {ViewDescriptor} view
 * @param {string|null} changeId
 * @param {Overlay|undefined} overlay
 * @param {'agents'|'worktrees'|'groups'|'decisions'|'terminals'} kind
 * @returns {Surface}
 */
function overlaySurface(view, changeId, overlay, kind) {
  const result = surface(view.id, view.scope, changeId, kind, view.label);
  if (!overlay) return missingSurface(result, 'No runtime overlay is configured.');
  return result;
}

/**
 * @param {ViewDescriptor} view
 * @param {string|null} changeId
 * @param {Overlay|undefined} overlay
 * @returns {Surface}
 */
function buildAgentsSurface(view, changeId, overlay) {
  const result = overlaySurface(view, changeId, overlay, 'agents');
  if (overlay === undefined) return result;
  const agents = listValue(overlay.agents).map(recordValue);
  const rows = agents.map((agent) => {
    const agentId = entityText(agent, 'agent_uuid') ?? 'unknown-agent';
    const parent = entityText(agent, 'parent_agent_uuid');
    const worktree = entityText(agent, 'worktree_uuid');
    const terminals = listValue(agent.terminal_ids).map(formatValue).filter((entry) => entry !== undefined);
    const singleTerminal = entityText(agent, 'terminal_id');
    const queue = listValue(agent.node_queue).map((item) => formatValue(recordValue(item).node_uuid ?? item)).filter((entry) => entry !== undefined);
    return {
      id: agentId,
      title: entityText(agent, 'display_name') ?? entityText(agent, 'handle') ?? agentId,
      subtitle: entityText(agent, 'handle') ?? agentId,
      status: entityText(agent, 'state'),
      badges: [
        entityText(agent, 'state') === undefined ? badge('State', 'not observed') : badge('State', entityText(agent, 'state'), stateTone(entityText(agent, 'state') ?? '')),
        parent === undefined ? badge('Parent', 'root') : badge('Parent', parent),
      ],
      details: details([
        detail('Agent', agentId),
        detail('Parent agent', parent),
        detail('Worktree', worktree),
        detail('Node queue', queue),
        detail('Terminals', terminals.length > 0 ? terminals : singleTerminal),
        ...handoffDetails(overlay, '', agentId),
      ]),
      relations: [
        ...(parent === undefined ? [] : [relation('parent_agent', agentId, parent)]),
        ...(worktree === undefined ? [] : [relation('worktree_binding', agentId, worktree)]),
        ...(terminals.length > 0
          ? terminals.map((terminal) => relation('terminal_binding', agentId, terminal))
          : singleTerminal === undefined ? [] : [relation('terminal_binding', agentId, singleTerminal)]),
      ],
    };
  });
  return {
    ...result,
    rows,
    missing: rows.length === 0 ? 'No agent runtime entities were observed in the overlay.' : null,
    notes: ['Agent parent edges use parent_agent_uuid; Group membership is shown only in the Groups view. Handoff records are association metadata.'],
  };
}

/**
 * @param {RuntimeEntity} worktree
 * @returns {string[]}
 */
function worktreeGates(worktree) {
  const preflight = recordValue(worktree.preflight);
  return listValue(preflight.gates).map((gate, index) => {
    if (typeof gate === 'string') return gate;
    const entry = recordValue(gate);
    const name = textValue(entry.name) ?? textValue(entry.gate) ?? `gate-${index + 1}`;
    const state = textValue(entry.status) ?? textValue(entry.result) ?? textValue(entry.state);
    const detailText = textValue(entry.detail) ?? textValue(entry.message);
    return [name, state, detailText].filter(Boolean).join(': ');
  });
}

/**
 * @param {ViewDescriptor} view
 * @param {string|null} changeId
 * @param {Overlay|undefined} overlay
 * @returns {Surface}
 */
function buildWorktreesSurface(view, changeId, overlay) {
  const result = overlaySurface(view, changeId, overlay, 'worktrees');
  if (overlay === undefined) return result;
  const worktrees = listValue(overlay.worktrees).map(recordValue);
  const rows = worktrees.map((worktree) => {
    const worktreeId = entityText(worktree, 'worktree_uuid') ?? 'unknown-worktree';
    const activeAgents = listValue(worktree.active_agents).map(formatValue).filter((entry) => entry !== undefined);
    const retention = listValue(worktree.retention_intents).map(formatValue).filter((entry) => entry !== undefined);
    const gates = worktreeGates(worktree);
    return {
      id: worktreeId,
      title: entityText(worktree, 'branch') ?? worktreeId,
      subtitle: entityText(worktree, 'repo_id') ?? worktreeId,
      status: gates.length === 0 ? undefined : gates.some((gate) => /fail|blocked|dirty/i.test(gate)) ? 'blocked' : 'observed',
      badges: [badge('Active agents', activeAgents.length), badge('Retention intents', retention.length), badge('Preflight gates', gates.length)],
      details: details([
        detail('Worktree', worktreeId),
        detail('Repository', entityText(worktree, 'repo_id')),
        detail('Branch', entityText(worktree, 'branch')),
        detail('Active agents', activeAgents),
        detail('Retention intents', retention),
        detail('Preflight gates', gates),
      ]),
      relations: activeAgents.map((agent) => relation('agent_binding', agent, worktreeId)),
    };
  });
  return {
    ...result,
    rows,
    missing: rows.length === 0 ? 'No worktree runtime entities were observed in the overlay.' : null,
    notes: ['Each active agent has a one-to-one worktree binding; preflight gate details are listed on the worktree card.'],
  };
}

/**
 * @param {ViewDescriptor} view
 * @param {string|null} changeId
 * @param {Overlay|undefined} overlay
 * @returns {Surface}
 */
function buildGroupsSurface(view, changeId, overlay) {
  const result = overlaySurface(view, changeId, overlay, 'groups');
  if (overlay === undefined) return result;
  const groups = listValue(overlay.groups).map(recordValue);
  const rows = groups.map((group) => {
    const groupId = entityText(group, 'group_uuid') ?? 'unknown-group';
    const owner = entityText(group, 'owner_agent_uuid');
    const members = listValue(group.member_agent_uuids).map(formatValue).filter((entry) => entry !== undefined);
    return {
      id: groupId,
      title: groupId,
      subtitle: entityText(group, 'mode') ?? groupId,
      status: entityText(group, 'state'),
      badges: [
        badge('Mode', entityText(group, 'mode') ?? 'not observed'),
        entityText(group, 'state') === undefined ? badge('State', 'not observed') : badge('State', entityText(group, 'state'), stateTone(entityText(group, 'state') ?? '')),
        badge('Members', members.length),
      ],
      details: details([
        detail('Group', groupId),
        detail('Owner agent', owner),
        detail('Members', members),
        detail('Acceptance gate', entityText(group, 'acceptance_gate')),
      ]),
      relations: [
        ...members.map((member) => relation('group_member', groupId, member)),
        ...(owner === undefined ? [] : [relation('group_owner', groupId, owner)]),
      ],
    };
  });
  return {
    ...result,
    rows,
    missing: rows.length === 0 ? 'No group runtime entities were observed in the overlay.' : null,
    notes: ['Group member edges are separate from Agent parent edges and are not merged into the organization tree.'],
  };
}

/**
 * @param {ViewDescriptor} view
 * @param {string|null} changeId
 * @param {Overlay|undefined} overlay
 * @returns {Surface}
 */
function buildDecisionsSurface(view, changeId, overlay) {
  const result = overlaySurface(view, changeId, overlay, 'decisions');
  if (overlay === undefined) return result;
  const references = new Map();
  for (const entry of listValue(overlay.decisionTrees).map(recordValue)) {
    const treeId = entityText(entry, 'tree_id');
    if (treeId !== undefined) references.set(treeId, { ...entry, ...(references.get(treeId) ?? {}) });
  }
  for (const [nodeId, facts] of Object.entries(overlay.nodes)) {
    const decision = facts.decision_tree;
    if (decision?.tree_id === undefined) continue;
    references.set(decision.tree_id, { ...(references.get(decision.tree_id) ?? {}), ...decision, node_uuid: decision.node_uuid ?? nodeId });
  }
  const rows = [...references.values()].map((reference) => {
    const treeId = entityText(reference, 'tree_id') ?? 'unknown-tree';
    const question = entityText(reference, 'current_question');
    const node = entityText(reference, 'node_uuid');
    const chosen = listValue(reference.chosen_path).map(textValue).filter((entry) => entry !== undefined);
    return {
      id: treeId,
      title: question === undefined ? treeId : question,
      subtitle: treeId,
      status: 'reference',
      badges: [badge('Tree', treeId), badge('Reference', 'read-only')],
      details: details([
        detail('Tree id', treeId),
        detail('Current question', question),
        detail('Chosen path', chosen),
        detail('Deadline', entityText(reference, 'deadline')),
        detail('Leaf action', entityText(reference, 'leaf_action')),
        detail('Node', node),
      ]),
      relations: node === undefined ? [] : [relation('decision_tree_reference', node, treeId)],
      referenceOnly: true,
    };
  });
  return {
    ...result,
    rows,
    missing: rows.length === 0 ? 'No DecisionTree references were observed in the overlay.' : null,
    notes: ['DecisionTree cards are references only; the viewer does not answer, advance, edit, or lay out the full question tree.'],
  };
}

/**
 * @param {ViewDescriptor} view
 * @param {string|null} changeId
 * @param {Overlay|undefined} overlay
 * @returns {Surface}
 */
function buildTerminalsSurface(view, changeId, overlay) {
  const result = overlaySurface(view, changeId, overlay, 'terminals');
  if (overlay === undefined) return result;
  const machines = listValue(overlay.machines).map(recordValue);
  const terminals = listValue(overlay.terminals).map(recordValue);
  const machineRows = machines.map((machine) => {
    const name = entityText(machine, 'machine_name') ?? 'unknown-machine';
    return {
      id: `machine:${name}`,
      title: name,
      subtitle: entityText(machine, 'summary'),
      badges: [badge('Entity', 'machine')],
      details: details([detail('Machine', name), detail('Summary', entityText(machine, 'summary'))]),
      relations: [],
    };
  });
  const terminalRows = terminals.map((terminal) => {
    const terminalId = entityText(terminal, 'terminal_id') ?? 'unknown-terminal';
    const machine = entityText(terminal, 'machine_name');
    const alive = terminal.alive;
    const exitCode = terminal.exit_code;
    return {
      id: terminalId,
      title: terminalId,
      subtitle: machine ?? 'machine not observed',
      status: entityText(terminal, 'reason'),
      badges: [
        badge('Alive', typeof alive === 'boolean' ? (alive ? 'yes' : 'no') : 'not observed', alive === true ? 'good' : alive === false ? 'bad' : 'neutral'),
        badge('OSC 7501', entityText(terminal, 'osc7501') ?? 'not observed'),
      ],
      details: details([
        detail('Terminal', terminalId),
        detail('Machine', machine),
        detail('PID', numberValue(terminal.pid) ?? terminal.pid),
        detail('Exit code', typeof exitCode === 'number' ? exitCode : exitCode === null ? 'none' : undefined),
        detail('Signal', terminal.signal),
        detail('Reason', entityText(terminal, 'reason')),
        detail('OSC 7501', entityText(terminal, 'osc7501')),
      ]),
      relations: machine === undefined ? [] : [relation('terminal_machine', terminalId, machine)],
    };
  });
  const rows = [...machineRows, ...terminalRows];
  return {
    ...result,
    rows,
    missing: rows.length === 0 ? 'No terminal or machine entities were observed in the overlay.' : null,
    notes: ['Terminal screen contents stay in the terminal viewer; this view shows identity, status and machine ownership.'],
  };
}

/**
 * @param {RoleProfile} profile
 * @returns {RoleDraft}
 */
export function roleDraft(profile) {
  return { permission: profile.permission, skills: profile.skills.join(', '), body: profile.body };
}

/** @type {Record<string, PermissionTier>} */
export const ROLE_CEILINGS = {
  architect: 'planner',
  planner: 'planner',
  executor: 'worker',
  reviewer: 'reviewer',
  explorer: 'reviewer',
  verifier: 'worker',
  writer: 'worker',
  researcher: 'reviewer',
};

/**
 * @param {string} role
 * @returns {PermissionTier|undefined}
 */
export function roleCeiling(role) {
  return ROLE_CEILINGS[role];
}

/**
 * @param {RolesPayload} payload
 * @param {string} selectedRole
 * @param {RoleDraft|undefined} draft
 * @param {string|undefined} error
 * @param {string|undefined} status
 * @param {RoleProfile|undefined} profile
 * @returns {RoleEditor}
 */
export function buildRoleEditor(payload, selectedRole, draft, error, status, profile) {
  const summary = payload.roles.find((role) => role.role === selectedRole);
  return {
    payload,
    selectedRole,
    draft,
    path: profile?.path,
    exists: profile?.exists ?? summary?.exists ?? false,
    error,
    status,
  };
}

/**
 * @param {RoleDraft} draft
 * @returns {{permission: PermissionTier, skills: string, body: string}}
 */
export function roleSaveInput(draft) {
  const skills = draft.skills.split(/[,\n]/).map((entry) => entry.trim()).filter(Boolean).join(', ');
  return { permission: draft.permission, skills, body: draft.body };
}

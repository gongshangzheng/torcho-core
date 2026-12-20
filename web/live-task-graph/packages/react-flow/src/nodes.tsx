import { Handle, Position } from '@xyflow/react';
import type {
  AgentState,
  CoreNodeState,
  GraphDocument,
  GraphNode,
  GroupMode,
  SandboxEnforcementState,
  TaskState,
  WaitType,
} from '@live-task-graph/core';
import type { NodeSlotProps } from './types.js';

export const TASK_STATE_META: Record<TaskState, { glyph: string; label: string }> = {
  TODO: { glyph: '○', label: 'TODO' },
  DOING: { glyph: '▸', label: 'DOING' },
  WAITING: { glyph: '◷', label: 'WAITING' },
  DONE: { glyph: '✓', label: 'DONE' },
  CANCELLED: { glyph: '⊗', label: 'CANCELLED' },
  ABORTED: { glyph: '⊘', label: 'ABORTED' },
};

export const NODE_STATE_GLYPH: Record<CoreNodeState, string> = {
  pending: '○',
  ready: '◇',
  active: '◉',
  waiting: '◷',
  verifying: '◈',
  completed: '✓',
  failed: '✕',
  cancelled: '⊗',
};

export const AGENT_STATE_GLYPH: Record<AgentState, string> = {
  created: '○',
  ready: '◇',
  idle: '◌',
  active: '◉',
  retiring: '◷',
  retired: '▣',
  failed: '✕',
  quarantined: '⊘',
};

export const GROUP_MODE_LABEL: Record<GroupMode, string> = {
  hierarchical: 'hierarchical',
  claim_board: 'claim_board',
  best_of_n: 'best_of_n',
};

export function formatSandboxLabel(sandbox?: SandboxEnforcementState): string {
  if (!sandbox) return '—';
  if (sandbox.state === 'enforced') return `enforced (${sandbox.backend})`;
  if (sandbox.state === 'failed_closed') return `failed_closed: ${sandbox.reason}`;
  return 'disabled';
}

export const WAIT_META: Record<WaitType, { glyph: string; label: string }> = {
  needs_authority: { glyph: '◆', label: '需授权' },
  approval: { glyph: '◈', label: '等待审批' },
  resource: { glyph: '◇', label: '资源冲突' },
  write_conflict: { glyph: '◧', label: '写域冲突' },
  dependency: { glyph: '↳', label: '等待依赖' },
  none: { glyph: '·', label: '无等待' },
};

export const ROLE_GLYPH: Record<string, string> = {
  Manager: '⬢',
  Executor: '●',
  Verifier: '◆',
};

export function roleGlyph(node: GraphNode): { glyph: string; label: string } | null {
  const run = node.runtime;
  const roleKind = run?.roleKind ?? (node.roleHint ? node.roleHint : undefined);
  if (!roleKind) return null;
  const normalized = roleKind.toLowerCase();
  if (normalized === 'manager' || node.kind === 'change' || node.kind === 'scope') {
    if (run?.roleKind === 'Manager' || normalized === 'manager' || normalized === 'planner') {
      return { glyph: '⬢', label: 'M' };
    }
  }
  if (normalized === 'executor' || normalized === 'writer' || normalized === 'tester') {
    return { glyph: '●', label: 'E' };
  }
  if (normalized === 'verifier' || normalized === 'reviewer') {
    return { glyph: '◆', label: 'V' };
  }
  return { glyph: '◌', label: roleKind.slice(0, 1).toUpperCase() };
}

export function subtreeStats(document: GraphDocument, nodeId: string): { leaves: number; done: number } {
  const leaves: GraphNode[] = [];
  const walk = (id: string) => {
    for (const child of document.nodes.filter((item) => item.parentId === id)) {
      if (child.kind === 'leaf') leaves.push(child);
      walk(child.id);
    }
  };
  walk(nodeId);
  return { leaves: leaves.length, done: leaves.filter((leaf) => leaf.taskState === 'DONE').length };
}

export function nodeLabelId(node: Pick<GraphNode, 'id' | 'position'>): string {
  return node.position ?? node.id;
}

export function TaskNodeView({
  node,
  document,
  view,
  flags,
  onSelect,
  onToggleCollapse,
  onCopyCommand,
}: NodeSlotProps) {
  const displayId = nodeLabelId(node);
  const state = TASK_STATE_META[node.taskState];
  const runtime = node.runtime;
  const wait = node.wait;
  const waitMeta = wait && wait.type !== 'none' ? WAIT_META[wait.type] : null;
  const role = roleGlyph(node);
  const manager = document.managers.find((item) => item.id === (node.managerId ?? node.assignment?.managerId));
  const workspace = node.assignment?.workspace;
  const stats = flags.hasChildren ? subtreeStats(document, node.id) : null;
  const classes = [
    'ltg-node',
    `ltg-node--${node.kind}`,
    `ltg-node--view-${view}`,
    `ltg-state-${node.taskState.toLowerCase()}`,
    flags.selected ? 'is-selected' : '',
    flags.dimmed ? 'is-dimmed' : '',
    flags.focused ? 'is-focused' : '',
    flags.added ? 'is-added' : '',
    flags.changed ? 'is-changed' : '',
    flags.removed ? 'is-removed' : '',
    flags.critical ? 'is-critical' : '',
  ]
    .filter(Boolean)
    .join(' ');

  return (
    <div
      className={classes}
      role="treeitem"
      aria-selected={flags.selected}
      aria-expanded={flags.hasChildren ? !flags.collapsed : undefined}
      aria-level={1}
      tabIndex={flags.focused ? 0 : -1}
      data-node-id={node.id}
      data-position={displayId}
      data-testid={`node-${displayId}`}
      onClick={(event) => {
        event.stopPropagation();
        onSelect(node.id);
      }}
      onDoubleClick={(event) => {
        event.stopPropagation();
        onSelect(node.id);
      }}
    >
      <div className="ltg-node-bar" aria-hidden="true" />
      <div className="ltg-node-body">
        <div className="ltg-node-head">
          <span className="ltg-node-pos">{displayId}</span>
          <span className="ltg-node-title">{node.title}</span>
          {flags.hasChildren && (
            <button
              type="button"
              className="ltg-collapse"
              aria-label={`${flags.collapsed ? '展开' : '折叠'} ${displayId} 子树`}
              aria-expanded={!flags.collapsed}
              onClick={(event) => {
                event.stopPropagation();
                onToggleCollapse(node.id);
              }}
            >
              {flags.collapsed ? '▸' : '▾'}
            </button>
          )}
        </div>
        <div className="ltg-node-badges">
          <span className={`ltg-badge ltg-badge--task ltg-task-${node.taskState.toLowerCase()}`}>
            <span className="ltg-glyph" aria-hidden="true">{state.glyph}</span>
            {state.label}
          </span>
          {runtime && (
            <span className={`ltg-badge ltg-badge--run ltg-run-${runtime.state.toLowerCase()}`}>
              <span className="ltg-glyph" aria-hidden="true">{NODE_STATE_GLYPH[runtime.state] ?? '◇'}</span>
              {runtime.state}
            </span>
          )}
          {!runtime && node.kind === 'leaf' && (
            <span className="ltg-badge ltg-badge--run ltg-run-unassigned">
              <span className="ltg-glyph" aria-hidden="true">—</span>未分配
            </span>
          )}
          {role && (
            <span className="ltg-badge ltg-badge--role" title={runtime?.workRole ?? node.roleHint ?? undefined}>
              <span className="ltg-glyph" aria-hidden="true">{role.glyph}</span>
              {role.label}
            </span>
          )}
          {runtime?.groupMode && (
            <span className="ltg-badge ltg-badge--group">{GROUP_MODE_LABEL[runtime.groupMode]}</span>
          )}
          {runtime?.decisionId && (
            <span className="ltg-badge ltg-badge--decision">{runtime.decisionId}</span>
          )}
          {waitMeta && (
            <span className={`ltg-badge ltg-badge--wait ltg-wait-${wait?.type}`}>
              <span className="ltg-glyph" aria-hidden="true">{waitMeta.glyph}</span>
              {waitMeta.label}
            </span>
          )}
          {flags.wave !== undefined && view !== 'deps' && view !== 'execution' && (
            <span className="ltg-badge ltg-badge--wave">W{flags.wave}</span>
          )}
          {flags.critical && <span className="ltg-badge ltg-badge--cp">CP</span>}
          {flags.added && <span className="ltg-badge ltg-badge--added">新增</span>}
          {flags.changed && !flags.added && <span className="ltg-badge ltg-badge--changed">变化</span>}
          {stats && (
            <span className="ltg-badge ltg-badge--stats">{stats.done}/{stats.leaves} 叶子</span>
          )}
        </div>
        {view === 'execution' ? (
          <div className="ltg-node-lines">
            {manager && <span><b>M</b> {manager.name} · {manager.currentAction ?? '值守'}</span>}
            {runtime && (
              <span>
                {runtime.agent ?? '未分配 Agent'}
                {runtime.agentState ? ` (${runtime.agentState})` : ''}
                {workspace ? ` · ${workspace.name} (${workspace.branch})` : ''}
              </span>
            )}
            {runtime?.sandboxState && (
              <span className="ltg-line-muted">
                沙箱 {formatSandboxLabel(runtime.sandboxState)}
                {runtime.revocationEpoch !== undefined ? ` · epoch ${runtime.revocationEpoch}` : ''}
              </span>
            )}
            {runtime?.parentAgentUuid && (
              <span className="ltg-line-muted">父 Agent {runtime.parentAgentUuid}</span>
            )}
            {runtime?.currentAction && <span className="ltg-line-muted">{runtime.currentAction}</span>}
            {wait && wait.reason && <span className="ltg-line-wait">{wait.reason}</span>}
          </div>
        ) : view === 'deps' ? (
          <div className="ltg-node-lines">
            <span>
              上游：
              {node.dependsOn.length
                ? node.dependsOn
                    .map((dep) => {
                      const target = document.nodes.find((item) => item.id === dep);
                      return target ? nodeLabelId(target) : dep;
                    })
                    .join('、')
                : '无'}
            </span>
            {node.admission?.blocked && (
              <span className="ltg-line-wait">
                冲突：{node.admission.short ?? node.admission.kind}（持有 {node.admission.holders?.join('、') ?? '—'}）
              </span>
            )}
            {waitMeta && <span className="ltg-line-wait">{waitMeta.label}{wait?.reason ? ` · ${wait.reason}` : ''}</span>}
          </div>
        ) : (
          <div className="ltg-node-lines">
            <span className="ltg-line-muted">
              {node.domain ? `${node.domain} · ` : ''}
              {runtime?.currentAction ?? wait?.reason ?? node.goal ?? ''}
            </span>
          </div>
        )}
      </div>
      {wait?.command && onCopyCommand && (
        <button
          type="button"
          className="ltg-node-copy ltg-sr-only"
          onClick={(event) => {
            event.stopPropagation();
            onCopyCommand(wait.command as string);
          }}
        >
          复制命令
        </button>
      )}
      <Handle type="target" position={Position.Left} className="ltg-handle" isConnectable={false} />
      <Handle type="source" position={Position.Right} className="ltg-handle" isConnectable={false} />
    </div>
  );
}

export { TaskNodeView as TaskNode };

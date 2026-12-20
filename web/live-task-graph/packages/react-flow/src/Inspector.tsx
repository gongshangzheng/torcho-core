import { useState } from 'react';
import { effectiveWait } from '@live-task-graph/core';
import type { AgentRow, GraphDocument, GraphNode } from '@live-task-graph/core';
import type { InspectorSlotProps } from './types.js';
import {
  AGENT_STATE_GLYPH,
  GROUP_MODE_LABEL,
  NODE_STATE_GLYPH,
  TASK_STATE_META,
  WAIT_META,
  formatSandboxLabel,
  nodeLabelId,
  roleGlyph,
  subtreeStats,
} from './nodes.js';
import { OrgRenderer } from './orgRenderer.js';

export type InspectorTab = 'detail' | 'proposal' | 'design' | 'tasks';

function childrenOf(document: GraphDocument, id: string): GraphNode[] {
  return document.nodes.filter((node) => node.parentId === id);
}

function AgentTreeList({ agents }: { agents: AgentRow[] }) {
  if (!agents.length) return <p className="ltg-muted">暂无 Agent 状态记录。</p>;
  const byParent = new Map<string | null, AgentRow[]>();
  for (const agent of agents) {
    const parent = agent.parent_agent_uuid ?? null;
    const list = byParent.get(parent) ?? [];
    list.push(agent);
    byParent.set(parent, list);
  }
  const roots = byParent.get(null) ?? agents;

  const renderBranch = (agent: AgentRow, depth: number): React.ReactNode => {
    const kids = byParent.get(agent.agent_uuid) ?? [];
    return (
      <li key={agent.agent_uuid} style={{ marginLeft: depth * 12 }}>
        <span className="ltg-glyph" aria-hidden="true">{AGENT_STATE_GLYPH[agent.state] ?? '○'}</span>{' '}
        <b>{agent.display_name}</b> <span className="ltg-mono">{agent.state}</span>
        <span className="ltg-muted">
          {' '}· 沙箱 {formatSandboxLabel(agent.sandbox_state)} · epoch {agent.revocation_epoch} · {agent.window_mode}
        </span>
        {kids.length > 0 && (
          <ul className="ltg-agent-tree">{kids.map((child) => renderBranch(child, depth + 1))}</ul>
        )}
      </li>
    );
  };

  return <ul className="ltg-agent-tree">{roots.map((agent) => renderBranch(agent, 0))}</ul>;
}

function Overview({ document }: { document: GraphDocument; view?: string }) {
  const leaves = document.nodes.filter((node) => node.kind === 'leaf');
  const done = leaves.filter((node) => node.taskState === 'DONE').length;
  const attention = document.nodes.filter((node) => {
    const wait = node.wait?.type ?? 'none';
    return (
      wait === 'needs_authority' ||
      wait === 'approval' ||
      wait === 'resource' ||
      wait === 'write_conflict' ||
      (document.derived.readiness[node.id] ?? 'none') === 'blocked_write'
    );
  });
  const agents = document.agents ?? [];
  const groups = document.groups ?? [];
  const decisions = document.decisions ?? [];
  return (
    <div className="ltg-inspector-overview">
      <h2 className="ltg-inspector-title">{document.title}</h2>
      <p className="ltg-inspector-sub">
        {document.id} · {document.planVersion} · rev {document.stateRevision}
      </p>
      {document.cache && (
        <p className="ltg-muted ltg-mono" style={{ fontSize: 11 }}>
          OS 缓存：{document.cache.source} · {document.cache.sourceSha256.slice(0, 12)}
        </p>
      )}
      <div className="ltg-metrics">
        <div className="ltg-metric"><b>{document.nodes.length}</b><span>节点</span></div>
        <div className="ltg-metric"><b>{leaves.length}</b><span>叶子</span></div>
        <div className="ltg-metric"><b>{done}</b><span>已完成</span></div>
        <div className="ltg-metric"><b>{document.conflicts.length}</b><span>冲突</span></div>
      </div>
      {document.newlyReady?.length ? (
        <>
          <h3 className="ltg-section-title">新就绪 newlyReady</h3>
          <ul className="ltg-attention">
            {document.newlyReady.map((entry) => (
              <li key={entry.id}>
                <span className="ltg-mono">{entry.id}</span> {entry.title}
                {entry.wave !== undefined ? ` · W${entry.wave}` : ''}
              </li>
            ))}
          </ul>
        </>
      ) : null}
      {document.blockedDownstream?.length ? (
        <>
          <h3 className="ltg-section-title">下游阻塞 blockedDownstream</h3>
          <ul className="ltg-attention">
            {document.blockedDownstream.map((entry) => (
              <li key={entry.id}>
                <span className="ltg-mono">{entry.id}</span> {entry.title}
                {entry.reason ? ` · ${entry.reason}` : ''}
              </li>
            ))}
          </ul>
        </>
      ) : null}
      <h3 className="ltg-section-title">需要关注</h3>
      {attention.length === 0 ? (
        <p className="ltg-muted">当前没有等待授权、审批、资源或写域冲突的节点。</p>
      ) : (
        <ul className="ltg-attention">
          {attention.map((node) => (
            <li key={node.id}>
              <span className="ltg-mono">{nodeLabelId(node)}</span> {node.title}
              <span className="ltg-attention-wait">
                {WAIT_META[(node.wait?.type ?? 'none') as keyof typeof WAIT_META]?.label ?? '等待'}
              </span>
            </li>
          ))}
        </ul>
      )}
      <h3 className="ltg-section-title">Agent 父子树 · core_sm</h3>
      <AgentTreeList agents={agents} />
      {groups.length > 0 && (
        <>
          <h3 className="ltg-section-title">Group 协作域</h3>
          <ul className="ltg-manager-list">
            {groups.map((group) => (
              <li key={group.group_uuid}>
                <b className="ltg-mono">{group.group_uuid}</b> · {GROUP_MODE_LABEL[group.mode]} · {group.state}
                <span className="ltg-muted"> owner {group.owner_agent_uuid} · {group.member_agent_uuids.length} 成员</span>
              </li>
            ))}
          </ul>
        </>
      )}
      {decisions.length > 0 && (
        <>
          <h3 className="ltg-section-title">决策 Decision</h3>
          <ul className="ltg-manager-list">
            {decisions.map((decision) => (
              <li key={`${decision.key.owner_agent_uuid}:${decision.key.seq}`}>
                <b className="ltg-mono">{decision.short_id ?? `dec-${decision.key.seq}`}</b> · {decision.stage} · {decision.state.state}
                <span className="ltg-muted"> · node {decision.node_uuid} · {decision.claim_state.state}</span>
              </li>
            ))}
          </ul>
        </>
      )}
      <h3 className="ltg-section-title">最近事件</h3>
      <ul className="ltg-timeline-mini">
        {document.timeline.slice(0, 6).map((event, index) => (
          <li key={`${event.at}-${index}`}>
            <span className="ltg-time">{event.at}</span> {event.title}
            {event.detail && <span className="ltg-muted">{event.detail}</span>}
          </li>
        ))}
      </ul>
    </div>
  );
}

function NodeDetail({
  document,
  node,
  readonly,
  onSelect,
  onCopyCommand,
  onClose,
  onFocusPath,
}: InspectorSlotProps & { node: GraphNode }) {
  const displayId = nodeLabelId(node);
  const state = TASK_STATE_META[node.taskState];
  const runtime = node.runtime;
  const wait = effectiveWait(node, document.nodes);
  const manager = document.managers.find((item) => item.id === (node.managerId ?? node.assignment?.managerId));
  const children = childrenOf(document, node.id);
  const stats = node.kind !== 'leaf' ? subtreeStats(document, node.id) : null;
  const dependents = document.nodes.filter((item) => item.dependsOn.includes(node.id));
  const role = roleGlyph(node);
  const admission = node.admission?.blocked ? node.admission : null;
  const nodeDecisions = (document.decisions ?? []).filter(
    (decision) => decision.node_uuid === node.id || decision.node_uuid === runtime?.nodeUuid,
  );
  const group = runtime?.groupUuid
    ? (document.groups ?? []).find((item) => item.group_uuid === runtime.groupUuid)
    : undefined;

  return (
    <div className="ltg-node-detail" data-testid="node-detail">
      <div className="ltg-detail-head">
        <span className="ltg-detail-pos ltg-mono">{displayId}</span>
        <h2 className="ltg-inspector-title">{node.title}</h2>
        <button type="button" className="ltg-icon-btn" aria-label="关闭详情" onClick={onClose}>✕</button>
      </div>
      {node.parentId && (
        <button type="button" className="ltg-link-btn" onClick={() => onSelect(node.parentId as string)}>
          ↑ 父级 {(() => {
            const parent = document.nodes.find((item) => item.id === node.parentId);
            return parent ? nodeLabelId(parent) : node.parentId;
          })()}
        </button>
      )}
      <div className="ltg-state-grid">
        <div className="ltg-state-cell">
          <span className="ltg-state-label">任务状态 · OpenSpec</span>
          <span className={`ltg-badge ltg-badge--task ltg-task-${node.taskState.toLowerCase()}`}>
            <span className="ltg-glyph" aria-hidden="true">{state.glyph}</span>{state.label}
          </span>
          <span className="ltg-source">来源：{node.taskStateSource === 'openspec' ? '任务文档 tasks.org' : '派生规则'}</span>
        </div>
        <div className="ltg-state-cell">
          <span className="ltg-state-label">Node 状态 · core_sm</span>
          {runtime ? (
            <span className={`ltg-badge ltg-badge--run ltg-run-${runtime.state.toLowerCase()}`}>
              <span className="ltg-glyph" aria-hidden="true">{NODE_STATE_GLYPH[runtime.state] ?? '◇'}</span>{runtime.state}
            </span>
          ) : (
            <span className="ltg-badge ltg-badge--run ltg-run-unassigned">— 未分配</span>
          )}
          <span className="ltg-source">
            {runtime ? `来源：Node ${runtime.nodeUuid ?? runtime.runId} · attempt ${runtime.attempt}${runtime.revision !== undefined ? ` · rev ${runtime.revision}` : ''}` : '来源：core_store（无）'}
          </span>
        </div>
        <div className="ltg-state-cell">
          <span className="ltg-state-label">角色/权限档 · Torcho</span>
          <span className="ltg-badge ltg-badge--role">
            <span className="ltg-glyph" aria-hidden="true">{role?.glyph ?? '◌'}</span>
            {runtime?.roleKind ?? node.roleHint ?? '未声明'}
          </span>
          <span className="ltg-source">
            {runtime ? `work_role ${runtime.workRole ?? '—'} · 权限 ${runtime.permission ?? '—'}` : `role_hint ${node.roleHint ?? '—'}`}
          </span>
        </div>
      </div>

      {(node.goal || node.action) && (
        <section className="ltg-detail-section">
          <h3 className="ltg-section-title">目标与动作</h3>
          {node.goal && <p>{node.goal}</p>}
          {node.action && <p className="ltg-muted">{node.action}</p>}
        </section>
      )}

      {(wait.type !== 'none' || admission) && (
        <section className="ltg-detail-section">
          <h3 className="ltg-section-title">阻塞、等待与下一步</h3>
          {wait.type !== 'none' && (
            <div className="ltg-wait-box">
              <span className={`ltg-badge ltg-badge--wait ltg-wait-${wait.type}`}>
                <span className="ltg-glyph" aria-hidden="true">{WAIT_META[wait.type].glyph}</span>
                {WAIT_META[wait.type].label}
              </span>
              {wait.reason && <p>{wait.reason}</p>}
              {wait.wake && <p className="ltg-muted">唤醒条件：{wait.wake}</p>}
              {wait.nextAuto && <p className="ltg-muted">下一步自动动作：{wait.nextAuto}</p>}
              {wait.command && (
                <div className="ltg-command-row">
                  <code>{wait.command}</code>
                  {!readonly && (
                    <button type="button" className="ltg-btn" onClick={() => onCopyCommand(wait.command as string)}>
                      复制命令
                    </button>
                  )}
                </div>
              )}
            </div>
          )}
          {admission && (
            <p className="ltg-muted">
              准入阻塞：{admission.kind} {admission.short ? `(${admission.short})` : ''}
              {admission.detail ? ` · ${admission.detail}` : ''}
              {admission.holders?.length ? ` · 持有 ${admission.holders.join('、')}` : ''}
            </p>
          )}
        </section>
      )}

      {nodeDecisions.length > 0 && (
        <section className="ltg-detail-section">
          <h3 className="ltg-section-title">决策 · Decision</h3>
          <ul className="ltg-evidence-list">
            {nodeDecisions.map((decision) => (
              <li key={`${decision.key.owner_agent_uuid}:${decision.key.seq}`}>
                <b className="ltg-mono">{decision.short_id ?? `dec-${decision.key.seq}`}</b>{' '}
                <span>{decision.stage}</span> · <span>{decision.state.state}</span> ·{' '}
                <span>{decision.claim_state.state}</span>
                {decision.state.state === 'suspended_needs_authority' && (
                  <span className="ltg-line-wait"> · NeedsAuthority: {decision.state.reason}</span>
                )}
              </li>
            ))}
          </ul>
        </section>
      )}

      {children.length > 0 && (
        <section className="ltg-detail-section">
          <h3 className="ltg-section-title">子任务 {stats ? `（${stats.done}/${stats.leaves}）` : ''}</h3>
          <ul className="ltg-link-list">
            {children.map((child) => (
              <li key={child.id}>
                <button type="button" className="ltg-link-btn" onClick={() => onSelect(child.id)}>
                  <span className="ltg-mono">{nodeLabelId(child)}</span> {child.title}
                  <span className="ltg-muted"> · {child.taskState}</span>
                </button>
              </li>
            ))}
          </ul>
        </section>
      )}

      <section className="ltg-detail-section">
        <h3 className="ltg-section-title">依赖与被依赖</h3>
        {node.dependsOn.length === 0 && dependents.length === 0 && <p className="ltg-muted">没有依赖。</p>}
        {node.dependsOn.length > 0 && (
          <p>
            前置：
            {node.dependsOn.map((dep) => {
              const target = document.nodes.find((item) => item.id === dep);
              return (
                <button key={dep} type="button" className="ltg-link-btn ltg-inline" onClick={() => onSelect(dep)}>
                  {target ? nodeLabelId(target) : dep}
                </button>
              );
            })}
          </p>
        )}
        {dependents.length > 0 && (
          <p>
            下游：
            {dependents.map((dep) => (
              <button key={dep.id} type="button" className="ltg-link-btn ltg-inline" onClick={() => onSelect(dep.id)}>
                {nodeLabelId(dep)}
              </button>
            ))}
          </p>
        )}
      </section>

      <section className="ltg-detail-section">
        <h3 className="ltg-section-title">验收、证据与产物</h3>
        {node.acceptance.length === 0 && node.evidence.length === 0 && node.artifacts.length === 0 && (
          <p className="ltg-muted">没有验收条件与证据。</p>
        )}
        {node.acceptance.map((item) => (
          <div key={item.id} className="ltg-acceptance-row">
            <span className={`ltg-badge ltg-accept-${item.status}`}>{item.status}</span>
            <span>{item.text}</span>
            {item.command && <code>{item.command}</code>}
            {item.detail && <span className="ltg-muted">{item.detail}</span>}
          </div>
        ))}
        {node.evidence.length > 0 && (
          <ul className="ltg-evidence-list">
            {node.evidence.map((item) => (
              <li key={item.id}>
                <span className="ltg-time">{item.at}</span> <b>{item.label ?? item.kind}</b> {item.detail}
              </li>
            ))}
          </ul>
        )}
        {node.artifacts.length > 0 && (
          <ul className="ltg-artifact-list">
            {node.artifacts.map((artifact) => (
              <li key={artifact}><code>{artifact}</code></li>
            ))}
          </ul>
        )}
      </section>

      {runtime && (
        <section className="ltg-detail-section">
          <h3 className="ltg-section-title">Agent、沙箱与协作域</h3>
          <dl className="ltg-kv">
            {manager && (<><dt>Manager 范围</dt><dd>{manager.id} · {manager.name}</dd></>)}
            <dt>Agent / 状态</dt>
            <dd>{runtime.agent ?? '—'} · {runtime.agentState ?? '—'}{runtime.model ? ` · ${runtime.model}` : ''}</dd>
            <dt>父 Agent</dt>
            <dd className="ltg-mono">{runtime.parentAgentUuid ?? 'root'}</dd>
            <dt>OS 沙箱</dt>
            <dd className="ltg-mono">{formatSandboxLabel(runtime.sandboxState)}</dd>
            <dt>撤销代际 epoch</dt>
            <dd>{runtime.revocationEpoch ?? 0}</dd>
            <dt>终端 / 窗口</dt>
            <dd className="ltg-mono">{runtime.terminal ?? '—'} · {runtime.windowMode ?? runtime.panel ?? 'visible'}</dd>
            {group && (
              <>
                <dt>Group 协作域</dt>
                <dd>{group.group_uuid} · {GROUP_MODE_LABEL[group.mode]} · {group.state}</dd>
              </>
            )}
            {runtime.acceptanceGate && (
              <>
                <dt>验收门</dt>
                <dd><code>{runtime.acceptanceGate}</code></dd>
              </>
            )}
            {runtime.codeWriters?.length ? (
              <>
                <dt>写入者 code_writers</dt>
                <dd className="ltg-mono">{runtime.codeWriters.join('、')}</dd>
              </>
            ) : null}
            {runtime.deterministicReceipt && (
              <>
                <dt>确定性回执</dt>
                <dd className="ltg-mono">{runtime.deterministicReceipt}</dd>
              </>
            )}
            <dt>报告处置</dt>
            <dd>{runtime.reportStatus ?? '—'}{runtime.reportLocation ? ` · ${runtime.reportLocation}` : ''}</dd>
          </dl>
        </section>
      )}

      <section className="ltg-detail-section">
        <h3 className="ltg-section-title">写域与工作树</h3>
        <dl className="ltg-kv">
          <dt>写域 :FILES:</dt>
          <dd>{node.files.length ? node.files.map((file) => <code key={file}>{file}</code>) : '未声明'}</dd>
          <dt>资源 :RESOURCES:</dt>
          <dd>{node.resources.length ? node.resources.map((res) => <code key={res}>{res}</code>) : '未声明'}</dd>
          {node.assignment?.workspace && (
            <>
              <dt>工作树</dt>
              <dd>{node.assignment.workspace.name} · {node.assignment.workspace.branch} · {node.assignment.workspace.pathPublic} · {node.assignment.workspace.status}</dd>
            </>
          )}
        </dl>
      </section>

      <section className="ltg-detail-section">
        <h3 className="ltg-section-title">历史事件</h3>
        {runtime?.history.length ? (
          <ol className="ltg-history">
            {runtime.history.map((event, index) => (
              <li key={`${event.at}-${index}`} className={index === runtime.history.length - 1 ? 'is-current' : ''}>
                <span className="ltg-time">{event.at}</span> <b>{event.state ?? event.event}</b> {event.detail}
              </li>
            ))}
          </ol>
        ) : (
          <p className="ltg-muted">{manager?.history ? '范围节点没有独立 Node 事件。' : '没有事件记录。'}</p>
        )}
      </section>

      <section className="ltg-detail-section ltg-actions">
        <h3 className="ltg-section-title">操作与只读声明</h3>
        <div className="ltg-action-row">
          <button type="button" className="ltg-btn" onClick={() => onFocusPath(node.id)}>聚焦路径</button>
          {!readonly && (
            <button
              type="button"
              className="ltg-btn"
              onClick={() => {
                const text = `${location.origin}${location.pathname}?view=plan&node=${encodeURIComponent(node.id)}`;
                void navigator.clipboard?.writeText(text).catch(() => undefined);
                onCopyCommand(text);
              }}
            >
              复制节点链接
            </button>
          )}
        </div>
        <p className="ltg-muted">修改任务请通过 OpenSpec 命令；修改运行状态请通过 Torcho 命令与 core_store CAS。图界面只读，由独立本地只读桥接服务供给。</p>
      </section>
    </div>
  );
}

export function DefaultInspector({
  document,
  node,
  view,
  readonly,
  onSelect,
  onClose,
  onCopyCommand,
  onFocusPath,
}: InspectorSlotProps) {
  const [tab, setTab] = useState<InspectorTab>('detail');
  const artifacts = document.artifacts;

  return (
    <div className="ltg-inspector-shell">
      <div className="ltg-inspector-tabs" role="tablist" aria-label="右侧栏文档">
        <button
          type="button"
          role="tab"
          className="ltg-tab"
          aria-selected={tab === 'detail'}
          data-testid="inspector-tab-detail"
          onClick={() => setTab('detail')}
        >
          详情
        </button>
        <button
          type="button"
          role="tab"
          className="ltg-tab"
          aria-selected={tab === 'proposal'}
          data-testid="inspector-tab-proposal"
          onClick={() => setTab('proposal')}
        >
          Proposal
        </button>
        <button
          type="button"
          role="tab"
          className="ltg-tab"
          aria-selected={tab === 'design'}
          data-testid="inspector-tab-design"
          onClick={() => setTab('design')}
        >
          Design
        </button>
        <button
          type="button"
          role="tab"
          className="ltg-tab"
          aria-selected={tab === 'tasks'}
          data-testid="inspector-tab-tasks"
          onClick={() => setTab('tasks')}
        >
          Tasks
        </button>
      </div>
      <div className="ltg-inspector-body">
        {tab === 'detail' &&
          (node ? (
            <NodeDetail
              document={document}
              node={node}
              view={view}
              readonly={readonly}
              onClose={onClose}
              onSelect={onSelect}
              onCopyCommand={onCopyCommand}
              onFocusPath={onFocusPath}
            />
          ) : (
            <Overview document={document} view={view} />
          ))}
        {tab === 'proposal' && (
          <div data-testid="inspector-doc-proposal">
            <OrgRenderer
              source={artifacts?.proposalOrg ?? ''}
              emptyText="当前快照未包含 proposal.org 内容。"
            />
          </div>
        )}
        {tab === 'design' && (
          <div data-testid="inspector-doc-design">
            <OrgRenderer
              source={artifacts?.designOrg ?? ''}
              emptyText="当前快照未包含 design.org 内容。"
            />
          </div>
        )}
        {tab === 'tasks' && (
          <div data-testid="inspector-doc-tasks">
            <OrgRenderer
              source={artifacts?.tasksOrg ?? ''}
              emptyText="当前快照未包含 tasks.org 内容。"
            />
          </div>
        )}
      </div>
    </div>
  );
}

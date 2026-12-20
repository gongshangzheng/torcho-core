import { effectiveWait } from '@live-task-graph/core';
import type { GraphDocument, GraphNode } from '@live-task-graph/core';
import type { InspectorSlotProps } from './types.js';
import { RUN_STATE_GLYPH, TASK_STATE_META, WAIT_META, roleGlyph, subtreeStats } from './nodes.js';

function childrenOf(document: GraphDocument, id: string): GraphNode[] {
  return document.nodes.filter((node) => node.parentId === id);
}

function Overview({ document }: { document: GraphDocument; view?: string }) {
  const leaves = document.nodes.filter((node) => node.kind === 'leaf');
  const done = leaves.filter((node) => node.taskState === 'DONE').length;
  const attention = document.nodes.filter((node) => {
    const wait = node.wait?.type ?? 'none';
    return (
      wait === 'approval' ||
      wait === 'resource' ||
      wait === 'write_conflict' ||
      (document.derived.readiness[node.id] ?? 'none') === 'blocked_write'
    );
  });
  return (
    <div className="ltg-inspector-overview">
      <h2 className="ltg-inspector-title">{document.title}</h2>
      <p className="ltg-inspector-sub">
        {document.id} · {document.planVersion} · rev {document.stateRevision}
      </p>
      <div className="ltg-metrics">
        <div className="ltg-metric"><b>{document.nodes.length}</b><span>节点</span></div>
        <div className="ltg-metric"><b>{leaves.length}</b><span>叶子</span></div>
        <div className="ltg-metric"><b>{done}</b><span>已完成</span></div>
        <div className="ltg-metric"><b>{document.conflicts.length}</b><span>冲突</span></div>
      </div>
      <h3 className="ltg-section-title">需要关注</h3>
      {attention.length === 0 ? (
        <p className="ltg-muted">当前没有等待人工、资源或写域冲突的节点。</p>
      ) : (
        <ul className="ltg-attention">
          {attention.map((node) => (
            <li key={node.id}>
              <span className="ltg-mono">{node.position}</span> {node.title}
              <span className="ltg-attention-wait">
                {WAIT_META[(node.wait?.type ?? 'none') as keyof typeof WAIT_META]?.label ?? '等待'}
              </span>
            </li>
          ))}
        </ul>
      )}
      <h3 className="ltg-section-title">Manager 范围</h3>
      {document.managers.length === 0 ? (
        <p className="ltg-muted">没有 Manager 绑定。</p>
      ) : (
        <ul className="ltg-manager-list">
          {document.managers.map((manager) => (
            <li key={manager.id}>
              <b>⬢ {manager.id}</b> {manager.name} · {manager.currentAction ?? manager.state}
              <span className="ltg-muted">范围 {manager.scope.join('、')}</span>
            </li>
          ))}
        </ul>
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

function NodeDetail({ document, node, readonly, onSelect, onCopyCommand, onClose, onFocusPath }: InspectorSlotProps & { node: GraphNode }) {
  const state = TASK_STATE_META[node.taskState];
  const runtime = node.runtime;
  const wait = effectiveWait(node, document.nodes);
  const manager = document.managers.find((item) => item.id === (node.managerId ?? node.assignment?.managerId));
  const children = childrenOf(document, node.id);
  const stats = node.kind !== 'leaf' ? subtreeStats(document, node.id) : null;
  const dependents = document.nodes.filter((item) => item.dependsOn.includes(node.id));
  const role = roleGlyph(node);
  const admission = node.admission?.blocked ? node.admission : null;

  return (
    <div className="ltg-node-detail" data-testid="node-detail">
      <div className="ltg-detail-head">
        <span className="ltg-detail-pos ltg-mono">{node.position}</span>
        <h2 className="ltg-inspector-title">{node.title}</h2>
        <button type="button" className="ltg-icon-btn" aria-label="关闭详情" onClick={onClose}>✕</button>
      </div>
      {node.parentId && (
        <button type="button" className="ltg-link-btn" onClick={() => onSelect(node.parentId as string)}>
          ↑ 父级 {document.nodes.find((item) => item.id === node.parentId)?.position ?? node.parentId}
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
          <span className="ltg-state-label">运行/分配 · Torcho</span>
          {runtime ? (
            <span className={`ltg-badge ltg-badge--run ltg-run-${runtime.state.toLowerCase()}`}>
              <span className="ltg-glyph" aria-hidden="true">{RUN_STATE_GLYPH[runtime.state] ?? '◇'}</span>{runtime.state}
            </span>
          ) : (
            <span className="ltg-badge ltg-badge--run ltg-run-unassigned">— 未分配</span>
          )}
          <span className="ltg-source">
            {runtime ? `来源：Run ${runtime.runId} · attempt ${runtime.attempt}` : '来源：Run 记录（无）'}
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

      {children.length > 0 && (
        <section className="ltg-detail-section">
          <h3 className="ltg-section-title">子任务 {stats ? `（${stats.done}/${stats.leaves}）` : ''}</h3>
          <ul className="ltg-link-list">
            {children.map((child) => (
              <li key={child.id}>
                <button type="button" className="ltg-link-btn" onClick={() => onSelect(child.id)}>
                  <span className="ltg-mono">{child.position}</span> {child.title}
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
            {node.dependsOn.map((dep) => (
              <button key={dep} type="button" className="ltg-link-btn ltg-inline" onClick={() => onSelect(dep)}>
                {document.nodes.find((item) => item.id === dep)?.position ?? dep}
              </button>
            ))}
          </p>
        )}
        {dependents.length > 0 && (
          <p>
            下游：
            {dependents.map((dep) => (
              <button key={dep.id} type="button" className="ltg-link-btn ltg-inline" onClick={() => onSelect(dep.id)}>
                {dep.position}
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
          <h3 className="ltg-section-title">当前分配、运行、会话</h3>
          <dl className="ltg-kv">
            {manager && (<><dt>Manager 范围</dt><dd>{manager.id} · {manager.name}</dd></>)}
            <dt>Agent / 模型</dt><dd>{runtime.agent ?? '—'} · {runtime.model ?? '—'}</dd>
            <dt>终端 / 会话</dt><dd className="ltg-mono">{runtime.terminal ?? '—'} · {runtime.session ?? '—'}</dd>
            <dt>生命周期</dt><dd>{runtime.survival ?? '—'} · {runtime.reclaimPolicy ?? '—'} · panel {runtime.panel ?? '—'}</dd>
            <dt>报告处置</dt><dd>{runtime.reportStatus ?? '—'}{runtime.reportLocation ? ` · ${runtime.reportLocation}` : ''}</dd>
            {runtime.park && (<><dt>停放原因</dt><dd>{runtime.park.cause} · {runtime.park.detail ?? runtime.park.since ?? ''}</dd></>)}
          </dl>
        </section>
      )}

      <section className="ltg-detail-section">
        <h3 className="ltg-section-title">写域、工作树与租约</h3>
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
          {node.assignment?.lease && (
            <>
              <dt>租约</dt>
              <dd>{node.assignment.lease.id} · gen {node.assignment.lease.generation} · {node.assignment.lease.mode} · {node.assignment.lease.verification}{node.assignment.lease.expiresAt ? ` · ${node.assignment.lease.expiresAt}` : ''}</dd>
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
          <p className="ltg-muted">{manager?.history ? '范围节点没有独立 Run 事件。' : '没有事件记录。'}</p>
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
        <p className="ltg-muted">修改任务请通过 OpenSpec 命令；修改运行状态请通过 Torcho 命令、预览与 CAS。图界面只读。</p>
      </section>
    </div>
  );
}

export function DefaultInspector({ document, node, view, readonly, onSelect, onClose, onCopyCommand, onFocusPath }: InspectorSlotProps) {
  if (!node) return <Overview document={document} view={view} />;
  return (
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
  );
}

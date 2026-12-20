import { useMemo, useState } from 'react';
import type {
  CoreNodeState,
  GraphDocument,
  GroupMode,
  NodeFilterState,
  ReplayFrame,
  ReplayOp,
  TaskState,
  ViewId,
  WaitType,
} from '@live-task-graph/core';
import type { ReplayDockSlotProps } from './types.js';
import { WAIT_META } from './nodes.js';

const TASK_STATES: TaskState[] = ['TODO', 'DOING', 'WAITING', 'DONE', 'CANCELLED', 'ABORTED'];
const ROLE_KINDS = ['Manager', 'Executor', 'Verifier'];
const CORE_NODE_STATES: CoreNodeState[] = ['pending', 'ready', 'active', 'waiting', 'verifying', 'completed', 'failed', 'cancelled'];
const GROUP_MODES: GroupMode[] = ['hierarchical', 'claim_board', 'best_of_n'];
const WAIT_TYPES: (WaitType | 'none')[] = ['needs_authority', 'approval', 'resource', 'write_conflict', 'dependency', 'none'];

type FilterGroup = {
  key: keyof NodeFilterState;
  label: string;
  options: { value: string; label: string }[];
};

function uniq(values: (string | undefined | null)[]): string[] {
  return [...new Set(values.filter((value): value is string => !!value))];
}

export function buildFilterGroups(document: GraphDocument): FilterGroup[] {
  const domains = uniq(document.nodes.map((node) => node.domain));
  const managers = uniq([
    ...document.managers.map((manager) => manager.id),
    ...document.nodes.map((node) => node.managerId),
  ]);
  const usedNodeStates = uniq(document.nodes.map((node) => node.runtime?.state));
  const usedGroupModes = uniq([
    ...(document.groups ?? []).map((group) => group.mode),
    ...document.nodes.map((node) => node.runtime?.groupMode ?? node.assignment?.groupMode),
  ]);
  const groups: FilterGroup[] = [
    { key: 'taskStates', label: '任务状态 · OpenSpec', options: TASK_STATES.map((value) => ({ value, label: value })) },
    {
      key: 'nodeStates',
      label: 'Node 状态 · core_sm',
      options: (usedNodeStates.length ? CORE_NODE_STATES.filter((state) => usedNodeStates.includes(state)) : CORE_NODE_STATES).map((value) => ({
        value,
        label: value,
      })),
    },
    {
      key: 'groupModes',
      label: 'Group 模式',
      options: (usedGroupModes.length ? GROUP_MODES.filter((mode) => usedGroupModes.includes(mode)) : GROUP_MODES).map((value) => ({
        value,
        label: value,
      })),
    },
    { key: 'roleKinds', label: '角色', options: ROLE_KINDS.map((value) => ({ value, label: value })) },
    { key: 'managerIds', label: 'Manager', options: managers.map((value) => ({ value, label: value })) },
    { key: 'waitTypes', label: '等待类型', options: WAIT_TYPES.map((value) => ({ value, label: WAIT_META[value].label })) },
    { key: 'domains', label: '写域', options: domains.map((value) => ({ value, label: value })) },
  ];
  return groups.filter((group) => group.key === 'taskStates' || group.options.length > 0);
}

export function toggleFilterValue(
  filters: NodeFilterState,
  key: keyof NodeFilterState,
  value: string,
): NodeFilterState {
  const current = (filters[key] as string[] | undefined) ?? [];
  const next = current.includes(value) ? current.filter((item) => item !== value) : [...current, value];
  const result: NodeFilterState = { ...filters };
  if (next.length) {
    (result as Record<string, unknown>)[key] = next;
  } else {
    delete (result as Record<string, unknown>)[key];
  }
  return result;
}

export function FilterPopover({
  document,
  filters,
  onChange,
  onClear,
  onClose,
}: {
  document: GraphDocument;
  filters: NodeFilterState;
  onChange: (filters: NodeFilterState) => void;
  onClear: () => void;
  onClose: () => void;
}) {
  const groups = useMemo(() => buildFilterGroups(document), [document]);
  return (
    <div className="ltg-popover" role="dialog" aria-label="筛选条件" data-testid="filter-popover">
      <div className="ltg-detail-head">
        <h3 className="ltg-inspector-title" style={{ fontSize: 13 }}>筛选</h3>
        <button type="button" className="ltg-icon-btn" aria-label="关闭筛选" onClick={onClose}>✕</button>
      </div>
      {groups.map((group) => {
        const selected = ((filters[group.key] as string[] | undefined) ?? []) as string[];
        return (
          <div className="ltg-filter-group" key={group.key}>
            <h4>{group.label}</h4>
            <div className="ltg-filter-options">
              {group.options.map((option) => (
                <button
                  key={option.value}
                  type="button"
                  className="ltg-chip"
                  aria-pressed={selected.includes(option.value)}
                  onClick={() => onChange(toggleFilterValue(filters, group.key, option.value))}
                >
                  {option.label}
                </button>
              ))}
            </div>
          </div>
        );
      })}
      <button type="button" className="ltg-btn" onClick={onClear}>清除全部筛选</button>
    </div>
  );
}

export function ReplayDock({
  frames,
  state,
  ops,
  onPlayPause,
  onStep,
  onJump,
  onSpeed,
  onRestart,
  onAutoFit,
}: ReplayDockSlotProps) {
  if (!frames.length) return null;
  const frame = frames[state.index] ?? frames[0];
  if (!frame) return null;
  const atEnd = state.index >= frames.length - 1;
  return (
    <div className="ltg-replay-dock" role="group" aria-label="回放控制" data-testid="replay-dock">
      <button type="button" className="ltg-icon-btn" aria-label="从头重播" title="从头重播 (R)" onClick={onRestart}>⟲</button>
      <button type="button" className="ltg-icon-btn" aria-label="上一帧" onClick={() => onStep(-1)} disabled={state.index === 0}>◀</button>
      <button
        type="button"
        className="ltg-icon-btn"
        aria-label={state.playing ? '暂停' : '播放'}
        aria-pressed={state.playing}
        title="播放/暂停 (Space)"
        onClick={onPlayPause}
      >
        {state.playing ? '❚❚' : '▶'}
      </button>
      <button type="button" className="ltg-icon-btn" aria-label="下一帧" onClick={() => onStep(1)} disabled={atEnd}>▶</button>
      <div className="ltg-replay-progress" aria-hidden="true">
        {frames.map((item, index) => (
          <button
            key={item.id}
            type="button"
            tabIndex={-1}
            className={`ltg-replay-pip ${index === state.index ? 'is-current' : index < state.index ? 'is-done' : ''}`}
            onClick={() => onJump(index)}
          />
        ))}
      </div>
      <span className="ltg-replay-frame" data-testid="replay-frame-label">
        {state.index + 1}/{frames.length} · {frame.label} · {frame.version}
      </span>
      <button type="button" className="ltg-icon-btn" aria-label="切换回放速度" title="切换速度" onClick={onSpeed}>
        {state.speedMs / 1000}s
      </button>
      <button
        type="button"
        className="ltg-icon-btn"
        aria-label="自动适应"
        aria-pressed={state.autoFit}
        title="自动适应"
        onClick={onAutoFit}
      >
        适应
      </button>
      <span className="ltg-replay-frame" data-testid="replay-ops-count">{ops.length} 项变化</span>
    </div>
  );
}

const EVOLUTION_TABS = [
  { id: 'changes', label: '当前帧变更' },
  { id: 'timeline', label: '时间线' },
  { id: 'diff', label: '计划 Diff' },
  { id: 'versions', label: '版本与迁移' },
  { id: 'evidence', label: '证据链' },
] as const;

type EvolutionTab = (typeof EVOLUTION_TABS)[number]['id'];

export function EvolutionPanel({
  document,
  frames,
  frameIndex,
  ops,
  onSelectNode,
}: {
  document: GraphDocument;
  frames: ReplayFrame[];
  frameIndex: number;
  ops: ReplayOp[];
  onSelectNode: (id: string) => void;
}) {
  const [tab, setTab] = useState<EvolutionTab>('changes');
  const frame = frames[frameIndex];
  const nodeLabel = (id: string) => {
    const node = document.nodes.find((item) => item.id === id);
    return node ? `${node.position ?? node.id} ${node.title}` : id;
  };
  return (
    <div className="ltg-evolution-panel" data-testid="evolution-panel">
      <div className="ltg-evolution-tabs" role="tablist" aria-label="演进详情">
        {EVOLUTION_TABS.map((item) => (
          <button
            key={item.id}
            type="button"
            role="tab"
            className="ltg-tab"
            aria-selected={tab === item.id}
            onClick={() => setTab(item.id)}
          >
            {item.label}
          </button>
        ))}
        <span className="ltg-statusbar-spacer" />
        {frame && <span className="ltg-mono ltg-muted">{frame.time} · {frame.note}</span>}
      </div>
      <div className="ltg-evolution-body">
        {tab === 'changes' && (
          <>
            <h4>{frame ? `${frame.label} · ${frame.version}` : '当前帧'}</h4>
            <ul className="ltg-op-list" data-testid="replay-ops">
              {ops.length === 0 && <li>本帧没有差异。</li>}
              {ops.map((op, index) => (
                <li key={`${op.kind}-${op.nodeId ?? index}`} className={`ltg-op-${op.kind}`}>{op.message}</li>
              ))}
            </ul>
          </>
        )}
        {tab === 'timeline' && (
          <ul className="ltg-timeline-list">
            {document.timeline.length === 0 && <li className="ltg-muted">没有事件记录。</li>}
            {document.timeline.map((event, index) => (
              <li key={`${event.at}-${index}`}>
                <button type="button" onClick={() => event.node && onSelectNode(event.node)}>
                  <span className="ltg-time">{event.at}</span>
                  <span>
                    <b>{event.title}</b>
                    {event.detail ? ` · ${event.detail}` : ''}
                    {event.node ? ` · ${nodeLabel(event.node)}` : ''}
                  </span>
                </button>
              </li>
            ))}
          </ul>
        )}
        {tab === 'diff' && (
          <div data-testid="plan-diff">
            {document.planDiff ? (
              <>
                <p className="ltg-muted">
                  {document.planDiff.from} → {document.planDiff.to} · {document.planDiff.source}
                  {document.planDiff.validator ? ` · ${document.planDiff.validator}` : ''} · +
                  {document.planDiff.stats.added} ~{document.planDiff.stats.changed} 依赖 {document.planDiff.stats.deps}
                </p>
                {document.planDiff.rows.map((row) => (
                  <div className="ltg-diff-row" key={`${row.kind}-${row.position}`}>
                    <b>{row.position}</b>
                    <div className="ltg-diff-lines">
                      <span>{row.title} · {row.kind}</span>
                      {row.lines.map((line, index) => (
                        <code key={index}>{line.sign ?? ''} {line.n} {line.field ? `${line.field}: ` : ''}{line.val ?? line.text ?? ''}</code>
                      ))}
                    </div>
                  </div>
                ))}
              </>
            ) : (
              <p className="ltg-muted">此读取模型没有计划 Diff。</p>
            )}
          </div>
        )}
        {tab === 'versions' && (
          <div>
            <table className="ltg-versions">
              <thead>
                <tr><th>版本</th><th>时间</th><th>任务模型</th><th>变更</th><th>节点</th></tr>
              </thead>
              <tbody>
                {document.versions.map((version) => (
                  <tr key={version.version}>
                    <td>{version.version}{version.current ? ' · 当前' : ''}</td>
                    <td>{version.time}</td>
                    <td>{version.taskModel}</td>
                    <td>{version.summary}{version.author ? ` · ${version.author}` : ''}</td>
                    <td>{version.nodes}</td>
                  </tr>
                ))}
              </tbody>
            </table>
            {document.migration && (
              <p className="ltg-muted">
                迁移 {document.migration.from} → {document.migration.to} · {document.migration.at} · {document.migration.mapping} ·
                检查：{document.migration.checks.join('、')}
              </p>
            )}
          </div>
        )}
        {tab === 'evidence' && (
          <div>
            {document.evidenceChains.length === 0 && <p className="ltg-muted">没有证据链记录。</p>}
            {document.evidenceChains.map((chain) => (
              <div key={chain.nodeId} className="ltg-detail-section" style={{ marginTop: 6 }}>
                <h4>{nodeLabel(chain.nodeId)}</h4>
                <ol className="ltg-history">
                  {chain.records.map((record) => (
                    <li key={record.id}>
                      <span className="ltg-time">{record.at}</span> <b>{record.label ?? record.kind}</b> {record.status} {record.detail ?? ''}
                    </li>
                  ))}
                </ol>
              </div>
            ))}
          </div>
        )}
      </div>
    </div>
  );
}

export function StatusBar({
  document,
  view,
  pinnedCount,
  readonly,
  frameLabel,
  onShowHelp,
}: {
  document: GraphDocument;
  view: ViewId;
  pinnedCount: number;
  readonly: boolean;
  frameLabel?: string;
  onShowHelp: () => void;
}) {
  return (
    <footer className="ltg-statusbar" role="status">
      <span>rev <b>{document.stateRevision}</b></span>
      <span>计划 <b>{document.planVersion}</b></span>
      {frameLabel && <span>回放 <b>{frameLabel}</b></span>}
      <span>来源 <b>{document.source.adapter}</b></span>
      {document.source.validator && <span>校验 <b>{document.source.validator}</b></span>}
      <span>视图 <b>{view}</b></span>
      <span>固定坐标 <b>{pinnedCount}</b></span>
      <span className="ltg-statusbar-spacer" />
      {(document.redacted || document.redaction.enabled) && <span>已脱敏 · 只读</span>}
      {readonly && <span>只读快照</span>}
      <button type="button" className="ltg-icon-btn" aria-label="说明与快捷键" onClick={onShowHelp}>? 快捷键</button>
    </footer>
  );
}

export function HelpDialog({ onClose }: { onClose: () => void }) {
  const shortcuts: [string, string][] = [
    ['1 – 5', '切换任务树 / 波次 / 依赖阻塞 / 执行态势 / 演进时间线'],
    ['/', '聚焦搜索框；Enter 选中首个匹配节点'],
    ['↑ / ↓', '在当前视图的节点间移动焦点'],
    ['← / →', '折叠或展开子树；跳转到父节点或首个可见子节点'],
    ['Enter / Space', '打开聚焦节点的详情'],
    ['F', '切换所选节点的路径聚焦'],
    ['P', '暂停或恢复实时跟随'],
    ['T', '切换深色 / 浅色主题'],
    ['Esc', '关闭弹层或清除选择'],
    ['?', '打开或关闭本说明'],
    ['拖动节点', '固定当前视图中该节点的坐标，不改变任务依赖或状态'],
    ['演进视图 Space / R', '播放或暂停回放 / 从头重播并重置演进布局'],
  ];
  return (
    <div className="ltg-modal-backdrop" role="dialog" aria-modal="true" aria-label="快捷键说明" onClick={onClose}>
      <div className="ltg-modal" onClick={(event) => event.stopPropagation()}>
        <h2>操作与快捷键</h2>
        <p className="ltg-muted">
          图是派生只读视图：修改任务请走 OpenSpec 命令，修改运行状态请走 Torcho 命令、预览与 CAS。拖动只固定当前视图坐标。
        </p>
        <div className="ltg-shortcut-grid">
          {shortcuts.map(([key, label]) => (
            <div key={key} style={{ display: 'contents' }}>
              <span><kbd>{key}</kbd></span>
              <span>{label}</span>
            </div>
          ))}
        </div>
        <div className="ltg-legend" style={{ marginTop: 12 }}>
          <span><i />父子范围</span>
          <span><i className="ltg-legend-dep" />依赖（琥珀未满足 / 青已满足）</span>
          <span><i className="ltg-legend-conflict" />! 写域或资源冲突</span>
        </div>
        <div style={{ marginTop: 14, textAlign: 'right' }}>
          <button type="button" className="ltg-btn ltg-btn--primary" onClick={onClose}>关闭</button>
        </div>
      </div>
    </div>
  );
}

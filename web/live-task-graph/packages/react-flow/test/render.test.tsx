import { cleanup, fireEvent, render, screen, within } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { LiveTaskGraph, StateMachineGraphView } from '../src/index.js';
import type { LiveTaskGraphRef } from '../src/index.js';
import { act, createRef } from 'react';
import { makeDocument, makeReplayFrames } from './fixture.js';

afterEach(cleanup);

function renderGraph(props: Partial<Parameters<typeof LiveTaskGraph>[0]> = {}) {
  const callbacks = {
    onSelectNode: vi.fn(),
    onViewChange: vi.fn(),
    onShare: vi.fn(),
    onCopyCommand: vi.fn(),
    onLayoutChange: vi.fn(),
  };
  const ref = createRef<LiveTaskGraphRef>();
  const view = render(<LiveTaskGraph ref={ref} graph={makeDocument()} callbacks={callbacks} {...props} />);
  return { view, callbacks, ref };
}

describe('FSM symbol details', () => {
  it('joins edge symbols to full spec sections and warns about missing symbols', async () => {
    const graph = { nodes: [{ id: 'A', label: 'A', line: 1 }, { id: 'B', label: 'B', line: 2 }], edges: [{ id: 'edge', from: 'A', to: 'B', event: 'start', guard: 'allowed', effect: 'missing', line: 3 }], notes: [] };
    const specs = [{ capability: 'core', path: 'tspec/specs/core/spec.org', content: '** Requirement: ~allowed~\nThe guard checks authority and returns E_DENIED.\n*** Scenario: Start\n- *WHEN* ~allowed~ is checked\n- *THEN* the action starts.' }];
    const { container } = render(<StateMachineGraphView graph={graph} specs={specs} />);
    expect(screen.queryByText(/E_DENIED/)).toBeNull();
    const edge = await screen.findByLabelText(/start/);
    fireEvent.mouseEnter(edge);
    expect(screen.getByText(/E_DENIED/)).toBeTruthy();
    expect(screen.getByText(/未在 spec.org 中找到对应条目.*missing/)).toBeTruthy();
    expect(container.textContent).toContain('tspec/specs/core/spec.org:1');
    fireEvent.mouseLeave(edge);
    fireEvent.click(edge);
    expect(screen.getByText(/E_DENIED/)).toBeTruthy();
  });

  it('selects FSMs and matches whole symbols in change specs before main specs', async () => {
    const graph = { nodes: [{ id: 'A', label: 'A', line: 1 }, { id: 'B', label: 'B', line: 2 }], edges: [{ id: 'edge', from: 'A', to: 'B', event: 'start', guard: 'can.run', effect: 'save', line: 3 }], notes: [] };
    const other = { ...graph, edges: [{ ...graph.edges[0]!, id: 'other', event: 'finish' }] };
    const specs = [
      { capability: 'core', path: 'tspec/specs/core/spec.org', content: '** Requirement: can.run\nMain definition' },
      { capability: 'core', path: 'tspec/changes/x/specs/core/spec.org', content: '** Requirement: can.run\nChange E_DENIED\n*** Scenario: Denied\n- *WHEN* checked\n- *THEN* rejected\n** Requirement: Other\nThe `save` effect follows start. canXrun should not match.' },
    ];
    render(<StateMachineGraphView graphs={[{ name: 'first', graph }, { name: 'second', graph: other, mode: 'delta' }]} specs={specs} />);
    const edge = await screen.findByLabelText(/start/);
    fireEvent.click(edge);
    const details = screen.getByTestId('fsm-symbol-details');
    expect(details.textContent).toContain('Change E_DENIED');
    expect(details.textContent).toContain('*THEN* rejected');
    expect(details.textContent).toContain('`save` effect');
    expect(details.textContent).not.toContain('Main definition');
    fireEvent.change(screen.getByLabelText('状态机'), { target: { value: 'second' } });
    expect(screen.queryByTestId('fsm-symbol-details')).toBeNull();
    expect(await screen.findByLabelText(/finish/)).toBeTruthy();
  });
});

describe('LiveTaskGraph rendering', () => {
  it('renders the 3-graph mode switcher, five task view tabs, toolbar, status bar and graph nodes', () => {
    const { view } = renderGraph();
    expect(screen.getByTestId('live-task-graph').dataset.graphMode).toBe('tasks');
    expect(screen.getByTestId('graph-mode-spec')).toBeTruthy();
    expect(screen.getByTestId('graph-mode-model')).toBeTruthy();
    expect(screen.getByTestId('graph-mode-tasks')).toBeTruthy();
    expect(screen.getByTestId('live-task-graph').dataset.view).toBe('plan');
    for (const viewId of ['plan', 'waves', 'deps', 'execution', 'evolution']) {
      expect(screen.getByTestId(`view-tab-${viewId}`)).toBeTruthy();
    }
    expect(screen.getByTestId('graph-title').textContent).toBe('Graph View');
    expect(view.container.querySelector('[data-testid="node-1.1"]')).toBeTruthy();
    expect(view.container.querySelector('[data-testid="node-2.1"]')).toBeTruthy();
    expect(screen.getByTestId('inspector').textContent).toContain('Agent 父子树');
    expect(screen.getAllByText(/rev/).length).toBeGreaterThan(0);
  });

  it('switches main canvas between Spec, model.mmd and Tasks graphs', () => {
    renderGraph();
    fireEvent.click(screen.getByTestId('graph-mode-spec'));
    expect(screen.getByTestId('live-task-graph').dataset.graphMode).toBe('spec');
    expect(screen.getByTestId('spec-graph-view')).toBeTruthy();
    expect(screen.getByText('Three core entities')).toBeTruthy();

    fireEvent.click(screen.getByTestId('graph-mode-model'));
    expect(screen.getByTestId('live-task-graph').dataset.graphMode).toBe('model');
    expect(screen.getByTestId('model-graph-view')).toBeTruthy();
    expect(screen.getByText('Pending')).toBeTruthy();

    fireEvent.click(screen.getByTestId('graph-mode-tasks'));
    expect(screen.getByTestId('live-task-graph').dataset.graphMode).toBe('tasks');
    expect(screen.getByTestId('node-1.1')).toBeTruthy();
  });

  it('renders Proposal, Design and Tasks Org documents in Inspector tabs using orga', () => {
    renderGraph();
    fireEvent.click(screen.getByTestId('inspector-tab-proposal'));
    const proposal = screen.getByTestId('inspector-doc-proposal');
    expect(proposal.textContent).toContain('Alignment Proposal');
    expect(proposal.querySelector('code')?.textContent).toBe('core_sm');
    expect(proposal.querySelector('strong')?.textContent).toBe('OpenSpec');

    fireEvent.click(screen.getByTestId('inspector-tab-design'));
    const design = screen.getByTestId('inspector-doc-design');
    expect(design.querySelector('table')).toBeTruthy();
    expect(design.textContent).toContain('readonly-local');

    fireEvent.click(screen.getByTestId('inspector-tab-tasks'));
    const tasks = screen.getByTestId('inspector-doc-tasks');
    expect(tasks.textContent).toContain('Implement view switcher');
    expect(tasks.textContent).toContain('TODO');
  });

  it('switches views via tabs and number keys while keeping selection and showing view specific chrome', () => {
    const { view, callbacks } = renderGraph({ view: 'plan' });
    expect(() => fireEvent.click(screen.getByTestId('view-tab-waves'))).not.toThrow();
    expect(callbacks.onViewChange).toHaveBeenLastCalledWith('waves');

    const { view: innerView } = renderGraph();
    fireEvent.keyDown(window, { key: '2' });
    expect(innerView.container.querySelector('[data-testid="live-task-graph"]')?.getAttribute('data-view')).toBe('waves');
    expect(innerView.container.querySelector('[data-testid="wave-headers"]')).toBeTruthy();

    fireEvent.keyDown(window, { key: '3' });
    expect(innerView.container.querySelector('[data-testid="live-task-graph"]')?.getAttribute('data-view')).toBe('deps');
    expect(innerView.container.querySelector('[data-testid="node-change"]')).toBeNull();
    expect(innerView.container.querySelector('[data-testid="node-1.1"]')).toBeTruthy();

    fireEvent.keyDown(window, { key: '4' });
    expect(innerView.container.querySelector('[data-testid="live-task-graph"]')?.getAttribute('data-view')).toBe('execution');
    fireEvent.keyDown(window, { key: '5' });
    expect(innerView.container.querySelector('[data-testid="live-task-graph"]')?.getAttribute('data-view')).toBe('evolution');
    expect(view.container.querySelector('[data-testid="view-tab-plan"]')?.getAttribute('aria-selected')).toBe('true');
  });

  it('opens node detail on click with core_sm Node/Agent/Sandbox/Decision facts and closes with Escape', () => {
    const { callbacks } = renderGraph();
    fireEvent.click(screen.getByTestId('node-1.2'));
    expect(callbacks.onSelectNode).toHaveBeenLastCalledWith('1.2');
    const detail = screen.getByTestId('node-detail');
    expect(detail.textContent).toContain('任务状态 · OpenSpec');
    expect(detail.textContent).toContain('Node 状态 · core_sm');
    expect(detail.textContent).toContain('waiting');
    expect(detail.textContent).toContain('需授权');
    expect(detail.textContent).toContain('dec-1');
    expect(detail.textContent).toContain('failed_closed: profile_error');
    expect(detail.textContent).toContain('ag-root');
    expect(detail.textContent).toContain('独立本地只读桥接服务');
    fireEvent.keyDown(window, { key: 'Escape' });
    expect(callbacks.onSelectNode).toHaveBeenLastCalledWith(null);
    expect(screen.queryByTestId('node-detail')).toBeNull();
  });

  it('hides command copy and share entry points in readonly mode', () => {
    const { callbacks } = renderGraph({ readonly: true, selectedNodeId: '1.2' });
    expect(screen.queryByText('复制命令')).toBeNull();
    expect(screen.queryByText('复制节点链接')).toBeNull();
    expect(screen.queryByLabelText('分享导出')).toBeNull();
    expect(screen.getByTestId('node-detail').textContent).toContain('图界面只读');
    expect(callbacks.onShare).not.toHaveBeenCalled();
  });

  it('filters by search, keeps ancestors as context, and shows the no-match state with clear action', () => {
    const { view } = renderGraph();
    const input = screen.getByTestId('search-input') as HTMLInputElement;
    fireEvent.change(input, { target: { value: 'dec-1' } });
    const matched = view.container.querySelector('[data-testid="node-1.2"]') as HTMLElement;
    expect(matched.className).not.toContain('is-dimmed');
    const other = view.container.querySelector('[data-testid="node-1.1"]') as HTMLElement;
    expect(other.className).toContain('is-dimmed');

    fireEvent.change(input, { target: { value: '不存在的节点关键字' } });
    expect(screen.getByTestId('no-match-state')).toBeTruthy();
    fireEvent.click(screen.getByText('清除条件'));
    expect(screen.queryByTestId('no-match-state')).toBeNull();
    expect((screen.getByTestId('search-input') as HTMLInputElement).value).toBe('');
  });

  it('opens the filter popover and applies cross-group filters including groupModes', () => {
    const { view } = renderGraph();
    fireEvent.click(screen.getByLabelText('筛选'));
    const popover = screen.getByTestId('filter-popover');
    fireEvent.click(within(popover).getByText('claim_board'));
    const matched = view.container.querySelector('[data-testid="node-1.1"]') as HTMLElement;
    expect(matched.className).not.toContain('is-dimmed');
    const other = view.container.querySelector('[data-testid="node-2.1"]') as HTMLElement;
    expect(other.className).toContain('is-dimmed');
  });

  it('toggles theme, help dialog and focus path via keyboard', () => {
    const { view } = renderGraph({ selectedNodeId: '1.2' });
    const root = view.container.querySelector('[data-testid="live-task-graph"]') as HTMLElement;
    expect(root.dataset.ltgTheme).toBe('dark');
    fireEvent.keyDown(window, { key: 't' });
    expect(root.dataset.ltgTheme).toBe('light');
    fireEvent.keyDown(window, { key: '?' });
    const dialog = screen.getByRole('dialog', { name: '快捷键说明' });
    expect(dialog.textContent).toContain('1 – 5');
    fireEvent.keyDown(window, { key: 'Escape' });
    expect(screen.queryByRole('dialog', { name: '快捷键说明' })).toBeNull();
    expect(screen.getByTestId('node-detail')).toBeTruthy();
    fireEvent.keyDown(window, { key: 'f' });
    const ancestor = view.container.querySelector('[data-testid="node-CHG"]') as HTMLElement;
    expect(ancestor.className).not.toContain('is-dimmed');
    const unrelated = view.container.querySelector('[data-testid="node-2.1"]') as HTMLElement;
    expect(unrelated.className).toContain('is-dimmed');
  });

  it('renders replay dock and evolution panel, plays and pauses frames', () => {
    const frames = makeReplayFrames();
    const { ref, view } = renderGraph({ view: 'evolution', replayFrames: frames });
    expect(screen.getByTestId('replay-dock')).toBeTruthy();
    expect(screen.getByTestId('replay-frame-label').textContent).toContain('1/2');
    expect(screen.getByTestId('evolution-panel')).toBeTruthy();
    expect(screen.getByTestId('replay-ops').textContent).toContain('初始帧');
    expect(view.container.querySelector('[data-testid="node-1.2"]')).toBeNull();

    expect(ref.current).toBeTruthy();
    act(() => ref.current?.jumpToFrame(1));
    expect(screen.getByTestId('replay-frame-label').textContent).toContain('2/2');
    expect(view.container.querySelector('[data-testid="node-1.2"]')).toBeTruthy();
    expect(screen.getByTestId('replay-ops').textContent).toContain('新增');

    fireEvent.click(screen.getByText('计划 Diff'));
    expect(screen.getByTestId('plan-diff').textContent).toContain('没有计划 Diff');
    fireEvent.click(screen.getByText('版本与迁移'));
    expect(screen.getByText('初始拆分')).toBeTruthy();
    fireEvent.click(screen.getByText('证据链'));
    expect(screen.getAllByText(/验收通过/).length).toBeGreaterThan(0);
  });

  it('renders loading, empty, error, and readonly snapshot states', () => {
    const { view: loading } = renderGraph({ loading: true });
    expect(screen.getByTestId('loading-state')).toBeTruthy();
    cleanup();
    const emptyDoc = { ...makeDocument(), nodes: [], edges: [], conflicts: [], managers: [], timeline: [], versions: [], evidenceChains: [] };
    renderGraph({ graph: emptyDoc });
    expect(screen.getByTestId('empty-state')).toBeTruthy();
    cleanup();
    const retry = vi.fn();
    renderGraph({ error: { kind: 'legacy_format_refused', message: 'runs.json is refused', hint: 'migrate to core-state.json' }, onRetry: retry });
    expect(screen.getByTestId('error-state').textContent).toContain('legacy_format_refused');
    fireEvent.click(screen.getByText('重试'));
    expect(retry).toHaveBeenCalledOnce();
    expect(loading).toBeTruthy();
  });

  it('resets the current view layout via ref without touching other views', () => {
    const { ref } = renderGraph();
    act(() => {
      const plan = ref.current?.getLayout('plan');
      if (!plan) throw new Error('missing plan layout');
      ref.current?.setLayout('waves', { ...plan, view: 'waves', pinned: new Set(['1.1']), coords: { ...plan.coords, '1.1': { x: 999, y: 555 } } });
    });
    act(() => ref.current?.resetLayout('waves'));
    const waves = ref.current?.getLayout('waves');
    expect(waves?.coords['1.1']).not.toEqual({ x: 999, y: 555, depth: 2 });
    const plan = ref.current?.getLayout('plan');
    expect(plan?.coords['1.1']).toBeDefined();
    expect(waves?.pinned instanceof Set && waves.pinned.size === 0).toBe(true);
  });

  it('supports custom slots for node, toolbar, inspector, minimap and replay dock', () => {
    const frames = makeReplayFrames();
    renderGraph({
      view: 'evolution',
      replayFrames: frames,
      slots: {
        node: ({ node, flags }) => <div data-testid={`custom-node-${node.position ?? node.id}`}>{flags.selected ? 'selected' : 'idle'}</div>,
        toolbar: () => <div data-testid="custom-toolbar">custom toolbar</div>,
        inspector: () => <div data-testid="custom-inspector">custom inspector</div>,
        minimap: () => <div data-testid="custom-minimap">map</div>,
        replayDock: ({ state }) => <div data-testid="custom-dock">{state.index}</div>,
      },
    });
    expect(screen.getByTestId('custom-toolbar')).toBeTruthy();
    expect(screen.getByTestId('custom-inspector')).toBeTruthy();
    expect(screen.getByTestId('custom-dock').textContent).toBe('0');
    expect(screen.getByTestId('custom-node-CHG')).toBeTruthy();
    expect(screen.getByTestId('custom-minimap')).toBeTruthy();
  });
});

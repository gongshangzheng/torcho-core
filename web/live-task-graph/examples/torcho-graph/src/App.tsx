import { useCallback, useMemo, useRef, useState } from 'react';
import { LiveTaskGraph } from '@live-task-graph/react-flow';
import type { LiveTaskGraphRef } from '@live-task-graph/react-flow';
import {
  buildEmbedSnippet,
  buildSharePayload,
  buildShareUrl,
  redactDocument,
} from '@live-task-graph/core';
import type { GraphAdapter, GraphDelta, GraphDocument, ReplayFrame, ViewId } from '@live-task-graph/core';
import { createMemoryTransport, createTorchoAdapter } from '@live-task-graph/adapter-torcho';
import type { MemoryTransport, TorchoGraphSnapshot } from '@live-task-graph/adapter-torcho';
import { baseDocument, createEmptyDocument, replayFrames } from './fixture.js';
import rawSnapshot from '../fixtures/graph-snapshot.json';

type DemoState = 'live' | 'loading' | 'empty' | 'error';
type LiveScriptStep = { label: string; delta: GraphDelta };

const initialView = (): ViewId => {
  const param = new URLSearchParams(window.location.search).get('view');
  return param === 'plan' || param === 'waves' || param === 'deps' || param === 'execution' || param === 'evolution'
    ? param
    : 'plan';
};

const initialSelected = (): string | null => new URLSearchParams(window.location.search).get('node');

const LIVE_SCRIPT: LiveScriptStep[] = [
  {
    label: '4.2 任务状态 TODO → DOING',
    delta: {
      seq: 129,
      stateRevision: 129,
      producedAt: '2026-12-17T16:50:01+08:00',
      type: 'task.state',
      change: baseDocument.id,
      nodeIds: ['4.2'],
      planVersion: 'v12',
      payload: { nodeId: '4.2', from: 'TODO', to: 'DOING', evidenceRef: 'ev-demo-1' },
    },
  },
  {
    label: '4.2 准入并进入 active',
    delta: {
      seq: 130,
      stateRevision: 130,
      producedAt: '2026-12-17T16:50:05+08:00',
      type: 'node.transitioned',
      change: baseDocument.id,
      nodeIds: ['4.2'],
      planVersion: 'v12',
      payload: {
        nodeUuid: 'n-demo-42',
        attempt: 1,
        revision: 2,
        from: 'ready',
        to: 'active',
        nodeId: '4.2',
        detail: '演示运行开始 · 终端 t42',
      },
    },
  },
  {
    label: '解除 2.2 的 shared-cargo 冲突',
    delta: {
      seq: 131,
      stateRevision: 131,
      producedAt: '2026-12-17T16:50:09+08:00',
      type: 'conflict.updated',
      change: baseDocument.id,
      nodeIds: ['2.2'],
      payload: { conflictId: 'conflict:2.2->2.1:resource', action: 'resolved' },
    },
  },
  {
    label: '2.2 准入阻塞解除',
    delta: {
      seq: 132,
      stateRevision: 132,
      producedAt: '2026-12-17T16:50:09+08:00',
      type: 'run.wait',
      change: baseDocument.id,
      nodeIds: ['2.2'],
      payload: {
        nodeId: '2.2',
        wait: { type: 'none', reason: '资源已释放，等待准入规划' },
        admission: null,
      },
    },
  },
  {
    label: '3.1 追加人工裁决证据',
    delta: {
      seq: 133,
      stateRevision: 133,
      producedAt: '2026-12-17T16:50:14+08:00',
      type: 'evidence.recorded',
      change: baseDocument.id,
      nodeIds: ['3.1'],
      payload: {
        nodeId: '3.1',
        evidence: {
          id: 'ev-demo-2',
          kind: 'decision',
          status: 'retry',
          label: '人工裁决：retry',
          detail: '协调者选择 retry 重新验证验收命令',
          by: 'coordinator',
        },
      },
    },
  },
  {
    label: '读取模型重建完成（graph.revision）',
    delta: {
      seq: 134,
      stateRevision: 134,
      producedAt: '2026-12-17T16:50:15+08:00',
      type: 'graph.revision',
      change: baseDocument.id,
      planVersion: 'v12',
      planSha: baseDocument.planSha,
      payload: { stateRevision: 134, planSha: baseDocument.planSha },
    },
  },
];

function ShareModal({ doc, onClose }: { doc: GraphDocument; onClose: () => void }) {
  const [redact, setRedact] = useState(true);
  const prepared = useMemo(() => (redact ? redactDocument(doc) : doc), [doc, redact]);
  const payload = useMemo(() => buildSharePayload(doc, { redact }), [doc, redact]);
  const url = useMemo(
    () => buildShareUrl('https://graph.example.invalid', { snapshotId: payload.snapshotId, redacted: payload.redacted }, { view: 'plan' }),
    [payload],
  );
  const embed = useMemo(() => buildEmbedSnippet(url), [url]);
  const [notice, setNotice] = useState<string | null>(null);
  const copy = (text: string, label: string) => {
    void navigator.clipboard?.writeText(text).catch(() => undefined);
    setNotice(`已复制${label}`);
    setTimeout(() => setNotice(null), 1800);
  };
  const download = () => {
    const blob = new Blob([JSON.stringify(payload, null, 2)], { type: 'application/json' });
    const href = URL.createObjectURL(blob);
    const anchor = document.createElement('a');
    anchor.href = href;
    anchor.download = `graph-snapshot-${payload.snapshotId}.json`;
    anchor.click();
    URL.revokeObjectURL(href);
  };
  return (
    <div className="demo-modal-backdrop" role="dialog" aria-modal="true" aria-label="只读分享快照" onClick={onClose}>
      <div className="demo-modal" onClick={(event) => event.stopPropagation()}>
        <h2>只读分享与脱敏导出</h2>
        <p className="demo-hint">
          快照 ID <code>{payload.snapshotId}</code> · checksum <code>{payload.checksum}</code> · 节点 {prepared.nodes.length} · 冲突 {prepared.conflicts.length}
        </p>
        <label className="demo-check">
          <input type="checkbox" checked={redact} onChange={(event) => setRedact(event.target.checked)} />
          启用脱敏（默认开启；关闭仅用于本机私有预览）
        </label>
        <div className="demo-field">
          <span>只读链接</span>
          <code data-testid="share-url">{payload.redacted ? url : url.replace('redact=1', 'redact=0')}</code>
          <button type="button" className="demo-btn" onClick={() => copy(url, '只读链接')}>复制链接</button>
        </div>
        <div className="demo-field">
          <span>iframe 嵌入</span>
          <code>{embed}</code>
          <button type="button" className="demo-btn" onClick={() => copy(embed, '嵌入代码')}>复制 iframe</button>
        </div>
        <pre className="demo-json" data-testid="share-json">{JSON.stringify(payload, null, 2).slice(0, 4000)}</pre>
        <p className="demo-hint" data-testid="share-checks">
          脱敏清单：{payload.redactionManifest.join(' / ') || '无'}
        </p>
        <div className="demo-modal-actions">
          {notice && <span role="status" className="demo-notice">{notice}</span>}
          <button type="button" className="demo-btn" onClick={download}>下载 JSON</button>
          <button type="button" className="demo-btn demo-btn--primary" onClick={onClose}>关闭</button>
        </div>
      </div>
    </div>
  );
}

export function App() {
  const graphRef = useRef<LiveTaskGraphRef>(null);
  const transportRef = useRef<MemoryTransport | null>(null);
  const [view, setView] = useState<ViewId>(initialView);
  const [selected, setSelected] = useState<string | null>(initialSelected);
  const [theme] = useState<'dark' | undefined>(undefined);
  const [demoState, setDemoState] = useState<DemoState>('live');
  const [liveEnabled, setLiveEnabled] = useState(false);
  const [adapter, setAdapter] = useState<GraphAdapter | undefined>(undefined);
  const [scriptIndex, setScriptIndex] = useState(0);
  const [autoEvents, setAutoEvents] = useState(false);
  const [liveLog, setLiveLog] = useState<string[]>([]);
  const [shareOpen, setShareOpen] = useState(false);
  const [readonlyPreview, setReadonlyPreview] = useState(false);
  const autoTimer = useRef<ReturnType<typeof setInterval> | null>(null);

  const emptyDocument = useMemo(() => createEmptyDocument(), []);
  const graph = useMemo(() => (demoState === 'empty' ? emptyDocument : baseDocument), [demoState, emptyDocument]);
  const frames: ReplayFrame[] = replayFrames;

  const pushNext = useCallback(() => {
    setScriptIndex((index) => {
      const step = LIVE_SCRIPT[index];
      if (!step || !transportRef.current) return index;
      transportRef.current.pushDelta(step.delta);
      setLiveLog((log) => [`#${step.delta.seq} ${step.label}`, ...log].slice(0, 6));
      return index + 1;
    });
  }, []);

  const enableLive = () => {
    if (liveEnabled) {
      if (autoTimer.current) clearInterval(autoTimer.current);
      setAutoEvents(false);
      transportRef.current?.closeAll();
      transportRef.current = null;
      setAdapter(undefined);
      setLiveEnabled(false);
      setLiveLog([]);
      setScriptIndex(0);
      return;
    }
    const transport = createMemoryTransport(JSON.parse(JSON.stringify(rawSnapshot)) as TorchoGraphSnapshot);
    transportRef.current = transport;
    const next = createTorchoAdapter({ transport });
    setAdapter(next);
    setLiveEnabled(true);
    setScriptIndex(0);
    setLiveLog(['已连接示例 SSE（内存传输，非生产后端）']);
  };

  const toggleAutoEvents = () => {
    if (autoTimer.current) {
      clearInterval(autoTimer.current);
      autoTimer.current = null;
      setAutoEvents(false);
      return;
    }
    setAutoEvents(true);
    autoTimer.current = setInterval(() => {
      setScriptIndex((index) => {
        const step = LIVE_SCRIPT[index];
        if (!step || !transportRef.current) return index;
        transportRef.current.pushDelta(step.delta);
        setLiveLog((log) => [`#${step.delta.seq} ${step.label}`, ...log].slice(0, 6));
        if (index + 1 >= LIVE_SCRIPT.length && autoTimer.current) {
          clearInterval(autoTimer.current);
          autoTimer.current = null;
          setAutoEvents(false);
        }
        return index + 1;
      });
    }, 2400);
  };

  const disconnect = () => {
    transportRef.current?.closeAll();
    setLiveLog((log) => ['模拟断线：closeAll()，等待退避重连', ...log].slice(0, 6));
  };

  return (
    <div className="demo-app">
      <div className="demo-bar" role="toolbar" aria-label="示例演示控制">
        <b>示例</b>
        <span className="demo-tag">torcho-graph-view · 浏览器内夹具（未连接生产 Torcho 后端）</span>
        <button type="button" className={`demo-btn ${liveEnabled ? 'is-on' : ''}`} onClick={enableLive} data-testid="toggle-live">
          {liveEnabled ? '关闭实时推演' : '开启实时推演（SSE 契约）'}
        </button>
        <button type="button" className="demo-btn" disabled={!liveEnabled || scriptIndex >= LIVE_SCRIPT.length} onClick={pushNext} data-testid="push-delta">
          触发下一条事件 {scriptIndex}/{LIVE_SCRIPT.length}
        </button>
        <button type="button" className="demo-btn" disabled={!liveEnabled} onClick={toggleAutoEvents}>
          {autoEvents ? '暂停自动推演' : '自动推演'}
        </button>
        <button type="button" className="demo-btn" disabled={!liveEnabled} onClick={disconnect} data-testid="simulate-disconnect">
          模拟断线
        </button>
        <span className="demo-sep" />
        <select value={demoState} onChange={(event) => setDemoState(event.target.value as DemoState)} aria-label="演示状态" className="demo-select">
          <option value="live">正常快照</option>
          <option value="loading">加载中</option>
          <option value="empty">空数据</option>
          <option value="error">服务错误</option>
        </select>
        <button type="button" className={`demo-btn ${readonlyPreview ? 'is-on' : ''}`} onClick={() => setReadonlyPreview((prev) => !prev)} data-testid="toggle-readonly">
          {readonlyPreview ? '退出只读预览' : '只读分享预览'}
        </button>
        <button type="button" className="demo-btn" onClick={() => setView('evolution')}>打开演进回放</button>
        <button type="button" className="demo-btn" onClick={() => graphRef.current?.resetLayout(view)}>重置当前布局</button>
        {liveLog.length > 0 && <span className="demo-log" data-testid="live-log">{liveLog[0]}</span>}
      </div>
      <div className="demo-graph">
        <LiveTaskGraph
          ref={graphRef}
          graph={graph}
          view={view}
          events={liveEnabled ? adapter : undefined}
          selectedNodeId={selected}
          readonly={readonlyPreview}
          theme={theme}
          replayFrames={frames}
          loading={demoState === 'loading'}
          error={
            demoState === 'error'
              ? {
                  kind: 'startup_reconcile_pending',
                  message: 'startup audit has not been reconciled',
                  hint: '运行 torcho doctor，核对未读表、git lock 与恢复屏障',
                }
              : null
          }
          onRetry={() => setDemoState('live')}
          callbacks={{
            onViewChange: (next) => setView(next),
            onSelectNode: (id) => setSelected(id),
            onShare: () => setShareOpen(true),
          }}
        />
      </div>
      {shareOpen && <ShareModal doc={redactDocument(baseDocument)} onClose={() => setShareOpen(false)} />}
    </div>
  );
}

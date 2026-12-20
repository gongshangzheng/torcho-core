import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createServer } from 'node:http';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { tmpdir, homedir } from 'node:os';
import { extname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const here = fileURLToPath(new URL('.', import.meta.url));
const repoRoot = resolve(here, '../..');
const distDir = join(repoRoot, 'examples/torcho-graph/dist');
const shotDir = process.env.LTG_SCREENSHOT_DIR ?? join(repoRoot, 'docs/screenshots');
const MIME = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.svg': 'image/svg+xml',
  '.png': 'image/png',
};

function findChrome() {
  if (process.env.CHROME_PATH && existsSync(process.env.CHROME_PATH)) return process.env.CHROME_PATH;
  const cache = join(homedir(), 'Library/Caches/ms-playwright');
  if (existsSync(cache)) {
    for (const entry of readdirSync(cache).sort().reverse()) {
      if (!entry.startsWith('chromium')) continue;
      const candidates = [
        join(cache, entry, 'chrome-headless-shell-mac-arm64/chrome-headless-shell'),
        join(cache, entry, 'chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing'),
        join(cache, entry, 'chrome-mac/Chromium.app/Contents/MacOS/Chromium'),
      ];
      for (const candidate of candidates) if (existsSync(candidate)) return candidate;
    }
  }
  for (const candidate of ['/Applications/Google Chrome.app/Contents/MacOS/Google Chrome', '/Applications/Chromium.app/Contents/MacOS/Chromium']) {
    if (existsSync(candidate)) return candidate;
  }
  return null;
}

function startStaticServer() {
  const server = createServer((req, res) => {
    const url = new URL(req.url ?? '/', 'http://127.0.0.1');
    let filePath = join(distDir, decodeURIComponent(url.pathname));
    if (url.pathname === '/' || !existsSync(filePath) || statSync(filePath).isDirectory()) {
      filePath = join(distDir, 'index.html');
    }
    if (!existsSync(filePath)) {
      res.writeHead(404).end('not found');
      return;
    }
    res.writeHead(200, { 'Content-Type': MIME[extname(filePath)] ?? 'application/octet-stream' });
    res.end(readFileSync(filePath));
  });
  return new Promise((resolveServer) => {
    server.listen(0, '127.0.0.1', () => {
      const address = server.address();
      resolveServer({ server, port: typeof address === 'object' && address ? address.port : 0 });
    });
  });
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function waitFor(fn, label, timeout = 8000, interval = 80) {
  const started = Date.now();
  let lastError;
  while (Date.now() - started < timeout) {
    try {
      const value = await fn();
      if (value) return value;
    } catch (error) {
      lastError = error;
    }
    await sleep(interval);
  }
  throw new Error(`waitFor timeout: ${label}${lastError ? ` (${lastError.message})` : ''}`);
}

async function connectCdp(port) {
  const version = await waitFor(async () => {
    const response = await fetch(`http://127.0.0.1:${port}/json/list`);
    const list = await response.json();
    return list.find((item) => item.type === 'page');
  }, 'chrome page target');
  const ws = new WebSocket(version.webSocketDebuggerUrl);
  await new Promise((resolveOpen, rejectOpen) => {
    ws.addEventListener('open', resolveOpen, { once: true });
    ws.addEventListener('error', rejectOpen, { once: true });
  });
  let nextId = 1;
  const pending = new Map();
  const listeners = new Map();
  ws.addEventListener('message', (event) => {
    const message = JSON.parse(String(event.data));
    if (message.id) {
      const entry = pending.get(message.id);
      if (!entry) return;
      pending.delete(message.id);
      if (message.error) entry.reject(new Error(`${entry.method}: ${message.error.message}`));
      else entry.resolve(message.result);
      return;
    }
    for (const listener of listeners.get(message.method) ?? []) listener(message.params);
  });
  const send = (method, params = {}) =>
    new Promise((resolveSend, rejectSend) => {
      const id = nextId++;
      pending.set(id, { method, resolve: resolveSend, reject: rejectSend });
      ws.send(JSON.stringify({ id, method, params }));
    });
  const on = (method, handler) => {
    const list = listeners.get(method) ?? [];
    list.push(handler);
    listeners.set(method, list);
  };
  await send('Page.enable');
  await send('Runtime.enable');
  await send('Log.enable');
  return { send, on, ws };
}

async function main() {
  if (!existsSync(join(distDir, 'index.html'))) {
    throw new Error('example dist missing; run `pnpm --filter @live-task-graph/example-torcho-graph build` first');
  }
  const chromePath = findChrome();
  if (!chromePath) {
    console.log('SKIP browser smoke: no Chromium/Chrome binary found (set CHROME_PATH to run).');
    return;
  }
  mkdirSync(shotDir, { recursive: true });
  const { server, port: staticPort } = await startStaticServer();
  const debugPort = 9300 + Math.floor(Math.random() * 500);
  const profile = mkdtempSync(join(tmpdir(), 'ltg-smoke-'));
  const chrome = spawn(
    chromePath,
    [
      '--headless',
      '--no-sandbox',
      '--disable-gpu',
      '--hide-scrollbars',
      '--disable-extensions',
      '--no-first-run',
      '--remote-allow-origins=*',
      '--disable-background-timer-throttling',
      '--disable-backgrounding-occluded-windows',
      '--disable-renderer-backgrounding',
      '--disable-features=CalculateNativeWinOcclusion',
      `--remote-debugging-port=${debugPort}`,
      `--user-data-dir=${profile}`,
      '--window-size=1440,900',
      'about:blank',
    ],
    { stdio: ['ignore', 'ignore', 'pipe'] },
  );
  let chromeErr = '';
  chrome.stderr.on('data', (chunk) => { chromeErr += String(chunk); });
  let cdp;
  try {
    cdp = await connectCdp(debugPort);
    const { send, on } = cdp;
    const consoleErrors = [];
    on('Runtime.exceptionThrown', (params) => consoleErrors.push(params.exceptionDetails?.text ?? 'exception'));
    on('Runtime.consoleAPICalled', (params) => {
      if (params.type === 'error') consoleErrors.push(params.args?.map((arg) => arg.value ?? arg.description).join(' ') ?? 'console.error');
    });
    await send('Emulation.setDeviceMetricsOverride', { width: 1440, height: 900, deviceScaleFactor: 1, mobile: false });

    const evaluate = async (expression) => {
      const result = await send('Runtime.evaluate', { expression, awaitPromise: true, returnByValue: true });
      if (result.exceptionDetails) {
        throw new Error(`page eval failed: ${result.exceptionDetails.exception?.description ?? result.exceptionDetails.text}\n${expression}`);
      }
      return result.result?.value;
    };
    const screenshot = async (name) => {
      const result = await send('Page.captureScreenshot', { format: 'png' });
      writeFileSync(join(shotDir, name), Buffer.from(result.data, 'base64'));
      console.log(`screenshot ${name}`);
    };
    const click = (selector) => evaluate(`(() => { const el = document.querySelector(${JSON.stringify(selector)}); if (!el) throw new Error('missing ${selector.replace(/'/g, '')}'); el.click(); return true; })()`);
    const text = (selector) => evaluate(`document.querySelector(${JSON.stringify(selector)})?.textContent ?? ''`);
    const setInput = (selector, value) => evaluate(`(() => { const el = document.querySelector(${JSON.stringify(selector)}); const proto = el.tagName === 'SELECT' ? HTMLSelectElement.prototype : HTMLInputElement.prototype; Object.getOwnPropertyDescriptor(proto, 'value').set.call(el, ${JSON.stringify(value)}); el.dispatchEvent(new Event(el.tagName === 'SELECT' ? 'change' : 'input', { bubbles: true })); return true; })()`);
    const waitForSelector = (selector, timeout = 8000) =>
      waitFor(() => evaluate(`!!document.querySelector(${JSON.stringify(selector)})`), `selector ${selector}`, timeout);
    const waitForNodeCount = (count, timeout = 8000) =>
      waitFor(async () => (await evaluate(`document.querySelectorAll('.react-flow__node-task').length`)) === count, `node count ${count}`, timeout);
    const nodeOverlaps = () => evaluate(`(() => {
      const cards = [...document.querySelectorAll('.react-flow__node-task .ltg-node')].filter((el) => !el.classList.contains('is-removed'));
      const rects = cards.map((el) => ({ id: el.dataset.position ?? el.dataset.nodeId, r: el.getBoundingClientRect() }));
      const overlaps = [];
      for (let i = 0; i < rects.length; i += 1) {
        for (let j = i + 1; j < rects.length; j += 1) {
          const a = rects[i].r;
          const b = rects[j].r;
          const w = Math.min(a.right, b.right) - Math.max(a.left, b.left);
          const h = Math.min(a.bottom, b.bottom) - Math.max(a.top, b.top);
          if (w > 1 && h > 1) overlaps.push([rects[i].id, rects[j].id, Math.round(w), Math.round(h)]);
        }
      }
      return overlaps;
    })()`);
    const waitForDragEnd = () => waitFor(async () => (await evaluate(`document.querySelectorAll('.react-flow__node.dragging').length`)) === 0, 'drag end');
    const dragCardBy = async (testId, dx, dy, label) => {
      let lastInfo = null;
      for (let attempt = 0; attempt < 6; attempt += 1) {
        await waitForViewportStable();
        await sleep(120);
        const info = await evaluate(`(() => {
          const card = document.querySelector('[data-testid="${testId}"]');
          if (!card) return null;
          const r = card.getBoundingClientRect();
          const x = r.x + 60;
          const y = r.y + 24;
          const hit = document.elementFromPoint(x, y);
          return { x, y, inside: !!hit && (hit === card || card.contains(hit)), before: card.closest('.react-flow__node').style.transform };
        })()`);
        lastInfo = info;
        if (!info || !info.inside) { await sleep(180); continue; }
        await send('Input.dispatchMouseEvent', { type: 'mousePressed', x: info.x, y: info.y, button: 'left', buttons: 1, clickCount: 1 });
        for (let step = 1; step <= 6; step += 1) {
          await send('Input.dispatchMouseEvent', { type: 'mouseMoved', x: info.x + (dx * step) / 6, y: info.y + (dy * step) / 6, button: 'left', buttons: 1 });
          await sleep(22);
        }
        await send('Input.dispatchMouseEvent', { type: 'mouseReleased', x: info.x + dx, y: info.y + dy, button: 'left', buttons: 0, clickCount: 1 });
        try {
          await waitFor(async () => (await evaluate(`document.querySelector('[data-testid="${testId}"]').closest('.react-flow__node').style.transform`)) !== info.before, label, 1500);
        } catch {
          await evaluate('document.body.click()');
          continue;
        }
        await waitForDragEnd();
        await evaluate('document.body.click()');
        const after = await evaluate(`document.querySelector('[data-testid="${testId}"]').closest('.react-flow__node').style.transform`);
        return { before: info.before, after };
      }
      throw new Error(`${label}: could not drag card (${JSON.stringify(lastInfo)})`);
    };
    const waitForViewportStable = async () => {
      let previous = '';
      for (let i = 0; i < 40; i += 1) {
        const current = await evaluate(`document.querySelector('.react-flow__viewport')?.style.transform ?? ''`);
        if (current && current === previous) return current;
        previous = current;
        await sleep(120);
      }
      return previous;
    };

    await send('Page.navigate', { url: `http://127.0.0.1:${staticPort}/?live=0` });
    await waitForSelector('[data-testid="live-task-graph"]');
    await waitForNodeCount(15);
    assert.equal(await evaluate(`document.querySelector('[data-testid="live-task-graph"]').getAttribute('data-view')`), 'plan');
    assert.equal(await evaluate(`document.querySelector('[data-testid="live-task-graph"]').getAttribute('data-graph-mode')`), 'tasks');
    assert.equal(await evaluate(`document.querySelectorAll('.ltg-mode-tabs .ltg-tab').length`), 3);
    assert.equal(await evaluate(`document.querySelectorAll('.ltg-viewbar .ltg-tabs:not(.ltg-mode-tabs) .ltg-tab').length`), 5);
    assert.ok((await text('[data-testid="graph-title"]')).includes('任务图读取模型') || (await text('[data-testid="graph-title"]')).length > 0);
    await sleep(350);
    assert.deepEqual(await nodeOverlaps(), [], 'plan view node cards overlap');
    await screenshot('01-plan-dark.png');
    console.log('ok plan view rendered 15 nodes');

    // Waves view: columns, CP markers, shared selection.
    await click('[data-testid="view-tab-waves"]');
    await waitFor(async () => (await evaluate(`document.querySelector('[data-testid="live-task-graph"]').dataset.view`)) === 'waves', 'waves view');
    await waitFor(async () => (await evaluate(`document.querySelectorAll('.ltg-wave-header').length`)) >= 3, 'wave headers');
    assert.ok((await text('[data-testid="wave-headers"]')).includes('W1'));
    assert.ok((await evaluate(`document.querySelectorAll('.ltg-badge--cp').length`)) > 0, 'critical path badge');
    await waitForViewportStable();
    assert.deepEqual(await nodeOverlaps(), [], 'waves view node cards overlap');
    await sleep(300);
    await screenshot('02-waves-dark.png');

    // Select node 1.2 in waves, detail shows three state dimensions; selection persists across views.
    await click('[data-testid="node-3.1"]');
    await waitForSelector('[data-testid="node-detail"]');
    const detailText = await text('[data-testid="node-detail"]');
    assert.ok(detailText.includes('任务状态 · OpenSpec'));
    assert.ok(detailText.includes('Node 状态 · core_sm'));
    assert.ok(detailText.includes('角色/权限档 · Torcho'));
    assert.ok(detailText.includes('需授权'));
    // Verify Proposal/Design/Tasks Org tabs render and return to detail tab
    await click('[data-testid="inspector-tab-proposal"]');
    await waitForSelector('[data-testid="inspector-doc-proposal"] [data-testid="org-renderer"]');
    await click('[data-testid="inspector-tab-design"]');
    await waitForSelector('[data-testid="inspector-doc-design"] [data-testid="org-renderer"]');
    await click('[data-testid="inspector-tab-tasks"]');
    await waitForSelector('[data-testid="inspector-doc-tasks"] [data-testid="org-renderer"]');
    await click('[data-testid="inspector-tab-detail"]');
    await waitForSelector('[data-testid="node-detail"]');
    // Verify Spec and model.mmd top-level graph switching
    await click('[data-testid="graph-mode-spec"]');
    await waitForSelector('[data-testid="spec-graph-view"]');
    await click('[data-testid="graph-mode-model"]');
    await waitForSelector('[data-testid="model-graph-view"]');
    await click('[data-testid="graph-mode-tasks"]');
    await waitForNodeCount(15);
    await click('[data-testid="view-tab-plan"]');
    await waitFor(async () => (await evaluate(`document.querySelector('[data-testid="node-3.1"]').classList.contains('is-selected')`)) === true, 'selection kept in plan');

    // Drag node 1.1 in plan view: coordinates change and are pinned for plan only.
    const planDrag = await dragCardBy('node-1.1', 108, 72, 'drag moved node');
    const afterTransform = planDrag.after;
    assert.notEqual(afterTransform, planDrag.before);
    await waitFor(async () => (await text('.ltg-statusbar')).includes('固定坐标 1'), 'plan pinned count 1');
    const detailAfterDrag = await text('[data-testid="node-detail"]');
    assert.ok(detailAfterDrag.includes('任务状态 · OpenSpec'), 'document data unchanged after drag');
    console.log('ok drag/pin in plan view', planDrag.before, '->', afterTransform);

    // Switch away and back: plan keeps pinned coordinates; waves has independent coordinates.
    await click('[data-testid="view-tab-waves"]');
    await waitFor(async () => (await text('.ltg-statusbar')).includes('固定坐标 0'), 'waves pinned count 0');
    const wavesTransform = await evaluate(`document.querySelector('[data-testid="node-1.1"]').closest('.react-flow__node').style.transform`);
    assert.notEqual(wavesTransform, afterTransform);
    await click('[data-testid="view-tab-plan"]');
    await waitFor(async () => (await text('.ltg-statusbar')).includes('固定坐标 1'), 'plan pinned count restored');
    assert.equal(await evaluate(`document.querySelector('[data-testid="node-1.1"]').closest('.react-flow__node').style.transform`), afterTransform);

    // Reset layout clears pinned coordinates and restores auto layout.
    await click('[aria-label="重置当前视图布局"]');
    await waitFor(async () => (await text('.ltg-statusbar')).includes('固定坐标 0'), 'reset clears pinned');
    console.log('ok per-view layout isolation and reset');

    // Search, ancestor context and no-match empty state.
    await setInput('[data-testid="search-input"]', 'dec-1');
    await waitFor(async () => (await evaluate(`document.querySelector('[data-testid="node-3.1"]').classList.contains('is-dimmed')`)) === false, 'search match visible');
    assert.ok(await evaluate(`document.querySelector('[data-testid="node-1.1"]').classList.contains('is-dimmed')`));
    await setInput('[data-testid="search-input"]', 'zzz-not-found');
    await waitForSelector('[data-testid="no-match-state"]');
    await click('[data-testid="no-match-state"] button');
    await waitFor(async () => (await evaluate(`document.querySelector('[data-testid="search-input"]').value`)) === '', 'clear search');

    // Filter popover: pick one domain group value, then clear all filters so later views stay undimmed.
    await click('[aria-label="筛选"]');
    await waitForSelector('[data-testid="filter-popover"]');
    await evaluate(`(() => { const chip = [...document.querySelectorAll('[data-testid="filter-popover"] .ltg-chip')].find((el) => el.textContent.trim() === 'tests'); if (!chip) throw new Error('missing tests filter chip'); chip.click(); return true; })()`);
    await waitFor(async () => (await evaluate(`(() => { const chip = [...document.querySelectorAll('[data-testid="filter-popover"] .ltg-chip')].find((el) => el.textContent.trim() === 'tests'); return chip?.getAttribute('aria-pressed'); })()`)) === 'true', 'filter chip pressed');
    assert.equal(await evaluate(`document.querySelector('[data-testid="node-3.1"]').classList.contains('is-dimmed')`), false);
    await click('[data-testid="filter-popover"] .ltg-btn');
    await waitFor(async () => (await evaluate(`document.querySelectorAll('[data-testid="filter-popover"] .ltg-chip[aria-pressed="true"]').length`)) === 0, 'filters cleared');
    await click('[aria-label="筛选"]');
    await waitFor(async () => (await evaluate(`!document.querySelector('[data-testid="filter-popover"]')`)) === true, 'filter popover closed');
    console.log('ok search/filter states');

    // Keyboard: number keys, slash focus, T theme, F focus path.
    await evaluate(`window.dispatchEvent(new KeyboardEvent('keydown', { key: '4', bubbles: true }))`);
    await waitFor(async () => (await evaluate(`document.querySelector('[data-testid="live-task-graph"]').dataset.view`)) === 'execution', 'key 4 execution');
    await sleep(250);
    await waitForViewportStable();
    assert.deepEqual(await nodeOverlaps(), [], 'execution view node cards overlap');
    await screenshot('03-execution-dark.png');
    await evaluate(`window.dispatchEvent(new KeyboardEvent('keydown', { key: '/', bubbles: true }))`);
    assert.equal(await evaluate(`document.activeElement === document.querySelector('[data-testid="search-input"]')`), true);
    await evaluate(`document.activeElement.blur()`);
    await click('[aria-label="切换深浅主题"]');
    await waitFor(async () => (await evaluate(`document.querySelector('[data-testid="live-task-graph"]').dataset.ltgTheme`)) === 'light', 'light theme');
    await click('[data-testid="view-tab-plan"]');
    await sleep(250);
    await screenshot('04-plan-light.png');
    await click('[aria-label="切换深浅主题"]');
    await waitFor(async () => (await evaluate(`document.querySelector('[data-testid="live-task-graph"]').dataset.ltgTheme`)) === 'dark', 'dark theme');

    // Evolution replay and its panel tabs.
    await click('[data-testid="view-tab-evolution"]');
    await waitForSelector('[data-testid="replay-dock"]');
    assert.ok((await text('[data-testid="replay-frame-label"]')).includes('1/6'));
    assert.equal(await evaluate(`document.querySelectorAll('.react-flow__node-task:not([style*="display: none"])').length`), 4);
    await click('[aria-label="下一帧"]');
    await waitFor(async () => (await text('[data-testid="replay-frame-label"]')).includes('2/6'), 'frame 2');
    await click('[aria-label="下一帧"]');
    await waitFor(async () => (await text('[data-testid="replay-frame-label"]')).includes('3/6'), 'frame 3');
    await sleep(250);
    assert.ok((await text('[data-testid="replay-ops"]')).length > 0);
    await waitForViewportStable();
    assert.deepEqual(await nodeOverlaps(), [], 'evolution frame 3 node cards overlap');
    await screenshot('05-evolution-frame3-dark.png');
    // Drag a node during replay then step forward: fixed coordinate is preserved.
    const replayDrag = await dragCardBy('node-1.1', 36, 44, 'replay drag');
    await waitFor(async () => (await text('.ltg-statusbar')).includes('固定坐标 1'), 'evolution pinned count 1');
    const pinnedReplay = replayDrag.after;
    await click('[aria-label="下一帧"]');
    await waitFor(async () => (await text('[data-testid="replay-frame-label"]')).includes('4/6'), 'frame 4');
    assert.equal(await evaluate(`document.querySelector('[data-testid="node-1.1"]').closest('.react-flow__node').style.transform`), pinnedReplay, 'pinned replay coordinate preserved');
    // Play auto-advances to frame 5 and pauses if manually paused.
    await click('[aria-label="播放"]');
    await waitFor(async () => (await text('[data-testid="replay-frame-label"]')).includes('5/6'), 'autoplay frame 5');
    await click('[aria-label="暂停"]');
    // Timeline/diff/version/evidence tabs.
    await click('[data-testid="evolution-panel"] [role="tab"]:nth-child(2)');
    await sleep(120);
    await click('[data-testid="evolution-panel"] [role="tab"]:nth-child(3)');
    assert.ok((await text('[data-testid="plan-diff"]')).includes('v11'));
    await click('[data-testid="evolution-panel"] [role="tab"]:nth-child(4)');
    await sleep(120);
    await click('[data-testid="evolution-panel"] [role="tab"]:nth-child(5)');
    await sleep(120);
    // Restart resets evolution layout and goes back to frame 1.
    await click('[aria-label="从头重播"]');
    await waitFor(async () => (await text('[data-testid="replay-frame-label"]')).includes('1/6'), 'replay restart');
    await click('[aria-label="暂停"]');
    console.log('ok evolution replay frames, panel tabs and coordinate stability');

    // Dependency view and scope chips.
    await click('[data-testid="view-tab-deps"]');
    await waitFor(async () => (await evaluate(`document.querySelector('[data-testid="live-task-graph"]').dataset.view`)) === 'deps', 'deps view');
    await sleep(250);
    assert.equal(await evaluate(`document.querySelectorAll('.react-flow__node-task').length`), 10, 'deps shows 10 leaves');
    assert.ok((await evaluate(`document.querySelectorAll('.ltg-scope-chips .ltg-chip').length`)) >= 5);
    assert.ok((await evaluate(`document.querySelectorAll('.ltg-wave-headers .ltg-wave-header').length`)) >= 3);
    await waitForViewportStable();
    assert.deepEqual(await nodeOverlaps(), [], 'deps view node cards overlap');
    await screenshot('06-deps-dark.png');
    await click('[aria-label="阻塞链"]');
    await sleep(120);
    console.log('ok dependency view');

    // SSE live simulation, disconnect/reconnect and retry states.
    await click('[data-testid="view-tab-plan"]');
    await click('[data-testid="toggle-live"]');
    await waitFor(async () => (await text('.ltg-conn')).includes('实时'), 'live connection');
    await click('[data-testid="push-delta"]');
    await waitFor(async () => (await text('[data-testid="live-log"]')).includes('#129'), 'delta 129');
    await waitFor(async () => (await evaluate(`document.querySelector('[data-testid="node-4.2"]')?.textContent.includes('DOING')`)) === true, 'node 4.2 DOING');
    await click('[data-testid="push-delta"]');
    await waitFor(async () => (await evaluate(`document.querySelector('[data-testid="node-4.2"]')?.textContent.includes('active')`)) === true, 'node 4.2 active');
    await click('[data-testid="push-delta"]');
    await click('[data-testid="push-delta"]');
    await sleep(200);
    await click('[data-testid="node-2.2"]');
    await waitForSelector('[data-testid="node-detail"]');
    await waitFor(async () => !(await text('[data-testid="node-detail"]')).includes('资源冲突'), 'conflict resolved wait removed');
    await click('[data-testid="simulate-disconnect"]');
    await waitFor(async () => (await text('.ltg-conn')).includes('重连') || (await text('[data-testid="connection-banner"]')).includes('缓存快照'), 'reconnecting state', 4000);
    await waitFor(async () => (await text('.ltg-conn')).includes('实时'), 'reconnected live', 6000);
    await click('[data-testid="push-delta"]');
    await waitFor(async () => (await text('[data-testid="live-log"]')).includes('#133'), 'delta after reconnect');
    console.log('ok live delta, disconnect and reconnect');

    // Readonly share preview and share modal.
    await click('[data-testid="toggle-readonly"]');
    await waitFor(async () => (await text('.ltg-statusbar')).includes('只读快照'), 'readonly preview');
    assert.equal(await evaluate(`!!document.querySelector('[aria-label="分享导出"]')`), false);
    await click('[data-testid="toggle-readonly"]');
    await click('[aria-label="分享导出"]');
    await waitForSelector('[data-testid="share-url"]');
    const shareJson = await text('[data-testid="share-json"]');
    assert.ok(shareJson.includes('"redacted": true'));
    assert.ok(!shareJson.includes('/Volumes/LEGION_PSSD'));
    assert.ok((await text('[data-testid="share-url"]')).includes('/s/snap_'));
    await click('.demo-modal-actions .demo-btn--primary');
    console.log('ok readonly preview and redacted share modal');

    // Demo states: loading, empty, error.
    await setInput('.demo-select', 'loading');
    await waitForSelector('[data-testid="loading-state"]');
    await setInput('.demo-select', 'empty');
    await waitForSelector('[data-testid="empty-state"]');
    await setInput('.demo-select', 'error');
    await waitForSelector('[data-testid="error-state"]');
    assert.ok((await text('[data-testid="error-state"]')).includes('startup_reconcile_pending'));
    await click('[data-testid="error-state"] button');
    await waitFor(async () => (await evaluate(`!!document.querySelector('[data-testid="error-state"]')`)) === false, 'error retry clears state');

    // Empty-state reset back to normal snapshot and mobile viewport screenshot.
    await setInput('.demo-select', 'live');
    await waitForNodeCount(15);
    await send('Emulation.setDeviceMetricsOverride', { width: 390, height: 844, deviceScaleFactor: 2, mobile: true });
    await click('[data-testid="view-tab-plan"]');
    await sleep(350);
    const overflow = await evaluate(`document.querySelector('.ltg-root').scrollWidth - document.querySelector('.ltg-root').clientWidth`);
    assert.ok(overflow <= 1, `narrow screen horizontal overflow: ${overflow}`);
    await click('[data-testid="node-3.1"]');
    await waitForSelector('[data-testid="node-detail"]');
    await sleep(200);
    await screenshot('07-mobile-plan-drawer.png');
    await click('[aria-label="关闭详情抽屉"]');
    await send('Emulation.setDeviceMetricsOverride', { width: 1440, height: 900, deviceScaleFactor: 1, mobile: false });
    await sleep(200);

    assert.deepEqual(consoleErrors, [], `browser console errors: ${consoleErrors.join(' | ')}`);
    console.log('browser smoke passed');
  } catch (error) {
    if (chromeErr) console.error('chrome stderr tail:', chromeErr.slice(-800));
    throw error;
  } finally {
    cdp?.ws.close();
    chrome.kill('SIGTERM');
    server.close();
    await sleep(150);
    try { rmSync(profile, { recursive: true, force: true }); } catch { /* best effort cleanup */ }
  }
}


main().catch((error) => {
  console.error(error);
  process.exit(1);
});

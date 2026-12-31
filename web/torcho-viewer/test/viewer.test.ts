import assert from 'node:assert/strict';
import { cp, mkdir, mkdtemp, readFile, rm, stat, writeFile } from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { JSDOM } from 'jsdom';
import { ViewerApi, API_PREFIX } from '../viewer/api.js';
import { startViewer } from '../viewer/app.js';
import {
  CHANGE_VIEWS,
  GLOBAL_VIEWS,
  buildNav,
  buildQuery,
  buildRoleEditor,
  buildSurface,
  resolveView,
  roleCeiling,
  roleDraft,
  roleSaveInput,
} from '../viewer/model.js';
import { renderPage, renderRoles, renderSurface } from '../viewer/render.js';
import { startHost, type Host } from '../src/server.ts';

const FIXTURE = fileURLToPath(new URL('./fixture', import.meta.url));
const VIEWER_DIR = fileURLToPath(new URL('../viewer', import.meta.url));
const CHANGE = 'demo';
const WAVE = '11111111-1111-4111-8111-111111111111';
const LEAF_A = '22222222-2222-4222-8222-222222222222';
const LEAF_B = '33333333-3333-4333-8333-333333333333';
const CANONICAL_ROLES = ['architect', 'planner', 'executor', 'reviewer', 'explorer', 'verifier', 'writer', 'researcher'];

type ViewerHost = { host: Host; root: string; configHome: string; api: ViewerApi };

async function withViewerHost(run: (context: ViewerHost) => Promise<void>): Promise<void> {
  const scratch = await mkdtemp(path.join(os.tmpdir(), 'torcho-viewer-web-'));
  const root = path.join(scratch, 'fixture');
  const configHome = path.join(scratch, 'config');
  await cp(FIXTURE, root, { recursive: true });
  const host = await startHost({
    cwd: root,
    changeIds: [CHANGE],
    distDir: VIEWER_DIR,
    overlayFile: 'overlay.json',
    env: { ...process.env, XDG_CONFIG_HOME: configHome, HOME: scratch },
  });
  try {
    await run({ host, root, configHome, api: new ViewerApi(host.url) });
  } finally {
    await host.close();
    await rm(scratch, { recursive: true, force: true });
  }
}

async function loadOverlay(api: ViewerApi, root: string) {
  const snapshot = await api.changeSnapshot(CHANGE);
  const overlay = {
    schemaVersion: 1,
    change: snapshot.change,
    baseRevision: snapshot.revision,
    producedAt: '2026-12-31T00:00:00.000Z',
    nodes: {
      [LEAF_A]: {
        state: 'active',
        attempt: 2,
        waitReason: 'queued behind another leaf',
        acceptance_gate: 'pnpm test',
        deterministic_receipt: 'pending',
        command: { outcome: 'failure', exit_code: 17, observed_at: '2026-12-31T00:00:05.000Z' },
        decision_tree: {
          tree_id: 'tree-1',
          current_question: 'Ship it?',
          chosen_path: ['approve'],
          deadline: '2026-12-31T01:00:00.000Z',
          leaf_action: 'apply',
        },
      },
      [LEAF_B]: {
        state: 'completed',
        command: { outcome: 'timeout', exit_code: null, observed_at: '2026-12-31T00:00:06.000Z' },
      },
      [WAVE]: { state: 'done' },
    },
    agents: [
      {
        agent_uuid: 'agent-1',
        handle: 'worker',
        display_name: 'Worker One',
        state: 'active',
        parent_agent_uuid: 'agent-parent',
        worktree_uuid: 'worktree-1',
        node_queue: [{ node_uuid: LEAF_A }],
        terminal_ids: ['terminal-1'],
      },
      {
        agent_uuid: 'agent-parent',
        handle: 'coordinator',
        display_name: 'Coordinator',
        state: 'ready',
      },
    ],
    worktrees: [{
      worktree_uuid: 'worktree-1',
      repo_id: 'repo-1',
      branch: 'feature/viewer',
      active_agents: ['agent-1'],
      retention_intents: ['keep until review'],
      preflight: { gates: [{ name: 'uncommitted', status: 'pass' }, { name: 'lease', status: 'fail', detail: 'lease active' }] },
    }],
    groups: [{
      group_uuid: 'group-1',
      mode: 'best_of_n',
      state: 'active',
      owner_agent_uuid: 'agent-parent',
      member_agent_uuids: ['agent-1'],
      acceptance_gate: 'pnpm test',
    }],
    decisionTrees: [{ tree_id: 'tree-1', current_question: 'Ship it?' }],
    terminals: [{
      terminal_id: 'terminal-1',
      machine_name: 'localhost',
      alive: true,
      pid: 4321,
      exit_code: null,
      signal: null,
      reason: 'running',
      osc7501: 'active',
    }],
    machines: [{ machine_name: 'localhost', summary: 'local machine' }],
    handoffs: [
      {
        handoff_id: 'handoff-1',
        from_agent_uuid: 'agent-1',
        to_agent_uuid: 'agent-parent',
        node_id: LEAF_A,
        phase: 'completed',
      },
      {
        record: {
          request: {
            handoff_id: 'handoff-2',
            source_agent_uuid: 'agent-parent',
            target_agent_uuid: 'agent-1',
            node_uuid: LEAF_B,
            summary: 'retry the timed-out leaf',
          },
          phase: 'requested',
        },
        attempt: 1,
      },
    ],
  };
  await writeFile(path.join(root, 'overlay.json'), JSON.stringify(overlay));
  return { snapshot, overlay };
}

function rowHtml(html: string, id: string): string {
  const marker = `data-row-id="${id}"`;
  const start = html.indexOf(marker);
  assert.notEqual(start, -1, `row ${id} is missing`);
  const end = html.indexOf('</article>', start);
  return html.slice(start, end);
}

function surfaceFor(viewId: string, changeId: string | null, sources: Parameters<typeof buildSurface>[1]) {
  const view = resolveView(viewId, changeId);
  assert.ok(view, `view ${viewId} is missing`);
  return buildSurface(view, sources);
}

async function startDomHost(host: Host, urlPath: string): Promise<JSDOM> {
  const dom = new JSDOM('<!doctype html><html><body><div id="app"></div></body></html>', {
    url: `${host.url}${urlPath}`,
    pretendToBeVisual: true,
  });
  await startViewer(dom.window as unknown as Window & typeof globalThis, { baseUrl: host.url, fetchImpl: globalThis.fetch });
  return dom;
}

function domHtml(dom: JSDOM): string {
  return dom.window.document.getElementById('app')?.innerHTML ?? '';
}

async function waitForDom(dom: JSDOM, description: string, predicate: () => boolean, timeoutMs = 10_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
  assert.fail(`timed out waiting for ${description}; current DOM:\n${domHtml(dom).slice(0, 4000)}`);
}

function submitRoleForm(dom: JSDOM, form: HTMLFormElement): void {
  form.dispatchEvent(new dom.window.Event('submit', { bubbles: true, cancelable: true }));
}

test('viewer assets are served and the surface catalog covers every required view without excluded graphs', { timeout: 60_000 }, async () => {
  await withViewerHost(async ({ host, api }) => {
    const page = await fetch(`${host.url}/`);
    assert.equal(page.status, 200);
    const html = await page.text();
    assert.match(html, /<div id="app">/);
    assert.match(html, /type="module" src="\.\/main\.js"/);
    for (const file of ['main.js', 'app.js', 'api.js', 'model.js', 'render.js', 'styles.css']) {
      const response = await fetch(`${host.url}/${file}`);
      assert.equal(response.status, 200, file);
      assert.match(response.headers.get('content-type') ?? '', file.endsWith('.css') ? /text\/css/ : /text\/javascript/);
    }
    assert.deepEqual(GLOBAL_VIEWS.map((view) => view.kind), ['specs', 'fsms', 'roles']);
    assert.deepEqual(CHANGE_VIEWS.map((view) => view.kind), ['specs', 'fsms', 'tasks', 'nodes', 'agents', 'worktrees', 'groups', 'decisions', 'terminals']);
    const catalog = JSON.stringify([...GLOBAL_VIEWS, ...CHANGE_VIEWS]);
    assert.doesNotMatch(catalog, /BatchRecord|PermissionGrant/);
    const modelSource = await readFile(new URL('../viewer/model.js', import.meta.url), 'utf8');
    const renderSource = await readFile(new URL('../viewer/render.js', import.meta.url), 'utf8');
    assert.doesNotMatch(modelSource, /BatchRecord|PermissionGrant/);
    assert.doesNotMatch(renderSource, /BatchRecord|PermissionGrant/);
    assert.equal(roleCeiling('reviewer'), 'reviewer');
    assert.equal(roleCeiling('executor'), 'worker');
    assert.equal((await api.changes()).entries[0]?.id, CHANGE);
  });
});

test('end-to-end page keeps global and change sidebar contexts separate', { timeout: 60_000 }, async () => {
  await withViewerHost(async ({ api }) => {
    const listed = await api.changes();
    const nav = buildNav(listed.entries, CHANGE, 'change-tasks');
    assert.equal(nav.activeView.id, 'change-tasks');
    assert.deepEqual(nav.globalViews.map((view) => view.id), ['global-specs', 'global-fsms', 'roles']);
    assert.deepEqual(nav.changeViews.map((view) => view.id), [
      'change-specs',
      'change-fsms',
      'change-tasks',
      'change-nodes',
      'change-agents',
      'change-worktrees',
      'change-groups',
      'change-decisions',
      'change-terminals',
    ]);
    assert.equal(resolveView('change-tasks', null), undefined);
    assert.equal(resolveView('global-specs', null)?.scope, 'global');
    assert.equal(buildQuery(CHANGE, 'change-nodes'), `?change=${CHANGE}&view=change-nodes`);

    const snapshot = await api.changeSnapshot(CHANGE);
    const page = renderPage({ nav, body: renderSurface(surfaceFor('change-tasks', CHANGE, { snapshot, changeId: CHANGE })) });
    assert.match(page, /data-section="global"/);
    assert.match(page, /data-section="change"/);
    assert.match(page, /data-active-view="change-tasks"/);
    assert.match(page, /Change demo/);
    assert.match(page, /Task Graph/);

    const noChange = buildNav(listed.entries, null, 'change-tasks');
    assert.equal(noChange.activeView.id, 'global-specs');
    assert.deepEqual(noChange.changeViews, []);
    assert.doesNotMatch(renderPage({ nav: noChange, body: '' }), /data-view="change-tasks"/);
  });
});

test('global and change spec and FSM surfaces keep baseline and delta facts separate', { timeout: 60_000 }, async () => {
  await withViewerHost(async ({ api }) => {
    const [globalSpecs, globalFsms, changeSpecs, changeFsms] = await Promise.all([
      api.globalSpecs(),
      api.globalFsms(),
      api.changeSpecs(CHANGE),
      api.changeFsms(CHANGE),
    ]);
    const globalSpecHtml = renderSurface(surfaceFor('global-specs', CHANGE, { specs: globalSpecs, changeId: null }));
    const changeSpecHtml = renderSurface(surfaceFor('change-specs', CHANGE, { specs: changeSpecs, changeId: CHANGE }));
    assert.match(globalSpecHtml, /Baseline demo capability/);
    assert.match(globalSpecHtml, /baseline renders/);
    assert.doesNotMatch(globalSpecHtml, /demo renders/);
    assert.match(changeSpecHtml, /demo renders/);
    assert.match(changeSpecHtml, /ADDED/);
    assert.doesNotMatch(changeSpecHtml, /Baseline demo capability/);
    assert.match(globalSpecHtml, /data-scope="global"/);
    assert.match(changeSpecHtml, /data-scope="change"/);

    const globalFsmHtml = renderSurface(surfaceFor('global-fsms', CHANGE, { fsms: globalFsms, changeId: null }));
    const changeFsmHtml = renderSurface(surfaceFor('change-fsms', CHANGE, { fsms: changeFsms, changeId: CHANGE }));
    assert.match(globalFsmHtml, /terminating/);
    assert.match(globalFsmHtml, /sample/);
    assert.doesNotMatch(globalFsmHtml, /demo-flow/);
    assert.match(changeFsmHtml, /persistent/);
    assert.match(changeFsmHtml, /demo-flow/);
    assert.doesNotMatch(changeFsmHtml, /Sample: Idle/);
  });
});

test('task and runtime node surfaces show lifecycle separately from command outcome and exit code', { timeout: 60_000 }, async () => {
  await withViewerHost(async ({ api, root }) => {
    const { snapshot } = await loadOverlay(api, root);
    const overlay = await api.changeOverlay(CHANGE);
    const taskHtml = renderSurface(surfaceFor('change-tasks', CHANGE, { snapshot, changeId: CHANGE }));
    const taskRow = rowHtml(taskHtml, LEAF_B);
    assert.match(taskRow, /depends_on/);
    assert.match(taskRow, /Status[\s\S]*TODO/);

    const nodeHtml = renderSurface(surfaceFor('change-nodes', CHANGE, { snapshot, overlay, changeId: CHANGE }));
    const active = rowHtml(nodeHtml, LEAF_A);
    assert.match(active, /Lifecycle[\s\S]*active/);
    assert.match(active, /Attempt[\s\S]*2/);
    assert.match(active, /Command outcome[\s\S]*failure/);
    assert.match(active, /Exit code[\s\S]*17/);
    assert.match(active, /Wait reason[\s\S]*queued behind another leaf/);
    assert.match(active, /Acceptance gate[\s\S]*pnpm test/);
    assert.match(active, /Decision tree[\s\S]*tree-1/);
    assert.match(active, /Handoff handoff-1/);

    const timedOut = rowHtml(nodeHtml, LEAF_B);
    assert.match(timedOut, /Lifecycle[\s\S]*completed/);
    assert.match(timedOut, /Command outcome[\s\S]*timeout/);
    assert.match(timedOut, /Exit code[\s\S]*none/);
    assert.match(timedOut, /Handoff handoff-2/);

    const doneWithoutCommand = rowHtml(nodeHtml, WAVE);
    assert.match(doneWithoutCommand, /Lifecycle[\s\S]*done/);
    assert.match(doneWithoutCommand, /Command outcome[\s\S]*not observed/);
    assert.doesNotMatch(doneWithoutCommand, /Command outcome[\s\S]*success/);

    const withoutOverlay = renderSurface(surfaceFor('change-nodes', CHANGE, { snapshot, changeId: CHANGE }));
    assert.match(withoutOverlay, /No runtime overlay is configured/);
    assert.match(rowHtml(withoutOverlay, LEAF_A), /Lifecycle[\s\S]*not observed/);
  });
});

test('agent, worktree and group surfaces show handoff metadata and independent relationship boundaries', { timeout: 60_000 }, async () => {
  await withViewerHost(async ({ api, root }) => {
    await loadOverlay(api, root);
    const overlay = await api.changeOverlay(CHANGE);
    const agentsHtml = renderSurface(surfaceFor('change-agents', CHANGE, { overlay, changeId: CHANGE }));
    const agent = rowHtml(agentsHtml, 'agent-1');
    assert.match(agent, /parent_agent/);
    assert.match(agent, /agent-1 &rarr; agent-parent/);
    assert.match(agent, /worktree_binding/);
    assert.match(agent, /Handoff handoff-1/);
    const parent = rowHtml(agentsHtml, 'agent-parent');
    assert.match(parent, /Handoff handoff-2/);
    assert.match(parent, /retry the timed-out leaf/);
    assert.doesNotMatch(agentsHtml, /data-relation="group_member"/);

    const groupsHtml = renderSurface(surfaceFor('change-groups', CHANGE, { overlay, changeId: CHANGE }));
    const group = rowHtml(groupsHtml, 'group-1');
    assert.match(group, /group_member/);
    assert.match(group, /group-1 &rarr; agent-1/);
    assert.match(group, /group_owner/);
    assert.match(group, /best_of_n/);
    assert.match(group, /pnpm test/);

    const worktreesHtml = renderSurface(surfaceFor('change-worktrees', CHANGE, { overlay, changeId: CHANGE }));
    const worktree = rowHtml(worktreesHtml, 'worktree-1');
    assert.match(worktree, /agent_binding/);
    assert.match(worktree, /agent-1 &rarr; worktree-1/);
    assert.match(worktree, /feature\/viewer/);
    assert.match(worktree, /keep until review/);
    assert.match(worktree, /uncommitted: pass/);
    assert.match(worktree, /lease: fail: lease active/);
  });
});

test('decision tree surface is reference-only and terminal surface shows machine ownership', { timeout: 60_000 }, async () => {
  await withViewerHost(async ({ api, root }) => {
    await loadOverlay(api, root);
    const overlay = await api.changeOverlay(CHANGE);
    const decisionsHtml = renderSurface(surfaceFor('change-decisions', CHANGE, { overlay, changeId: CHANGE }));
    const decision = rowHtml(decisionsHtml, 'tree-1');
    assert.match(decision, /data-reference-only="true"/);
    assert.match(decision, /Ship it\?/);
    assert.match(decision, /approve/);
    assert.match(decision, /2026-12-31T01:00:00\.000Z/);
    assert.match(decision, /apply/);
    assert.match(decision, /decision_tree_reference/);
    assert.match(decision, /Reference only/);
    assert.doesNotMatch(decisionsHtml, /<button|<form|<input|<select/);

    const terminalsHtml = renderSurface(surfaceFor('change-terminals', CHANGE, { overlay, changeId: CHANGE }));
    const machine = rowHtml(terminalsHtml, 'machine:localhost');
    assert.match(machine, /local machine/);
    const terminal = rowHtml(terminalsHtml, 'terminal-1');
    assert.match(terminal, /Alive[\s\S]*yes/);
    assert.match(terminal, /PID[\s\S]*4321/);
    assert.match(terminal, /Exit code[\s\S]*none/);
    assert.match(terminal, /OSC 7501[\s\S]*active/);
    assert.match(terminal, /terminal_machine/);
    assert.match(terminal, /terminal-1 &rarr; localhost/);
  });
});

test('every change surface renders loaded host data without an explicit missing state', { timeout: 60_000 }, async () => {
  await withViewerHost(async ({ api, root }) => {
    const { snapshot, overlay } = await loadOverlay(api, root);
    const [specs, fsms] = await Promise.all([api.changeSpecs(CHANGE), api.changeFsms(CHANGE)]);
    for (const view of CHANGE_VIEWS) {
      const html = renderSurface(buildSurface(view, { snapshot, overlay, specs, fsms, changeId: CHANGE }));
      assert.doesNotMatch(html, /data-missing/, view.id);
    }
  });
});

test('roles editor renders the canonical role set and saves valid profiles through the host', { timeout: 60_000 }, async () => {
  await withViewerHost(async ({ api, configHome }) => {
    const payload = await api.roles();
    assert.deepEqual(payload.legalRoles, CANONICAL_ROLES);
    const profile = await api.role('planner');
    const draft = roleDraft(profile);
    const editor = buildRoleEditor(payload, 'planner', draft, undefined, undefined, profile);
    const html = renderRoles(editor);
    for (const role of CANONICAL_ROLES) assert.match(html, new RegExp(`data-role="${role}"`), role);
    assert.doesNotMatch(html, /data-role="tester"/);
    assert.doesNotMatch(html, /data-role="worker"/);
    assert.match(html, /data-role-form/);
    assert.match(html, /name="permission"/);
    assert.match(html, /name="skills"/);
    assert.match(html, /name="body"/);
    assert.match(html, /data-action="save-role"/);

    assert.equal(roleSaveInput({ permission: 'planner', skills: 'verification-rules\n  torcho', body: '' }).skills, 'verification-rules, torcho');
    const saved = await api.saveRole('planner', roleSaveInput({ permission: 'planner', skills: 'verification-rules, torcho', body: 'planner supplement' }));
    assert.equal(saved.ok, true);
    const roleFile = path.join(configHome, 'torcho-core', 'roles', 'planner.md');
    assert.match(await readFile(roleFile, 'utf8'), /permission: planner/);
    const reloaded = await api.role('planner');
    assert.deepEqual(reloaded.skills, ['verification-rules', 'torcho']);
    assert.equal(reloaded.body, 'planner supplement');
    assert.match(renderRoles(buildRoleEditor(await api.roles(), 'planner', roleDraft(reloaded), undefined, 'Saved planner.', reloaded)), /Saved planner\./);
  });
});

test('app.js renders and switches global and change contexts through DOM events', { timeout: 60_000 }, async () => {
  await withViewerHost(async ({ host, api, root }) => {
    await loadOverlay(api, root);
    const dom = await startDomHost(host, '/?view=global-specs');
    try {
      await waitForDom(dom, 'baseline specs surface', () => domHtml(dom).includes('data-surface-kind="specs"'));
      assert.match(domHtml(dom), /data-scope="global"/);
      assert.match(domHtml(dom), /data-section="global"/);
      assert.match(domHtml(dom), /data-change-hint/);

      const changeSelect = dom.window.document.querySelector('[data-action="select-change"]');
      assert.ok(changeSelect instanceof dom.window.HTMLSelectElement);
      changeSelect.value = CHANGE;
      changeSelect.dispatchEvent(new dom.window.Event('change', { bubbles: true }));
      await waitForDom(dom, 'task graph after change event', () => domHtml(dom).includes('data-surface-kind="tasks"'));
      assert.match(domHtml(dom), /data-active-change="Wave 0: demo wave"/);
      assert.equal(new dom.window.URLSearchParams(dom.window.location.search).get('view'), 'change-tasks');

      const globalSpecs = dom.window.document.querySelector('[data-view="global-specs"]');
      assert.ok(globalSpecs instanceof dom.window.HTMLElement);
      globalSpecs.click();
      await waitForDom(dom, 'global specs after sidebar click', () => domHtml(dom).includes('data-surface-id="global-specs"'));
      assert.match(domHtml(dom), /data-scope="global"/);
      assert.doesNotMatch(domHtml(dom), /data-surface-kind="tasks"/);

      const agents = dom.window.document.querySelector('[data-view="change-agents"]');
      assert.ok(agents instanceof dom.window.HTMLElement);
      agents.click();
      await waitForDom(dom, 'agent surface after sidebar click', () => domHtml(dom).includes('data-surface-kind="agents"'));
      assert.match(domHtml(dom), /Handoff handoff-1/);
      assert.doesNotMatch(domHtml(dom), /data-relation="group_member"/);
    } finally {
      dom.window.close();
    }
  });
});

test('app.js shows role ceilings, normalizes newline skills, keeps invalid saves visible and edits malformed profiles', { timeout: 60_000 }, async () => {
  await withViewerHost(async ({ host, api, configHome }) => {
    const roleRoot = path.join(configHome, 'torcho-core', 'roles');
    await mkdir(roleRoot, { recursive: true });
    await writeFile(path.join(roleRoot, 'planner.md'), '---\npermission: boss\n---\nmalformed planner\n');

    const dom = await startDomHost(host, `/?change=${CHANGE}&view=roles`);
    try {
      await waitForDom(dom, 'roles editor', () => domHtml(dom).includes('data-role-editor'));

      const reviewerButton = dom.window.document.querySelector('[data-role="reviewer"]');
      assert.ok(reviewerButton instanceof dom.window.HTMLElement);
      reviewerButton.click();
      await waitForDom(dom, 'reviewer form', () => dom.window.document.querySelector('[data-role-form][data-role="reviewer"]') !== null);
      const reviewerForm = dom.window.document.querySelector('[data-role-form][data-role="reviewer"]');
      assert.ok(reviewerForm instanceof dom.window.HTMLFormElement);
      const permission = reviewerForm.querySelector('[name="permission"]');
      assert.ok(permission instanceof dom.window.HTMLSelectElement);
      permission.value = 'worker';
      const skills = reviewerForm.querySelector('[name="skills"]');
      assert.ok(skills instanceof dom.window.HTMLTextAreaElement);
      skills.value = 'verification-rules\n  torcho';
      const body = reviewerForm.querySelector('[name="body"]');
      assert.ok(body instanceof dom.window.HTMLTextAreaElement);
      body.value = 'reviewer body';
      submitRoleForm(dom, reviewerForm);
      await waitForDom(dom, 'reviewer save status', () => dom.window.document.querySelector('[data-role-status]')?.textContent === 'Saved reviewer.');

      const reviewerHtml = domHtml(dom);
      assert.match(reviewerHtml, /Role ceiling: reviewer/);
      assert.doesNotMatch(reviewerHtml, /Role ceiling: worker/);
      assert.match(reviewerHtml, /data-role-form/);
      const reviewer = await api.role('reviewer');
      assert.equal(reviewer.permission, 'worker');
      assert.deepEqual(reviewer.skills, ['verification-rules', 'torcho']);
      assert.equal(reviewer.body, 'reviewer body');
      assert.match(await readFile(path.join(roleRoot, 'reviewer.md'), 'utf8'), /skills: verification-rules, torcho/);

      const verifierButton = dom.window.document.querySelector('[data-role="verifier"]');
      assert.ok(verifierButton instanceof dom.window.HTMLElement);
      verifierButton.click();
      await waitForDom(dom, 'verifier form', () => dom.window.document.querySelector('[data-role-form][data-role="verifier"]') !== null);
      const verifierForm = dom.window.document.querySelector('[data-role-form][data-role="verifier"]');
      assert.ok(verifierForm instanceof dom.window.HTMLFormElement);
      const verifierPermission = verifierForm.querySelector('[name="permission"]');
      assert.ok(verifierPermission instanceof dom.window.HTMLSelectElement);
      verifierPermission.value = 'planner';
      const verifierBody = verifierForm.querySelector('[name="body"]');
      assert.ok(verifierBody instanceof dom.window.HTMLTextAreaElement);
      verifierBody.value = 'raised body';
      submitRoleForm(dom, verifierForm);
      await waitForDom(dom, 'invalid permission error', () => dom.window.document.querySelector('[data-role-error]') !== null);
      assert.match(domHtml(dom), /permission planner raises verifier above its ceiling worker/);
      assert.match(domHtml(dom), /data-role-form/);
      const visibleBody = dom.window.document.querySelector('[data-role-form][data-role="verifier"] [name="body"]');
      assert.ok(visibleBody instanceof dom.window.HTMLTextAreaElement);
      assert.equal(visibleBody.value, 'raised body');
      await assert.rejects(stat(path.join(roleRoot, 'verifier.md')), { code: 'ENOENT' });

      const plannerButton = dom.window.document.querySelector('[data-role="planner"]');
      assert.ok(plannerButton instanceof dom.window.HTMLElement);
      plannerButton.click();
      await waitForDom(dom, 'malformed planner replacement form', () => {
        const form = dom.window.document.querySelector('[data-role-form][data-role="planner"]');
        const error = dom.window.document.querySelector('[data-role-error]');
        return form !== null && error !== null;
      });
      assert.match(dom.window.document.querySelector('[data-role-error]')?.textContent ?? '', /permission "boss" is not one of planner, reviewer, worker/);
      const plannerForm = dom.window.document.querySelector('[data-role-form][data-role="planner"]');
      assert.ok(plannerForm instanceof dom.window.HTMLFormElement);
      const plannerBody = plannerForm.querySelector('[name="body"]');
      assert.ok(plannerBody instanceof dom.window.HTMLTextAreaElement);
      plannerBody.value = 'repaired planner';
      submitRoleForm(dom, plannerForm);
      await waitForDom(dom, 'malformed planner save status', () => dom.window.document.querySelector('[data-role-status]')?.textContent === 'Saved planner.');
      const planner = await api.role('planner');
      assert.equal(planner.permission, 'planner');
      assert.equal(planner.body, 'repaired planner');
      assert.match(await readFile(path.join(roleRoot, 'planner.md'), 'utf8'), /repaired planner/);
    } finally {
      dom.window.close();
    }
  });
});

test('roles editor raises the host error state for invalid saves without overwriting the original profile', { timeout: 60_000 }, async () => {
  await withViewerHost(async ({ api, configHome }) => {
    const original = await api.saveRole('executor', roleSaveInput({ permission: 'worker', skills: 'verification-rules', body: 'original body' }));
    assert.equal(original.ok, true);
    const roleFile = path.join(configHome, 'torcho-core', 'roles', 'executor.md');
    const originalContent = await readFile(roleFile, 'utf8');

    const invalidPermission = await api.saveRole('executor', roleSaveInput({ permission: 'planner', skills: '', body: 'raised' }));
    assert.equal(invalidPermission.ok, false);
    if (!invalidPermission.ok) assert.match(invalidPermission.error, /permission planner raises executor above its ceiling worker/);
    assert.equal(await readFile(roleFile, 'utf8'), originalContent);

    const traversal = await api.saveRole('executor', roleSaveInput({ permission: 'worker', skills: '../escape', body: 'traversal' }));
    assert.equal(traversal.ok, false);
    if (!traversal.ok) assert.match(traversal.error, /traversal/);
    assert.equal(await readFile(roleFile, 'utf8'), originalContent);

    const unknown = await api.saveRole('tester', roleSaveInput({ permission: 'worker', skills: '', body: 'stale' }));
    assert.equal(unknown.ok, false);
    if (!unknown.ok) assert.match(unknown.error, /unknown role tester/);
    await assert.rejects(stat(path.join(configHome, 'torcho-core', 'tester.md')), { code: 'ENOENT' });

    const profile = await api.role('executor');
    const draft = roleDraft(profile);
    const failed = invalidPermission.ok ? '' : invalidPermission.error;
    const errorHtml = renderRoles(buildRoleEditor(await api.roles(), 'executor', draft, failed, undefined, profile));
    assert.match(errorHtml, /data-role-error/);
    assert.match(errorHtml, /raises executor above its ceiling worker/);
    assert.match(errorHtml, /name="body"[\s\S]*original body/);
    assert.equal(await readFile(roleFile, 'utf8'), originalContent);
    await assert.rejects(stat(path.join(configHome, 'torcho-core', 'roles', '..', 'escape.md')), { code: 'ENOENT' });
    assert.equal((await fetch(`${api.url(API_PREFIX)}/roles`, { method: 'POST' })).status, 405);
  });
});

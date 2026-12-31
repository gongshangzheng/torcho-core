import assert from 'node:assert/strict';
import { cp, mkdir, mkdtemp, readdir, readFile, rm, stat, writeFile } from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { LEGAL_ROLES, defaultPermission, type RoleProfile, type RoleSummary } from '../src/roles.ts';
import { API_PREFIX, startHost, type Host } from '../src/server.ts';

const FIXTURE = fileURLToPath(new URL('./fixture', import.meta.url));
const CHANGE = 'demo';

type RoleHost = { host: Host; root: string; configHome: string };

async function withRoleHost(run: (context: RoleHost) => Promise<void>): Promise<void> {
  const scratch = await mkdtemp(path.join(os.tmpdir(), 'torcho-roles-'));
  const root = path.join(scratch, 'fixture');
  const dist = path.join(scratch, 'dist');
  const configHome = path.join(scratch, 'config');
  await cp(FIXTURE, root, { recursive: true });
  await mkdir(dist);
  await writeFile(path.join(dist, 'index.html'), '<!doctype html><title>viewer</title>');
  const host = await startHost({ cwd: root, changeIds: [CHANGE], distDir: dist, env: { ...process.env, XDG_CONFIG_HOME: configHome, HOME: scratch } });
  try {
    await run({ host, root, configHome });
  } finally {
    await host.close();
    await rm(scratch, { recursive: true, force: true });
  }
}

async function putRole(host: Host, role: string, body: unknown): Promise<Response> {
  return fetch(`${host.url}${API_PREFIX}/roles/${role}`, {
    method: 'PUT',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  });
}

test('roles list exposes the eight canonical legal user roles and is empty before first save', { timeout: 60_000 }, async () => {
  await withRoleHost(async ({ host }) => {
    const listed = (await (await fetch(`${host.url}${API_PREFIX}/roles`)).json()) as { legalRoles: string[]; roles: RoleSummary[] };
    const canonicalRoles = ['architect', 'planner', 'executor', 'reviewer', 'explorer', 'verifier', 'writer', 'researcher'];
    assert.deepEqual(listed.legalRoles, canonicalRoles);
    assert.equal(listed.roles.length, 8);
    assert.deepEqual(listed.roles.map((role) => role.role), canonicalRoles);
    for (const role of listed.roles) {
      assert.equal(role.exists, false);
      assert.equal(role.permission, defaultPermission(role.role));
    }
    assert.equal(defaultPermission('verifier'), 'worker');
  });
});

test('valid role saves land only in the user role root and read back as profiles', { timeout: 60_000 }, async () => {
  await withRoleHost(async ({ host, root, configHome }) => {
    for (const role of LEGAL_ROLES) {
      const result = await putRole(host, role, { permission: defaultPermission(role), skills: ['verification-rules'], body: `${role} supplement.` });
      assert.equal(result.status, 200, role);
    }
    const roleRoot = path.join(configHome, 'torcho-core', 'roles');
    const files = (await readdir(roleRoot)).sort();
    assert.deepEqual(files, LEGAL_ROLES.map((role) => `${role}.md`).sort());
    await assert.rejects(stat(path.join(root, '.torcho', 'roles')), { code: 'ENOENT' });

    const planner = (await (await fetch(`${host.url}${API_PREFIX}/roles/planner`)).json()) as RoleProfile;
    assert.equal(planner.exists, true);
    assert.equal(planner.permission, 'planner');
    assert.deepEqual(planner.skills, ['verification-rules']);
    assert.equal(planner.body, 'planner supplement.');
    const plannerFile = await readFile(path.join(roleRoot, 'planner.md'), 'utf8');
    assert.match(plannerFile, /^---\npermission: planner\nskills: verification-rules\n---\nplanner supplement\.\n$/);

    const listed = (await (await fetch(`${host.url}${API_PREFIX}/roles`)).json()) as { roles: RoleSummary[] };
    for (const role of listed.roles) assert.equal(role.exists, true);
  });
});

test('invalid role saves and unknown roles are refused without overwriting the original file', { timeout: 60_000 }, async () => {
  await withRoleHost(async ({ host, root, configHome }) => {
    assert.equal((await putRole(host, 'executor', { permission: 'worker', skills: ['verification-rules'], body: 'original body' })).status, 200);
    const executorFile = path.join(configHome, 'torcho-core', 'roles', 'executor.md');
    const original = await readFile(executorFile, 'utf8');
    assert.match(original, /original body/);

    for (const body of [
      { permission: 'planner', skills: [], body: 'raised' },
      { permission: 'worker', skills: ['../escape'], body: 'traversal skill' },
      { permission: 'worker', skills: [], body: 'extra', extra: true },
      { permission: 'boss', skills: [], body: 'unknown tier' },
    ]) {
      const result = await putRole(host, 'executor', body);
      assert.equal(result.status, 422, JSON.stringify(body));
      assert.match(((await result.json()) as { error: { message: string } }).error.message, /permission|skill|unknown role save field/);
      assert.equal(await readFile(executorFile, 'utf8'), original);
    }

    const unknown = await putRole(host, 'hacker', { permission: 'worker', skills: [], body: 'no' });
    assert.equal(unknown.status, 422);
    assert.match(((await unknown.json()) as { error: { message: string } }).error.message, /unknown role hacker/);
    for (const stale of ['tester', 'worker']) {
      const response = await putRole(host, stale, { permission: 'worker', skills: [], body: 'stale' });
      assert.equal(response.status, 422, stale);
      assert.match(((await response.json()) as { error: { message: string } }).error.message, new RegExp(`unknown role ${stale}`));
    }
    const traversal = await fetch(`${host.url}${API_PREFIX}/roles/..%2Fescape`, { method: 'PUT', body: '{}' });
    assert.equal([404, 405, 422].includes(traversal.status), true);
    await assert.rejects(stat(path.join(configHome, 'torcho-core', 'escape.md')), { code: 'ENOENT' });
    await assert.rejects(stat(path.join(root, 'escape.md')), { code: 'ENOENT' });
    assert.deepEqual((await readdir(path.dirname(executorFile))).sort(), ['executor.md']);
  });
});

test('a malformed existing profile is reported and a valid save replaces it atomically', { timeout: 60_000 }, async () => {
  await withRoleHost(async ({ host, configHome }) => {
    const roleRoot = path.join(configHome, 'torcho-core', 'roles');
    await mkdir(roleRoot, { recursive: true });
    const plannerFile = path.join(roleRoot, 'planner.md');
    await writeFile(plannerFile, '---\npermission: boss\n---\nold\n');
    const read = await fetch(`${host.url}${API_PREFIX}/roles/planner`);
    assert.equal(read.status, 422);
    assert.match(((await read.json()) as { error: { message: string } }).error.message, /not one of planner, reviewer, worker/);

    const saved = await putRole(host, 'planner', { permission: 'reviewer', skills: ['verification-rules'], body: 'replacement' });
    assert.equal(saved.status, 200);
    const content = await readFile(plannerFile, 'utf8');
    assert.match(content, /permission: reviewer/);
    assert.match(content, /replacement/);
    const files = await readdir(roleRoot);
    assert.deepEqual(files, ['planner.md']);
  });
});

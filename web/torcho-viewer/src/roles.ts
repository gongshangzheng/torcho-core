import { randomUUID } from 'node:crypto';
import { mkdir, readFile, rename, unlink, writeFile } from 'node:fs/promises';
import path from 'node:path';
import { SnapshotReadError } from './snapshotSource.ts';

export const LEGAL_ROLES = ['architect', 'planner', 'executor', 'reviewer', 'explorer', 'tester', 'writer', 'researcher', 'worker'] as const;

export type LegalRole = (typeof LEGAL_ROLES)[number];
export type PermissionTier = 'planner' | 'reviewer' | 'worker';

const CEILING: Record<LegalRole, PermissionTier> = {
  architect: 'planner',
  planner: 'planner',
  executor: 'worker',
  reviewer: 'reviewer',
  explorer: 'reviewer',
  tester: 'worker',
  writer: 'worker',
  researcher: 'reviewer',
  worker: 'worker',
};

const PERMISSION_RANK: Record<PermissionTier, number> = { planner: 2, reviewer: 1, worker: 0 };

export type RoleProfile = {
  role: LegalRole;
  permission: PermissionTier;
  skills: string[];
  body: string;
  content: string;
  path: string;
  exists: boolean;
};

export type RoleSummary = { role: LegalRole; exists: boolean; permission: PermissionTier; skills: string[]; error?: string };

type RoleEnvironment = { env?: NodeJS.ProcessEnv };

function invalid(message: string): never {
  throw new SnapshotReadError(422, message);
}

export function isLegalRole(value: string): value is LegalRole {
  return (LEGAL_ROLES as readonly string[]).includes(value);
}

export function assertLegalRole(value: string): LegalRole {
  if (!isLegalRole(value)) invalid(`unknown role ${value}; legal roles are ${LEGAL_ROLES.join(', ')}`);
  return value;
}

export function defaultPermission(role: LegalRole): PermissionTier {
  return CEILING[role];
}

export function rolesRoot(options: RoleEnvironment): string {
  const env = options.env ?? process.env;
  const xdg = env.XDG_CONFIG_HOME?.trim();
  const home = env.HOME?.trim();
  const base = xdg ? xdg : home ? path.join(home, '.config') : undefined;
  if (!base) throw new SnapshotReadError(500, 'cannot resolve the user role root: neither XDG_CONFIG_HOME nor HOME is set');
  return path.join(path.resolve(base), 'torcho-core', 'roles');
}

function rolePath(root: string, role: LegalRole): string {
  const file = path.join(root, `${role}.md`);
  if (path.dirname(path.resolve(file)) !== path.resolve(root)) throw new SnapshotReadError(400, `role path for ${role} escapes the user role root`);
  return file;
}

function validateSkillEntry(entry: string): void {
  if (!entry.trim()) invalid('skill entry must not be empty');
  if ([...entry].some((character) => character === '\0' || character < ' ' || character === '\x7f')) {
    invalid(`skill entry ${JSON.stringify(entry)} contains a control character`);
  }
  if (entry.includes('/')) {
    if (entry.split('/').some((segment) => segment === '..')) invalid(`skill path ${JSON.stringify(entry)} contains a .. traversal segment`);
    return;
  }
  if (entry.includes('..') || !/^[A-Za-z0-9][A-Za-z0-9._-]*$/.test(entry)) {
    invalid(`skill name ${JSON.stringify(entry)} is not [A-Za-z0-9][A-Za-z0-9._-]*`);
  }
}

function normalizeSkills(input: unknown): string[] {
  if (input === undefined) return [];
  const entries = Array.isArray(input) ? input : typeof input === 'string' ? input.split(',') : invalid('skills must be an array or a comma-separated string');
  const skills: string[] = [];
  for (const entry of entries) {
    if (typeof entry !== 'string') invalid('every skill entry must be a string');
    const trimmed = entry.trim();
    if (!trimmed) continue;
    validateSkillEntry(trimmed);
    skills.push(trimmed);
  }
  return skills;
}

function checkPermission(role: LegalRole, permission: PermissionTier): void {
  if (PERMISSION_RANK[permission] > PERMISSION_RANK[CEILING[role]]) {
    invalid(`permission ${permission} raises ${role} above its ceiling ${CEILING[role]}`);
  }
}

function parsePermission(role: LegalRole, raw: string): PermissionTier {
  if (raw !== 'planner' && raw !== 'reviewer' && raw !== 'worker') invalid(`permission ${JSON.stringify(raw)} is not one of planner, reviewer, worker`);
  checkPermission(role, raw);
  return raw;
}

export function parseRoleProfile(role: LegalRole, content: string, file = `${role}.md`): RoleProfile {
  const normalized = content.replace(/\r\n/g, '\n');
  const lines = normalized.split('\n');
  if (lines[0] !== '---') invalid(`${file}: frontmatter must start with --- on the first line`);
  let permission = defaultPermission(role);
  const skillInputs: string[] = [];
  let closed = false;
  let index = 1;
  for (; index < lines.length; index += 1) {
    const line = lines[index]!;
    if (line === '---') {
      closed = true;
      index += 1;
      break;
    }
    if (!line.trim()) continue;
    const colon = line.indexOf(':');
    if (colon === -1) invalid(`${file}: frontmatter line is not \`key: value\`: ${JSON.stringify(line)}`);
    const key = line.slice(0, colon).trim();
    const value = line.slice(colon + 1).trim();
    if (key === 'permission') {
      permission = parsePermission(role, value);
    } else if (key === 'skills') {
      skillInputs.push(...normalizeSkills(value));
    } else {
      invalid(`${file}: unknown frontmatter key ${JSON.stringify(key)}; recognized keys are permission and skills`);
    }
  }
  if (!closed) invalid(`${file}: frontmatter never closes with ---`);
  const body = lines.slice(index).join('\n').trim();
  return { role, permission, skills: skillInputs, body, content: normalized, path: file, exists: true };
}

export function serializeRoleProfile(input: { role: LegalRole; permission: PermissionTier; skills: string[]; body: string }): string {
  const lines = ['---', `permission: ${input.permission}`, `skills: ${input.skills.join(', ')}`, '---'];
  const body = input.body.trim();
  return `${lines.join('\n')}\n${body ? `${body}\n` : ''}`;
}

export async function readRoleProfile(role: LegalRole, options: RoleEnvironment): Promise<RoleProfile> {
  const root = rolesRoot(options);
  const file = rolePath(root, role);
  let content: string;
  try {
    content = await readFile(file, 'utf8');
  } catch (error) {
    if ((error as { code?: string }).code === 'ENOENT') {
      return { role, permission: defaultPermission(role), skills: [], body: '', content: '', path: file, exists: false };
    }
    throw new SnapshotReadError(502, `cannot read role profile ${file}: ${(error as Error).message}`);
  }
  return parseRoleProfile(role, content, file);
}

export async function listRoleProfiles(options: RoleEnvironment): Promise<RoleSummary[]> {
  const summaries: RoleSummary[] = [];
  for (const role of LEGAL_ROLES) {
    try {
      const profile = await readRoleProfile(role, options);
      summaries.push({ role, exists: profile.exists, permission: profile.permission, skills: profile.skills });
    } catch (error) {
      if (!(error instanceof SnapshotReadError)) throw error;
      summaries.push({ role, exists: true, permission: defaultPermission(role), skills: [], error: error.message });
    }
  }
  return summaries;
}

export type RoleSaveInput = { permission?: PermissionTier; skills: string[]; body: string };

function readSaveInput(input: unknown): RoleSaveInput {
  if (typeof input !== 'object' || input === null || Array.isArray(input)) invalid('role save body must be a JSON object');
  const record = input as Record<string, unknown>;
  for (const key of Object.keys(record)) {
    if (key !== 'permission' && key !== 'skills' && key !== 'body') invalid(`unknown role save field ${JSON.stringify(key)}; allowed fields are permission, skills, body`);
  }
  if (record.permission !== undefined && typeof record.permission !== 'string') invalid('permission must be a string');
  if (record.body !== undefined && typeof record.body !== 'string') invalid('body must be a string');
  return {
    permission: record.permission as PermissionTier | undefined,
    skills: normalizeSkills(record.skills),
    body: (record.body as string | undefined) ?? '',
  };
}

export async function saveRoleProfile(role: LegalRole, input: unknown, options: RoleEnvironment): Promise<RoleProfile> {
  const save = readSaveInput(input);
  const permission = save.permission ?? defaultPermission(role);
  checkPermission(role, permission);
  const content = serializeRoleProfile({ role, permission, skills: save.skills, body: save.body });
  parseRoleProfile(role, content, `${role}.md`);
  const root = rolesRoot(options);
  const file = rolePath(root, role);
  await mkdir(root, { recursive: true });
  const temporary = path.join(root, `.${role}.md.${randomUUID()}.tmp`);
  try {
    await writeFile(temporary, content, { flag: 'wx', mode: 0o644 });
    await rename(temporary, file);
  } catch (error) {
    await unlink(temporary).catch(() => {});
    throw new SnapshotReadError(502, `cannot write role profile ${file}: ${(error as Error).message}`);
  }
  return parseRoleProfile(role, content, file);
}

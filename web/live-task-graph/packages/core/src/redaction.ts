import type { GraphDocument, GraphNode, RedactionConfig } from './types.js';

export const REDACTION_MANIFEST = [
  'absolute local paths',
  'terminal identifiers',
  'session identifiers',
  'capability tokens (never included)',
];

const SECRET_KEY = /(capability|lease|coordinator|auth|access|refresh|bearer)[_-]?(token|digest|secret|key)|^(token|secret|password|credential)$/i;

const ABSOLUTE_PATH =
  /(?:\/Volumes\/[^\s"']+|\/Users\/[^\s"']+|\/home\/[^\s"']+|[A-Za-z]:\\[^\s"']+)/g;

export function maskTerminal(value: string): string {
  if (!value) return value;
  if (value.includes('•')) return value;
  return 't••';
}

export function maskSession(value: string): string {
  if (!value) return value;
  if (value.includes('•')) return value;
  return 'sess-••••';
}

export function redactPath(value: string): string {
  if (!value) return value;
  if (value.startsWith('/')) {
    const base = value.split('/').filter(Boolean).pop() ?? 'path';
    return `~/…/${base}`;
  }
  return value.replace(ABSOLUTE_PATH, (match) => {
    const base = match.split(/[\\/]/).filter(Boolean).pop() ?? 'path';
    return `~/…/${base}`;
  });
}

function scrubStrings<T>(value: T): T {
  if (typeof value === 'string') return redactPath(value) as T;
  if (Array.isArray(value)) return value.map((item) => scrubStrings(item)) as T;
  if (value && typeof value === 'object') {
    const out: Record<string, unknown> = {};
    for (const [key, item] of Object.entries(value as Record<string, unknown>)) {
      if (SECRET_KEY.test(key)) continue;
      if (key === 'terminal' && typeof item === 'string') out[key] = maskTerminal(item);
      else if (key === 'session' && typeof item === 'string') out[key] = maskSession(item);
      else if ((key === 'pathPrivate' || key === 'repoPathPrivate') && typeof item === 'string') {
        out[key] = redactPath(item);
      } else out[key] = scrubStrings(item);
    }
    return out as T;
  }
  return value;
}

function redactNode(node: GraphNode): GraphNode {
  return scrubStrings(node);
}

export function redactDocument(
  document: GraphDocument,
  options: { stripCommands?: boolean } = {},
): GraphDocument {
  const cloned = JSON.parse(JSON.stringify(document)) as GraphDocument;
  const scrubbed = scrubStrings(cloned);
  const stripCommands = options.stripCommands ?? true;
  scrubbed.nodes = scrubbed.nodes.map((node) => {
    const clean = redactNode(node);
    if (stripCommands && clean.wait) {
      const { command: _command, ...rest } = clean.wait;
      clean.wait = rest;
    }
    return clean;
  });
  scrubbed.managers = scrubbed.managers.map((manager) => {
    const clean = scrubStrings(manager);
    return clean;
  });
  scrubbed.redaction = { enabled: true, manifest: [...REDACTION_MANIFEST] };
  scrubbed.redacted = true;
  scrubbed.redactionManifest = [...REDACTION_MANIFEST];
  if (scrubbed.source?.repo) {
    scrubbed.source = { ...scrubbed.source, repo: scrubbed.source.repo };
  }
  return scrubbed;
}

export function redactionConfig(enabled: boolean): RedactionConfig {
  return { enabled, manifest: enabled ? [...REDACTION_MANIFEST] : [] };
}

export type SharePayload = {
  formatVersion: 1;
  kind: 'torcho.graph.snapshot';
  snapshotId: string;
  generatedAt: string;
  planVersion: string;
  stateRevision: number;
  redacted: boolean;
  redactionManifest: string[];
  checksum: string;
  change: Record<string, unknown>;
  document: GraphDocument;
};

export function fnv1a64(input: string): string {
  let hash = 0xcbf29ce484222325n;
  const prime = 0x100000001b3n;
  const mask = 0xffffffffffffffffn;
  for (let i = 0; i < input.length; i += 1) {
    hash ^= BigInt(input.charCodeAt(i));
    hash = (hash * prime) & mask;
  }
  return hash.toString(16).padStart(16, '0');
}

export function checksumDocument(document: GraphDocument): string {
  const { redacted: _redacted, redactionManifest: _manifest, ...rest } = document;
  return fnv1a64(JSON.stringify(rest));
}

export function buildSharePayload(
  document: GraphDocument,
  options: { snapshotId?: string; generatedAt?: string; redact?: boolean } = {},
): SharePayload {
  const redact = options.redact ?? true;
  const prepared = redact ? redactDocument(document) : document;
  const snapshotId = options.snapshotId ?? `snap_${fnv1a64(`${document.id}:${document.planSha}:${document.stateRevision}`).slice(0, 8)}`;
  const payload: SharePayload = {
    formatVersion: 1,
    kind: 'torcho.graph.snapshot',
    snapshotId,
    generatedAt: options.generatedAt ?? document.generatedAt,
    planVersion: document.planVersion,
    stateRevision: document.stateRevision,
    redacted: redact,
    redactionManifest: redact ? [...REDACTION_MANIFEST] : [],
    checksum: '',
    change: document.change ?? {},
    document: prepared,
  };
  payload.checksum = fnv1a64(JSON.stringify({ ...payload, checksum: '' }));
  return payload;
}

export function verifySharePayload(payload: SharePayload): boolean {
  const expected = fnv1a64(JSON.stringify({ ...payload, checksum: '' }));
  return expected === payload.checksum;
}

export function buildShareUrl(
  baseUrl: string,
  payload: Pick<SharePayload, 'snapshotId' | 'redacted'>,
  options: { view?: string; node?: string; embed?: boolean } = {},
): string {
  const params = new URLSearchParams();
  params.set('view', options.view ?? 'plan');
  if (options.node) params.set('node', options.node);
  params.set('redact', payload.redacted ? '1' : '0');
  if (options.embed) params.set('embed', '1');
  return `${baseUrl.replace(/\/$/, '')}/s/${payload.snapshotId}?${params.toString()}`;
}

export function buildEmbedSnippet(url: string, title = 'Live task graph'): string {
  return `<iframe src="${url}" title="${title}" style="width:100%;height:720px;border:0" loading="lazy"></iframe>`;
}

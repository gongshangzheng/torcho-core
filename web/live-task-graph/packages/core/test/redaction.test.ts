import { describe, expect, it } from 'vitest';
import {
  REDACTION_MANIFEST,
  buildEmbedSnippet,
  buildSharePayload,
  buildShareUrl,
  checksumDocument,
  maskSession,
  maskTerminal,
  redactDocument,
  redactPath,
  verifySharePayload,
} from '../src/index.js';
import { leaf, makeDoc, scope } from './helpers.js';

function sensitiveDoc() {
  return makeDoc([
    scope('change'),
    scope('1'),
    leaf('1.1', {
      taskState: 'DOING',
      files: ['/Volumes/LEGION_PSSD/code/project/src/a.ts', 'crates/core/src/lib.rs'],
      runtime: {
        runId: 'r-1',
        attempt: 1,
        state: 'NeedsHuman',
        terminal: 't31',
        session: 'sess-abcd1234',
        reportLocation: '/Users/alice/worktrees/wt/report.md',
        history: [],
      },
      runtime2: { lease_token: 'secret-lease-token', capability_token: 'cap-token-123' },
      wait: {
        type: 'approval',
        reason: '验收失败',
        command: "torcho decide r-1 retry --reason 'x'",
      },
      assignment: {
        workspace: {
          name: 'wt-1',
          branch: 'torcho/1.1',
          pathPublic: '~/worktrees/wt-1',
          pathPrivate: '/Volumes/LEGION_PSSD/Developer/worktrees/wt-1',
          status: 'active',
        },
        lease: { id: 'l-1', generation: 1, mode: 'write', verification: 'active' },
      },
    }),
  ], {
    source: { adapter: 'torcho', repo: '/Users/alice/code/project', branch: 'main' },
    managers: [{
      id: 'M1',
      name: 'manager-1',
      runId: 'r-m1',
      roleKind: 'Manager',
      state: 'Executing',
      scope: ['1'],
      terminal: 't1',
      session: 'sess-mgr-9999',
      coordinator_token: 'coord-secret-xyz',
    } as never],
  });
}

describe('redaction primitives', () => {
  it('masks terminal and session identifiers idempotently', () => {
    expect(maskTerminal('t31')).toBe('t••');
    expect(maskTerminal('t••')).toBe('t••');
    expect(maskSession('sess-abcd1234')).toBe('sess-••••');
    expect(maskSession('sess-••••')).toBe('sess-••••');
  });

  it('replaces absolute local paths and keeps relative paths', () => {
    expect(redactPath('/Volumes/LEGION_PSSD/code/project/src/a.ts')).toBe('~/…/a.ts');
    expect(redactPath('/Users/alice/report.md')).toBe('~/…/report.md');
    expect(redactPath('C:\\Users\\alice\\x.txt')).toBe('~/…/x.txt');
    expect(redactPath('crates/core/src/lib.rs')).toBe('crates/core/src/lib.rs');
    expect(redactPath('~/worktrees/wt-1')).toBe('~/worktrees/wt-1');
  });
});

describe('redactDocument', () => {
  it('scrubs paths, terminal/session ids, tokens and executable commands while preserving structure', () => {
    const doc = sensitiveDoc();
    const redacted = redactDocument(doc);
    const json = JSON.stringify(redacted);
    expect(redacted.redacted).toBe(true);
    expect(redacted.redaction.enabled).toBe(true);
    expect(redacted.redactionManifest).toEqual(REDACTION_MANIFEST);
    expect(json).not.toContain('/Volumes/LEGION_PSSD');
    expect(json).not.toContain('/Users/alice');
    expect(json).not.toContain('t31');
    expect(json).not.toContain('sess-abcd1234');
    expect(json).not.toContain('sess-mgr-9999');
    expect(json).not.toContain('cap-token-123');
    expect(json).not.toContain('secret-lease-token');
    expect(json).not.toContain('coord-secret-xyz');
    expect(json).not.toContain('torcho decide');
    const node = redacted.nodes.find((n) => n.id === '1.1');
    expect(node?.runtime?.terminal).toBe('t••');
    expect(node?.runtime?.session).toBe('sess-••••');
    expect(node?.files[0]).toBe('~/…/a.ts');
    expect(node?.wait?.command).toBeUndefined();
    expect(node?.wait?.reason).toBe('验收失败');
    expect(node?.assignment?.workspace?.pathPublic).toBe('~/worktrees/wt-1');
    expect(redacted.source.repo).toBe('~/…/project');
    expect(redacted.managers[0]?.terminal).toBe('t••');
    expect(redacted.managers[0]?.session).toBe('sess-••••');
    expect(redacted.nodes).toHaveLength(doc.nodes.length);
  });

  it('does not mutate the input document and can retain commands for private previews', () => {
    const doc = sensitiveDoc();
    const snapshot = JSON.stringify(doc);
    const redacted = redactDocument(doc, { stripCommands: false });
    expect(JSON.stringify(doc)).toBe(snapshot);
    expect(redacted.nodes.find((n) => n.id === '1.1')?.wait?.command).toContain('torcho decide');
  });
});

describe('share payload, checksum and links', () => {
  it('builds a redacted snapshot with version metadata and a verifiable checksum', () => {
    const doc = sensitiveDoc();
    const payload = buildSharePayload(doc, { generatedAt: '2026-12-17T12:00:00Z', snapshotId: 'snap_test' });
    expect(payload).toMatchObject({
      formatVersion: 1,
      kind: 'torcho.graph.snapshot',
      snapshotId: 'snap_test',
      generatedAt: '2026-12-17T12:00:00Z',
      planVersion: doc.planVersion,
      stateRevision: doc.stateRevision,
      redacted: true,
    });
    expect(payload.redactionManifest).toEqual(REDACTION_MANIFEST);
    expect(payload.document.redacted).toBe(true);
    expect(verifySharePayload(payload)).toBe(true);
    expect(checksumDocument(doc)).not.toBe(checksumDocument(payload.document));
    expect(JSON.stringify(payload)).not.toContain('/Volumes/LEGION_PSSD');
    const tampered = { ...payload, stateRevision: payload.stateRevision + 1 };
    expect(verifySharePayload(tampered)).toBe(false);
  });

  it('supports explicit unredacted private export only when requested', () => {
    const doc = sensitiveDoc();
    const payload = buildSharePayload(doc, { redact: false });
    expect(payload.redacted).toBe(false);
    expect(payload.redactionManifest).toEqual([]);
    expect(payload.document.redacted).not.toBe(true);
  });

  it('creates token-free share URLs and iframe snippets', () => {
    const url = buildShareUrl('https://host.example/', { snapshotId: 'snap_1', redacted: true }, { view: 'waves', node: '1.2', embed: true });
    expect(url).toBe('https://host.example/s/snap_1?view=waves&node=1.2&redact=1&embed=1');
    expect(url).not.toMatch(/token|secret/i);
    expect(buildEmbedSnippet('https://host.example/s/snap_1')).toContain('<iframe src="https://host.example/s/snap_1"');
  });
});

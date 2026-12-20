import { describe, expect, it } from 'vitest';
import exampleSnapshot from '../../../docs/design/examples/graph-snapshot.example.json';
import {
  TorchoContractError,
  SseParser,
  mapConflicts,
  mapManagers,
  mapNode,
  mapTorchoSnapshot,
  parseGraphDelta,
  parseSseMessage,
} from '../src/index.js';
import type { TorchoGraphSnapshot } from '../src/index.js';

const example = exampleSnapshot as unknown as TorchoGraphSnapshot;

describe('mapTorchoSnapshot on the design snapshot example', () => {
  const doc = mapTorchoSnapshot(example);

  it('maps change metadata, managers, versions and redaction facts', () => {
    expect(doc.protocolVersion).toBe(1);
    expect(doc.id).toBe('torcho-graph-view');
    expect(doc.planVersion).toBe('v12');
    expect(doc.planSha).toBe('a81c4e2b7d9c');
    expect(doc.stateRevision).toBe(128);
    expect(doc.source).toMatchObject({ adapter: 'torcho', taskModel: 'leaf-v1', validator: 'openspec · strict', branch: 'worktree/torcho-graph-view' });
    expect(doc.redacted).toBe(true);
    expect(doc.redaction.enabled).toBe(true);
    expect(doc.redaction.manifest).toEqual(example.redactionManifest);
    expect(doc.managers.map((m) => m.id)).toEqual(['M1', 'M2']);
    expect(doc.managers[0]?.scope).toEqual(['1', '2']);
    expect(doc.versions).toHaveLength(3);
    expect(doc.timeline).toHaveLength(18);
    expect(doc.planDiff?.to).toBe('v12');
  });

  it('keeps task, runtime and assignment dimensions independent on each node', () => {
    expect(doc.nodes).toHaveLength(15);
    const human = doc.nodes.find((n) => n.id === '3.1');
    expect(human).toMatchObject({ taskState: 'DOING', taskStateSource: 'openspec' });
    expect(human?.runtime?.state).toBe('NeedsHuman');
    expect(human?.wait?.type).toBe('approval');
    expect(human?.assignment?.managerId).toBe('M2');
    expect(human?.assignment?.managerRunId).toBe('r-mgr02');
    expect(human?.assignment?.workspace?.name).toBe('relish');
    expect(human?.assignment?.lease).toMatchObject({ id: 'l-a551', mode: 'write', verification: 'released' });
    expect(human?.acceptance[0]).toMatchObject({ status: 'fail', command: 'cargo test -p herdr-core --test graph_evidence' });
    const verified = doc.nodes.find((n) => n.id === '4.1');
    expect(verified?.taskState).toBe('DOING');
    expect(verified?.runtime?.state).toBe('Verified');
    expect(verified?.wait?.type).toBe('reap');
    const blocked = doc.nodes.find((n) => n.id === '2.2');
    expect(blocked?.taskState).toBe('TODO');
    expect(blocked?.runtime).toBeUndefined();
    expect(blocked?.wait?.type).toBe('resource');
    expect(blocked?.admission).toMatchObject({ blocked: true, kind: 'resource_conflict', holders: ['1.2', '2.1'] });
  });

  it('rebuilds tree, dependency and conflict edges with derived waves, readiness and critical path', () => {
    const tree = doc.edges.filter((e) => e.kind === 'tree');
    const deps = doc.edges.filter((e) => e.kind === 'dependency');
    const conflicts = doc.edges.filter((e) => e.kind === 'conflict');
    expect(tree).toHaveLength(14);
    expect(deps).toHaveLength(doc.nodes.reduce((sum, node) => sum + node.dependsOn.length, 0));
    expect(conflicts).toHaveLength(3);
    expect(conflicts.map((e) => e.label).sort()).toEqual(['shared-cargo', 'shared-cargo', '写域重叠 graph/**']);
    expect(doc.conflicts.map((c) => c.id)).toEqual([
      'conflict:3.2->1.2:write',
      'conflict:2.2->1.2:resource',
      'conflict:2.2->2.1:resource',
    ]);
    expect(doc.derived.waves).toMatchObject({ '1.1': 1, '1.2': 2, '2.1': 2, '2.2': 2, '2.3': 3, '3.1': 2, '3.2': 1, '3.3': 3, '4.1': 2, '4.2': 2 });
    expect(doc.derived.readiness['2.2']).toBe('blocked_resource');
    expect(doc.derived.readiness['3.2']).toBe('blocked_write');
    expect(doc.derived.readiness['2.3']).toBe('blocked_dependency');
    expect(doc.derived.readiness['4.2']).toBe('ready');
    expect(doc.derived.criticalPath.nodeIds).toEqual(['1.1', '2.1', '2.3']);
    expect(doc.edges.find((e) => e.id === 'dep:1.2->1.1')?.status).toBe('satisfied');
    expect(doc.evidenceChains.map((chain) => chain.nodeId)).toContain('3.1');
  });

  it('maps single nodes and managers with defaults for sparse inputs', () => {
    const managers = mapManagers({ M1: example.managers && !Array.isArray(example.managers) ? example.managers.M1! : undefined as never });
    expect(managers).toHaveLength(1);
    expect(mapManagers(undefined)).toEqual([]);
    expect(mapConflicts([{ from: 'a', to: 'b', kind: 'write', label: 'overlap' }])[0]?.id).toBe('conflict:a->b:write');
    const sparse = mapNode(
      {
        id: 'x',
        position: '9',
        kind: 'leaf',
        parentId: null,
        title: 'Sparse',
        state: 'TODO',
        acceptance: [{ text: 'only text', cmd: 'echo ok' }],
      },
      [],
    );
    expect(sparse.acceptance).toEqual([{ id: 'ac-9-1', text: 'only text', command: 'echo ok', status: 'pending', detail: undefined }]);
    expect(sparse.files).toEqual([]);
    expect(sparse.assignment?.managerId).toBeUndefined();
  });

  it('synthesizes waits when the snapshot omits them', () => {
    const snapshot: TorchoGraphSnapshot = {
      formatVersion: 1,
      kind: 'torcho.graph.snapshot',
      generatedAt: '2026-12-17T00:00:00Z',
      planVersion: 'v1',
      stateRevision: 1,
      change: { id: 'c1', title: 'C1' },
      nodes: [
        { id: 'a', position: '1', kind: 'leaf', parentId: null, title: 'A', state: 'DONE' },
        { id: 'b', position: '2', kind: 'leaf', parentId: null, title: 'B', state: 'TODO', dependsOn: ['a'] },
      ],
    };
    const mapped = mapTorchoSnapshot(snapshot);
    expect(mapped.nodes.find((n) => n.id === 'a')?.wait?.type).toBe('none');
    expect(mapped.nodes.find((n) => n.id === 'b')?.wait?.type).toBe('none');
    expect(mapped.edges.find((e) => e.id === 'dep:b->a')?.status).toBe('satisfied');
  });
});

describe('SSE parsing contracts', () => {
  it('parses chunked SSE blocks, comments, multi-line data and CRLF', () => {
    const parser = new SseParser();
    const first = parser.push(': heartbeat\n\nid: 7\ndata: {"seq":7,\ndata: "stateRevision":7}\n\nevent: delta\r\ndata: {"seq":8}\r\n\r\npartial');
    expect(first).toHaveLength(2);
    expect(first[0]).toMatchObject({ id: '7', data: '{"seq":7,\n"stateRevision":7}' });
    expect(first[1]).toMatchObject({ event: 'delta', data: '{"seq":8}' });
    expect(new SseParser().push('data: partial\ndata: more\n\n')[0]?.data).toBe('partial\nmore');
  });

  it('validates GraphDelta envelopes and rejects contract violations', () => {
    const valid = { seq: 129, stateRevision: 129, producedAt: '2026-12-17T16:43:18+08:00', type: 'run.state', payload: {} };
    expect(parseGraphDelta(valid)).toMatchObject({ seq: 129, type: 'run.state' });
    const bad = [
      null,
      { ...valid, seq: '129' },
      { ...valid, stateRevision: undefined },
      { ...valid, type: 'run.exploded' },
      { ...valid, producedAt: undefined },
      { ...valid, payload: 'x' },
    ];
    for (const input of bad) expect(() => parseGraphDelta(input)).toThrow(TorchoContractError);
  });

  it('parses SSE messages into deltas and rejects mismatched event names or bad JSON', () => {
    const data = JSON.stringify({ seq: 129, stateRevision: 129, producedAt: 't', type: 'graph.revision', payload: {} });
    expect(parseSseMessage({ data })).toMatchObject({ seq: 129, type: 'graph.revision' });
    expect(parseSseMessage({ event: 'graph.revision', data })).toMatchObject({ seq: 129 });
    expect(() => parseSseMessage({ event: 'run.state', data })).toThrow('does not match delta type');
    expect(() => parseSseMessage({ data: '{oops' })).toThrow('valid JSON');
  });
});

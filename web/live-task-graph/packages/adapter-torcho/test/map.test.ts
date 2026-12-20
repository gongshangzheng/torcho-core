import { describe, expect, it } from 'vitest';
import {
  AGENT_STATES,
  CORE_NODE_EVENTS,
  CORE_NODE_STATES,
  GROUP_MODES,
  GROUP_STATES,
  SseParser,
  TorchoContractError,
  buildAgentTree,
  formatDecisionQualifiedId,
  formatDecisionShortId,
  isNeedsAuthorityWait,
  mapConflicts,
  mapManagers,
  mapNode,
  mapTorchoSnapshot,
  parseGraphDelta,
  parseSseMessage,
} from '../src/index.js';
import type { TorchoGraphSnapshot } from '../src/index.js';

function sampleCoreSnapshot(): TorchoGraphSnapshot {
  return {
    formatVersion: 1,
    kind: 'torcho.core_graph.snapshot',
    generatedAt: '2026-12-21T02:00:00Z',
    planVersion: 'v2',
    stateRevision: 20,
    change: {
      id: 'torcho-core-state-machine-impl',
      title: 'Core SM Alignment',
      planSha: 'abc123def456',
      taskModel: 'leaf-v1',
      validator: 'openspec strict',
      branch: 'gongshangzheng/feat-live-task-graph',
    },
    newlyReady: [{ id: 'task-2', title: 'Claim board task', wave: 2 }],
    blockedDownstream: [{ id: 'task-3', title: 'Pending downstream', reason: 'dependency_aborted' }],
    agents: [
      {
        agent_uuid: 'ag-root',
        display_name: 'coordinator',
        revision: 3,
        state: 'active',
        parent_agent_uuid: null,
        node_queue: [],
        inbox: [],
        revocation_epoch: 1,
        sandbox_state: { state: 'enforced', backend: 'seatbelt', max_revocation_epoch: 1, active_grant_ids: ['g-root'] },
        window_mode: 'visible',
      },
      {
        agent_uuid: 'ag-child',
        display_name: 'worker-1',
        revision: 2,
        state: 'active',
        parent_agent_uuid: 'ag-root',
        node_queue: [{ node_uuid: 'task-1', admission_id: 'adm-1', expected_attempt: 1 }],
        inbox: [],
        revocation_epoch: 2,
        sandbox_state: { state: 'failed_closed', reason: 'missing_profile' },
        window_mode: 'visible',
      },
    ],
    groups: [
      {
        group_uuid: 'grp-1',
        revision: 1,
        state: 'active',
        mode: 'claim_board',
        owner_agent_uuid: 'ag-root',
        member_agent_uuids: ['ag-root', 'ag-child'],
        joined_seq: { 'ag-root': 0, 'ag-child': 1 },
        acceptance_gate: 'vitest run',
      },
    ],
    decisions: [
      {
        key: { owner_agent_uuid: 'ag-child', seq: 4 },
        node_uuid: 'task-1',
        stage: 'routing',
        decision_owner: 'ag-child',
        claim_state: { state: 'owned' },
        options: [
          { option_id: 'forward_parent', meaning: 'escalate to parent' },
          { option_id: 'needs_authority', meaning: 'suspend for authority' },
        ],
        state: { state: 'suspended_needs_authority', reason: 'invalid choice', invalid_choice: 'guess' },
        revision: 2,
      },
    ],
    nodes: [
      { id: 'change', kind: 'change', parentId: null, title: 'Change', state: 'DOING' },
      {
        id: 'task-1',
        kind: 'leaf',
        parentId: 'change',
        title: 'Task 1',
        state: 'DOING',
        coreNode: {
          node_uuid: 'task-1',
          revision: 4,
          state: 'waiting',
          attempt: 1,
          acceptance_gate: 'vitest run',
          code_writers: ['ag-child'],
          agent_uuid: 'ag-child',
          group_uuid: 'grp-1',
          wait: {
            wait_reason: 'needs_authority',
            wait_owner: 'ag-root',
            release_event: 'SignalReady',
            return_point: 'active',
          },
        },
      },
      {
        id: 'task-2',
        kind: 'leaf',
        parentId: 'change',
        title: 'Task 2',
        state: 'TODO',
        dependsOn: ['task-1'],
        coreNode: {
          node_uuid: 'task-2',
          revision: 1,
          state: 'pending',
          attempt: 0,
        },
      },
      {
        id: 'task-3',
        kind: 'leaf',
        parentId: 'change',
        title: 'Task 3',
        state: 'DOING',
        coreNode: {
          node_uuid: 'task-3',
          revision: 3,
          state: 'verifying',
          attempt: 1,
          deterministic_receipt: 'sha256:receipt',
        },
      },
    ],
    conflicts: [],
  };
}

describe('core_sm enum constants and helpers', () => {
  it('exposes exact core_sm state and mode vocabularies', () => {
    expect(CORE_NODE_STATES).toHaveLength(8);
    expect(CORE_NODE_EVENTS).toHaveLength(11);
    expect(CORE_NODE_EVENTS).not.toContain('retry');
    expect(AGENT_STATES).toHaveLength(8);
    expect(GROUP_STATES).toEqual(['active', 'waiting', 'archived']);
    expect(GROUP_MODES).toEqual(['hierarchical', 'claim_board', 'best_of_n']);
  });

  it('formats decision keys as dec-<N> and <agent>/dec-<N>', () => {
    expect(formatDecisionShortId({ owner_agent_uuid: 'ag-1', seq: 7 })).toBe('dec-7');
    expect(formatDecisionQualifiedId('worker', { owner_agent_uuid: 'ag-1', seq: 7 })).toBe('worker/dec-7');
  });

  it('validates parent_agent_uuid trees and rejects dangling pointers and cycles', () => {
    const snap = sampleCoreSnapshot();
    const ok = buildAgentTree(snap.agents ?? []);
    expect(ok.ok).toBe(true);
    if (ok.ok) {
      expect(ok.roots).toHaveLength(1);
      expect(ok.roots[0]?.children[0]?.agent.agent_uuid).toBe('ag-child');
    }

    const dangling = buildAgentTree([
      { ...snap.agents![1]!, parent_agent_uuid: 'missing-parent' },
    ]);
    expect(dangling.ok).toBe(false);
    if (!dangling.ok) expect(dangling.code).toBe('parent_integrity_error');

    const cyclic = buildAgentTree([
      { ...snap.agents![0]!, parent_agent_uuid: 'ag-child' },
      { ...snap.agents![1]!, parent_agent_uuid: 'ag-root' },
    ]);
    expect(cyclic.ok).toBe(false);
    if (!cyclic.ok) expect(cyclic.code).toBe('parent_integrity_error');
  });

  it('detects NeedsAuthority wait state from node wait or decision state', () => {
    expect(isNeedsAuthorityWait('needs_authority', null)).toBe(true);
    expect(
      isNeedsAuthorityWait(null, sampleCoreSnapshot().decisions![0]!),
    ).toBe(true);
    expect(isNeedsAuthorityWait('other', null)).toBe(false);
  });
});

describe('mapTorchoSnapshot on core_sm snapshot', () => {
  const doc = mapTorchoSnapshot(sampleCoreSnapshot());

  it('maps standalone readonly bridge source, agents, groups, decisions and cache hints', () => {
    expect(doc.source).toMatchObject({ adapter: 'torcho', bridge: 'readonly-local' });
    expect(doc.agents).toHaveLength(2);
    expect(doc.groups?.[0]?.mode).toBe('claim_board');
    expect(doc.decisions?.[0]?.short_id).toBe('dec-4');
    expect(doc.newlyReady).toHaveLength(1);
    expect(doc.blockedDownstream).toHaveLength(1);
  });

  it('joins Node, Agent sandbox, Group mode, Decision and NeedsAuthority facts onto GraphNode', () => {
    const task1 = doc.nodes.find((n) => n.id === 'task-1');
    expect(task1?.runtime).toMatchObject({
      nodeUuid: 'task-1',
      state: 'waiting',
      attempt: 1,
      revision: 4,
      agentUuid: 'ag-child',
      agentState: 'active',
      parentAgentUuid: 'ag-root',
      revocationEpoch: 2,
      windowMode: 'visible',
      groupUuid: 'grp-1',
      groupMode: 'claim_board',
      decisionId: 'dec-4',
      needsAuthority: true,
    });
    expect(task1?.runtime?.sandboxState).toEqual({ state: 'failed_closed', reason: 'missing_profile' });
    expect(task1?.wait?.type).toBe('needs_authority');

    const task3 = doc.nodes.find((n) => n.id === 'task-3');
    expect(task3?.runtime?.state).toBe('verifying');
    expect(task3?.runtime?.deterministicReceipt).toBe('sha256:receipt');
    expect(task3?.wait?.type).toBe('approval');
  });

  it('maps single nodes, managers and conflicts cleanly', () => {
    expect(mapManagers(undefined)).toEqual([]);
    expect(mapConflicts([{ from: 'a', to: 'b', kind: 'write', label: 'overlap' }])[0]?.id).toBe('conflict:a->b:write');
    const sparse = mapNode({
      id: 'x',
      kind: 'leaf',
      parentId: null,
      title: 'Sparse',
      state: 'TODO',
      acceptance: [{ text: 'only text', cmd: 'echo ok' }],
    }, []);
    expect(sparse.acceptance).toEqual([{ id: 'ac-x-1', text: 'only text', command: 'echo ok', status: 'pending', detail: undefined }]);
  });
});

describe('SSE parsing contracts', () => {
  it('parses chunked SSE blocks, comments, multi-line data and CRLF', () => {
    const parser = new SseParser();
    const first = parser.push(': heartbeat\n\nid: 7\ndata: {"seq":7,\ndata: "stateRevision":7}\n\nevent: delta\r\ndata: {"seq":8}\r\n\r\npartial');
    expect(first).toHaveLength(2);
    expect(first[0]).toMatchObject({ id: '7', data: '{"seq":7,\n"stateRevision":7}' });
    expect(first[1]).toMatchObject({ event: 'delta', data: '{"seq":8}' });
  });

  it('accepts core_sm deltas and rejects legacy lease.changed', () => {
    const valid = { seq: 129, stateRevision: 129, producedAt: '2026-12-21T02:00:00Z', type: 'node.transitioned', payload: {} };
    expect(parseGraphDelta(valid)).toMatchObject({ seq: 129, type: 'node.transitioned' });
    expect(parseGraphDelta({ ...valid, type: 'agent.sandbox' }).type).toBe('agent.sandbox');
    expect(parseGraphDelta({ ...valid, type: 'group.updated' }).type).toBe('group.updated');
    expect(parseGraphDelta({ ...valid, type: 'decision.updated' }).type).toBe('decision.updated');
    expect(() => parseGraphDelta({ ...valid, type: 'lease.changed' })).toThrow(TorchoContractError);
  });

  it('parses SSE messages into deltas and rejects mismatched event names or bad JSON', () => {
    const data = JSON.stringify({ seq: 129, stateRevision: 129, producedAt: 't', type: 'graph.revision', payload: {} });
    expect(parseSseMessage({ data })).toMatchObject({ seq: 129, type: 'graph.revision' });
    expect(() => parseSseMessage({ event: 'run.state', data })).toThrow('does not match delta type');
    expect(() => parseSseMessage({ data: '{oops' })).toThrow('valid JSON');
  });
});

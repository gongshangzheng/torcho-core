import { describe, expect, it } from 'vitest';
import {
  REPLAY_SPEEDS,
  advanceReplay,
  computeFrameDiff,
  createReplayState,
  cycleReplaySpeed,
  frameOps,
  setReplayIndex,
} from '../src/index.js';
import type { ReplayFrame } from '../src/index.js';
import { leaf, makeDoc, scope } from './helpers.js';

function frameDoc(index: number) {
  const nodes = [scope('change'), scope('1'), leaf('1.1')];
  if (index >= 1) nodes.push(leaf('1.2', { dependsOn: ['1.1'] }));
  if (index >= 2) {
    nodes.find((n) => n.id === '1.1')!.taskState = 'DONE';
    nodes.push(leaf('1.3', { dependsOn: ['1.2'], parentId: '1', position: '1.3' }));
  }
  if (index >= 3) {
    nodes.splice(nodes.findIndex((n) => n.id === '1.3'), 1);
  }
  return makeDoc(nodes, { stateRevision: 10 + index, planVersion: `v${10 + index}` });
}

describe('frame diff', () => {
  it('reports the initial frame as all added', () => {
    const diff = computeFrameDiff(null, frameDoc(0));
    expect([...diff.added].sort()).toEqual(['1', '1.1', 'change']);
    expect(diff.ops[0]?.kind).toBe('add');
  });

  it('detects added nodes and dependency edges', () => {
    const diff = computeFrameDiff(frameDoc(0), frameDoc(1));
    expect([...diff.added]).toEqual(['1.2']);
    expect(diff.addedEdges.has('dep:1.2->1.1')).toBe(true);
    expect(diff.removed.size).toBe(0);
    expect(diff.ops.some((op) => op.kind === 'edge' && op.message.includes('新增依赖'))).toBe(true);
  });

  it('detects changed and moved nodes', () => {
    const diff = computeFrameDiff(frameDoc(1), frameDoc(2));
    expect(diff.changed.has('1.1')).toBe(true);
    expect(diff.moved.has('1.3')).toBe(false);
    expect(diff.ops.some((op) => op.kind === 'change' && op.message.includes('任务状态 TODO → DONE'))).toBe(true);
    const movedDoc = frameDoc(2);
    const moved = movedDoc.nodes.find((n) => n.id === '1.2');
    if (moved) moved.position = '4.2';
    const movedDiff = computeFrameDiff(frameDoc(2), movedDoc);
    expect(movedDiff.moved.has('1.2')).toBe(true);
    expect(movedDiff.ops.some((op) => op.kind === 'move')).toBe(true);
  });

  it('detects removed nodes and removed edges', () => {
    const diff = computeFrameDiff(frameDoc(2), frameDoc(3));
    expect([...diff.removed]).toEqual(['1.3']);
    expect(diff.removedEdges.has('dep:1.3->1.2')).toBe(true);
    expect(diff.ops.some((op) => op.kind === 'remove' && op.message.includes('移除'))).toBe(true);
  });

  it('prefers server supplied ops when present', () => {
    const frame: ReplayFrame = {
      id: 'f',
      label: 'label',
      version: 'v1',
      time: 't',
      stateRevision: 1,
      note: '',
      snapshot: frameDoc(0),
      ops: [{ kind: 'change', message: 'server ops' }],
    };
    expect(frameOps(frame, null)).toEqual([{ kind: 'change', message: 'server ops' }]);
    delete frame.ops;
    expect(frameOps(frame, null)[0]?.kind).toBe('add');
  });
});

describe('replay playback state', () => {
  const frames = [0, 1, 2, 3].map((index) => ({ id: String(index) }) as ReplayFrame);

  it('starts paused at the first frame with autofit enabled only for multi-frame replays', () => {
    const state = createReplayState(frames);
    expect(state).toMatchObject({ index: 0, playing: false, speedMs: 2600, autoFit: true });
    expect(createReplayState(frames, false).autoFit).toBe(false);
    expect(createReplayState([frames[0] as ReplayFrame]).autoFit).toBe(false);
  });

  it('advances, stops automatically at the last frame and clamps indexes', () => {
    let state = createReplayState(frames);
    state = { ...state, playing: true };
    const first = advanceReplay(state, frames.length);
    expect(first.changed).toBe(true);
    expect(first.atEnd).toBe(false);
    state = { ...first.state, index: 3, playing: true };
    const end = advanceReplay(state, frames.length);
    expect(end.atEnd).toBe(true);
    expect(end.changed).toBe(false);
    expect(end.state.playing).toBe(false);
    expect(end.state.index).toBe(3);
    expect(setReplayIndex(state, 99, frames.length).index).toBe(3);
    expect(setReplayIndex(state, -5, frames.length).index).toBe(0);
  });

  it('cycles playback speeds through 1.4s, 2.6s and 4.2s', () => {
    let state = createReplayState(frames);
    expect(state.speedMs).toBe(2600);
    state = cycleReplaySpeed(state);
    expect(state.speedMs).toBe(4200);
    state = cycleReplaySpeed(state);
    expect(state.speedMs).toBe(1400);
    expect(REPLAY_SPEEDS).toEqual([1400, 2600, 4200]);
  });
});

import { parseTspecBundle } from '@live-task-graph/adapter-tspec';
import { mapTorchoSnapshot } from '@live-task-graph/adapter-torcho';
import type { TorchoGraphSnapshot } from '@live-task-graph/adapter-torcho';
import type { GraphDelta, GraphDocument } from '@live-task-graph/core';
import { readTspecArtifacts, readTspecTaskGraph, resolvePlanningDir, toChangeBundle, toTaskDocument } from './tspec.js';
import { joinTorchoFacts, pollTorcho } from './torcho.js';
import type { BridgeStoreOptions } from './types.js';

export const SNAPSHOT_KIND = 'torcho.graph.snapshot';

export type ChangeState = {
  snapshot: TorchoGraphSnapshot;
  document: GraphDocument;
  deltas: GraphDelta[];
  torchoError: string | null;
};

export function etagOf(snapshot: TorchoGraphSnapshot): string {
  return `"${snapshot.change.planSha ?? ''}:${snapshot.stateRevision}"`;
}

export async function readBaseSnapshot(options: BridgeStoreOptions): Promise<TorchoGraphSnapshot> {
  const planningDir = resolvePlanningDir(options);
  const [taskGraph, artifacts] = await Promise.all([
    readTspecTaskGraph(options),
    readTspecArtifacts(options.repoRoot, options.changeId, planningDir),
  ]);
  const document = parseTspecBundle(toChangeBundle(toTaskDocument(taskGraph, planningDir), artifacts), {
    generatedAt: new Date().toISOString(),
  });
  const sourceSha = taskGraph.graph?.sourceSha256;
  return {
    formatVersion: 1,
    kind: SNAPSHOT_KIND,
    generatedAt: document.generatedAt,
    planVersion: document.planVersion,
    stateRevision: 0,
    change: {
      id: document.id,
      title: document.title,
      repo: options.repoRoot,
      taskModel: document.source.taskModel,
      validator: document.source.validator,
      planVersion: document.planVersion,
      planSha: document.planSha,
      sourceSha: sourceSha,
    },
    ...(document.cache ? { cache: document.cache } : {}),
    ...(document.specGraph ? { specGraph: document.specGraph } : {}),
    ...(document.stateMachineGraph ? { stateMachineGraph: document.stateMachineGraph } : {}),
    ...(document.stateMachineGraphs ? { stateMachineGraphs: document.stateMachineGraphs } : {}),
    ...(document.artifacts ? { artifacts: document.artifacts } : {}),
    nodes: document.nodes.map((node) => ({
      id: node.id,
      kind: node.kind,
      parentId: node.parentId,
      title: node.title,
      state: node.taskState,
      roleHint: node.roleHint,
      goal: node.goal,
      action: node.action,
      files: node.files,
      resources: node.resources,
      dependsOn: node.dependsOn,
      acceptance: node.acceptance.map((item) => ({ id: item.id, text: item.text, command: item.command })),
      evidence: node.evidence,
      artifacts: node.artifacts,
    })),
    conflicts: [],
  };
}

function hashText(text: string): string {
  let hash = 0x811c9dc5;
  for (let index = 0; index < text.length; index += 1) {
    hash ^= text.charCodeAt(index);
    hash = Math.imul(hash, 0x01000193) >>> 0;
  }
  return hash.toString(16).padStart(8, '0');
}

function factsHash(snapshot: TorchoGraphSnapshot, facts: Awaited<ReturnType<typeof pollTorcho>>): string {
  const joined = joinTorchoFacts(snapshot, facts);
  return hashText(
    JSON.stringify([
      joined.nodes.map((node) => [node.coreNode, node.admission]),
      joined.events.map((event) => [event.kind, event.at, event.actor]),
      joined.conflicts,
      facts.reportError,
    ]),
  );
}

export class BridgeStore {
  readonly options: BridgeStoreOptions;
  #state: ChangeState;
  #subscribers = new Set<(delta: GraphDelta) => void>();
  #pollTimer: NodeJS.Timeout | null = null;
  #polling = false;
  #lastFactsHash = '';

  private constructor(options: BridgeStoreOptions, state: ChangeState) {
    this.options = options;
    this.#state = state;
  }

  static async open(options: BridgeStoreOptions): Promise<BridgeStore> {
    const snapshot = await readBaseSnapshot(options);
    return new BridgeStore(options, {
      snapshot,
      document: mapTorchoSnapshot(snapshot),
      deltas: [],
      torchoError: null,
    });
  }

  get state(): ChangeState {
    return this.#state;
  }

  subscribe(listener: (delta: GraphDelta) => void): () => void {
    this.#subscribers.add(listener);
    return () => {
      this.#subscribers.delete(listener);
    };
  }

  deltasSince(since: number): GraphDelta[] {
    return this.#state.deltas.filter((delta) => delta.seq > since);
  }

  startPolling(pollMs = this.options.pollMs ?? 2_000): void {
    if (this.#pollTimer) return;
    this.#pollTimer = setInterval(() => void this.#poll(), pollMs);
    this.#pollTimer.unref?.();
    void this.#poll();
  }

  stopPolling(): void {
    if (this.#pollTimer) clearInterval(this.#pollTimer);
    this.#pollTimer = null;
  }

  async refresh(): Promise<ChangeState> {
    const [snapshot, facts] = await Promise.all([readBaseSnapshot(this.options), pollTorcho(this.options)]);
    this.#lastFactsHash = '';
    this.#apply(snapshot, facts);
    return this.#state;
  }

  async #poll(): Promise<void> {
    if (this.#polling) return;
    this.#polling = true;
    try {
      this.#apply(this.#state.snapshot, await pollTorcho(this.options));
    } catch (error) {
      this.#state = { ...this.#state, torchoError: error instanceof Error ? error.message : String(error) };
    } finally {
      this.#polling = false;
    }
  }

  #apply(snapshot: TorchoGraphSnapshot, facts: Awaited<ReturnType<typeof pollTorcho>>): void {
    const hash = factsHash(snapshot, facts);
    if (hash === this.#lastFactsHash) return;
    this.#lastFactsHash = hash;
    const seq = this.#state.snapshot.stateRevision + 1;
    const producedAt = new Date().toISOString();
    const joined = joinTorchoFacts(snapshot, facts);
    const next: TorchoGraphSnapshot = {
      ...snapshot,
      generatedAt: producedAt,
      stateRevision: seq,
      nodes: joined.nodes,
      conflicts: joined.conflicts,
      events: joined.events,
    };
    const delta: GraphDelta = {
      seq,
      stateRevision: seq,
      producedAt,
      type: 'graph.revision',
      change: snapshot.change.id,
      payload: { reason: facts.reportError ? 'torcho_unavailable' : 'poll', torchoError: facts.reportError },
    };
    this.#state = {
      snapshot: next,
      document: mapTorchoSnapshot(next),
      deltas: [...this.#state.deltas, delta],
      torchoError: facts.reportError,
    };
    for (const listener of this.#subscribers) listener(delta);
  }
}

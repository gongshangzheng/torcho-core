import type { ConnectionState, GraphAdapter, GraphDelta, GraphDocument } from '@live-task-graph/core';
import { mapTorchoSnapshot } from './map.js';
import { parseGraphDelta } from './sse.js';
import type { TorchoTransport } from './transport.js';
import { createHttpTransport } from './transport.js';

export const BACKOFF_BASE_MS = 500;
export const BACKOFF_MAX_MS = 30000;

export function backoffDelay(attempt: number, random: () => number = Math.random): number {
  const base = Math.min(BACKOFF_MAX_MS, BACKOFF_BASE_MS * 2 ** Math.max(0, attempt));
  const jittered = base * (0.8 + random() * 0.4);
  return Math.round(Math.min(BACKOFF_MAX_MS, jittered));
}

export type TorchoAdapterOptions = {
  baseUrl?: string;
  transport?: TorchoTransport;
  fetchImpl?: typeof fetch;
  random?: () => number;
  setTimer?: (fn: () => void, ms: number) => unknown;
  clearTimer?: (handle: unknown) => void;
};

export type TorchoGraphAdapter = GraphAdapter & {
  fetchSnapshotWithMeta(changeId: string, ifNoneMatch?: string): Promise<{
    changed: boolean;
    etag?: string;
    snapshot?: GraphDocument;
  }>;
  transport: TorchoTransport;
};

export function createTorchoAdapter(options: TorchoAdapterOptions = {}): TorchoGraphAdapter {
  const transport =
    options.transport ??
    /**
     * Connects to the standalone local read-only bridge service that joins
     * headless OpenSpec JSON with the `torcho core_store` event stream.
     * `herdr-core` does not embed HTTP/HTML endpoints.
     */
    createHttpTransport({ baseUrl: options.baseUrl ?? 'http://127.0.0.1:7575', fetchImpl: options.fetchImpl });
  const random = options.random ?? Math.random;
  const setTimer = options.setTimer ?? ((fn: () => void, ms: number) => setTimeout(fn, ms));
  const clearTimer = options.clearTimer ?? ((handle: unknown) => clearTimeout(handle as ReturnType<typeof setTimeout>));

  const adapter: TorchoGraphAdapter = {
    id: 'torcho',
    transport,
    async fetchSnapshot(changeId) {
      const result = await transport.fetchSnapshot(changeId);
      if (!result.snapshot) throw new Error(`Torcho snapshot unavailable for ${changeId}`);
      return mapTorchoSnapshot(result.snapshot);
    },
    async fetchSnapshotWithMeta(changeId, ifNoneMatch) {
      const result = await transport.fetchSnapshot(changeId, ifNoneMatch ? { ifNoneMatch } : undefined);
      if (result.status === 304) return { changed: false, etag: result.etag };
      if (!result.snapshot) return { changed: false, etag: result.etag };
      return { changed: true, etag: result.etag, snapshot: mapTorchoSnapshot(result.snapshot) };
    },
    subscribeEvents(changeId, sinceRevision, handlers) {
      let disposed = false;
      let stream: { close(): void } | null = null;
      let timer: unknown = null;
      let attempt = 0;
      let lastSeq = sinceRevision;

      const reportConnection = (state: ConnectionState) => handlers.onConnection(state);

      const cleanup = () => {
        if (stream) {
          stream.close();
          stream = null;
        }
        if (timer !== null) {
          clearTimer(timer);
          timer = null;
        }
      };

      const scheduleReconnect = () => {
        if (disposed) return;
        reportConnection('reconnecting');
        const delay = backoffDelay(attempt, random);
        attempt += 1;
        timer = setTimer(() => {
          timer = null;
          connect();
        }, delay);
      };

      const connect = () => {
        if (disposed) return;
        stream = transport.subscribe(changeId, lastSeq, {
          onOpen() {
            if (disposed) return;
            attempt = 0;
            reportConnection('live');
          },
          onDelta(raw) {
            if (disposed) return;
            let delta: GraphDelta;
            try {
              delta = parseGraphDelta(raw);
            } catch (error) {
              cleanup();
              handlers.onResyncRequired(error instanceof Error ? error.message : 'invalid_delta');
              return;
            }
            if (delta.type === 'snapshot.required') {
              const reason = typeof delta.payload.reason === 'string' ? delta.payload.reason : 'snapshot_required';
              cleanup();
              handlers.onResyncRequired(reason);
              scheduleReconnect();
              return;
            }
            if (delta.seq > lastSeq) lastSeq = delta.seq;
            if (attempt !== 0) attempt = 0;
            handlers.onDelta(delta);
          },
          onResync(reason) {
            if (disposed) return;
            cleanup();
            handlers.onResyncRequired(reason);
            scheduleReconnect();
          },
          onClosed() {
            if (disposed) return;
            stream = null;
            scheduleReconnect();
          },
        });
      };

      connect();
      return () => {
        disposed = true;
        cleanup();
        reportConnection('offline');
      };
    },
  };
  return adapter;
}

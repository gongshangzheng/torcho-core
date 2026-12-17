import type { GraphDelta } from '@live-task-graph/core';
import { TorchoContractError, SseParser, parseSseMessage } from './sse.js';
import type { TorchoGraphErrorEnvelope, TorchoGraphSnapshot } from './types.js';

export type SnapshotFetchResult = {
  status: number;
  etag?: string;
  snapshot?: TorchoGraphSnapshot;
};

export type StreamHandlers = {
  onDelta(delta: GraphDelta): void;
  onResync(reason: string): void;
  onOpen?(): void;
  onClosed?(reason?: string): void;
};

export type TorchoTransport = {
  fetchSnapshot(changeId: string, options?: { ifNoneMatch?: string }): Promise<SnapshotFetchResult>;
  subscribe(changeId: string, sinceRevision: number, handlers: StreamHandlers): { close(): void };
};

export class TorchoRequestError extends Error {
  readonly status: number;
  readonly envelope?: TorchoGraphErrorEnvelope;

  constructor(status: number, message: string, envelope?: TorchoGraphErrorEnvelope) {
    super(message);
    this.name = 'TorchoRequestError';
    this.status = status;
    this.envelope = envelope;
  }
}

export type HttpTransportOptions = {
  baseUrl: string;
  fetchImpl?: typeof fetch;
};

export function createHttpTransport(options: HttpTransportOptions): TorchoTransport {
  const baseUrl = options.baseUrl.replace(/\/$/, '');
  const fetchImpl = options.fetchImpl ?? fetch;

  const fail = async (response: Response): Promise<never> => {
    let envelope: TorchoGraphErrorEnvelope | undefined;
    try {
      const body = (await response.json()) as TorchoGraphErrorEnvelope;
      if (body?.error?.message) envelope = body;
    } catch {
      envelope = undefined;
    }
    throw new TorchoRequestError(
      response.status,
      envelope?.error.message ?? `Torcho graph request failed: ${response.status}`,
      envelope,
    );
  };

  return {
    async fetchSnapshot(changeId, requestOptions) {
      const headers: Record<string, string> = { Accept: 'application/json' };
      if (requestOptions?.ifNoneMatch) headers['If-None-Match'] = requestOptions.ifNoneMatch;
      const response = await fetchImpl(
        `${baseUrl}/api/graph/v1/changes/${encodeURIComponent(changeId)}/snapshot`,
        { headers },
      );
      if (response.status === 304) return { status: 304, etag: response.headers.get('ETag') ?? undefined };
      if (!response.ok) await fail(response);
      const snapshot = (await response.json()) as TorchoGraphSnapshot;
      return { status: response.status, etag: response.headers.get('ETag') ?? undefined, snapshot };
    },
    subscribe(changeId, sinceRevision, handlers) {
      const controller = new AbortController();
      let closed = false;
      let opened = false;
      const closeStream = () => {
        if (closed) return;
        closed = true;
        controller.abort();
      };
      void (async () => {
        try {
          const headers: Record<string, string> = {
            Accept: 'text/event-stream',
            'Cache-Control': 'no-cache',
          };
          if (sinceRevision > 0) headers['Last-Event-ID'] = String(sinceRevision);
          const response = await fetchImpl(
            `${baseUrl}/api/graph/v1/changes/${encodeURIComponent(changeId)}/events?since=${sinceRevision}`,
            { headers, signal: controller.signal },
          );
          if (!response.ok) await fail(response);
          if (!response.body) throw new TorchoContractError('SSE response has no body');
          const reader = response.body.getReader();
          const decoder = new TextDecoder();
          const parser = new SseParser();
          while (true) {
            const { value, done } = await reader.read();
            if (done) break;
            const chunk = decoder.decode(value, { stream: true });
            for (const message of parser.push(chunk)) {
              const delta = parseSseMessage(message);
              if (delta.type === 'snapshot.required') {
                const reason = typeof delta.payload.reason === 'string' ? delta.payload.reason : 'snapshot_required';
                handlers.onResync(reason);
                closeStream();
                return;
              }
              if (!opened) {
                opened = true;
                handlers.onOpen?.();
              }
              handlers.onDelta(delta);
            }
          }
          if (!closed) handlers.onClosed?.('stream_end');
        } catch (error) {
          if (closed) return;
          if (controller.signal.aborted) {
            handlers.onClosed?.('aborted');
            return;
          }
          handlers.onClosed?.(error instanceof Error ? error.message : 'stream_error');
        }
      })();
      return { close: closeStream };
    },
  };
}

export type MemoryTransport = TorchoTransport & {
  pushDelta(delta: GraphDelta): void;
  requireResync(reason: string): void;
  closeAll(): void;
  subscriberCount(): number;
};

export function createMemoryTransport(initialSnapshot: TorchoGraphSnapshot): MemoryTransport {
  let snapshot = initialSnapshot;
  const subscribers = new Map<number, { since: number; handlers: StreamHandlers }>();
  let nextId = 1;

  return {
    async fetchSnapshot(_changeId, options) {
      if (options?.ifNoneMatch && options.ifNoneMatch === `"${snapshot.change.planSha ?? ''}:${snapshot.stateRevision}"`) {
        return { status: 304 };
      }
      return {
        status: 200,
        etag: `"${snapshot.change.planSha ?? ''}:${snapshot.stateRevision}"`,
        snapshot: JSON.parse(JSON.stringify(snapshot)) as TorchoGraphSnapshot,
      };
    },
    subscribe(_changeId, sinceRevision, handlers) {
      const id = nextId++;
      subscribers.set(id, { since: sinceRevision, handlers });
      queueMicrotask(() => {
        if (subscribers.has(id)) handlers.onOpen?.();
      });
      return {
        close: () => {
          subscribers.delete(id);
        },
      };
    },
    pushDelta(delta) {
      snapshot = { ...snapshot, stateRevision: Math.max(snapshot.stateRevision, delta.stateRevision) };
      for (const entry of subscribers.values()) {
        if (delta.seq > entry.since) {
          entry.since = delta.seq;
          entry.handlers.onDelta(delta);
        }
      }
    },
    requireResync(reason) {
      for (const entry of subscribers.values()) entry.handlers.onResync(reason);
    },
    closeAll() {
      for (const entry of subscribers.values()) entry.handlers.onClosed?.('closed');
      subscribers.clear();
    },
    subscriberCount: () => subscribers.size,
  };
}

import { useCallback, useEffect, useRef, useState } from 'react';
import { GraphStore } from '@live-task-graph/core';
import type { ConnectionState, GraphAdapter, GraphDelta, GraphDocument } from '@live-task-graph/core';

export type LiveGraphState = {
  document: GraphDocument;
  connection: ConnectionState;
  newEvents: number;
  lastChangedNodeId: string | null;
  resyncNotice: string | null;
  resyncError: string | null;
  reconnectNow: () => void;
  clearNewEvents: () => void;
  setFollowPaused: (paused: boolean) => void;
};

export function useLiveGraph(
  graph: GraphDocument,
  events: GraphAdapter | undefined,
  follow: boolean,
): LiveGraphState {
  const storeRef = useRef<GraphStore | null>(null);
  if (!storeRef.current) storeRef.current = new GraphStore(graph);
  const store = storeRef.current;
  const [document, setDocument] = useState<GraphDocument>(graph);
  const [connection, setConnection] = useState<ConnectionState>(events ? 'live' : 'readonly');
  const [newEvents, setNewEvents] = useState(0);
  const [lastChangedNodeId, setLastChangedNodeId] = useState<string | null>(null);
  const [resyncNotice, setResyncNotice] = useState<string | null>(null);
  const [resyncError, setResyncError] = useState<string | null>(null);
  const followRef = useRef(follow);
  followRef.current = follow;
  const resyncRef = useRef<() => void>(() => {});

  useEffect(() => {
    const unsubscribe = store.subscribe(setDocument);
    return unsubscribe;
  }, [store]);

  useEffect(() => {
    store.applySnapshot(graph);
    setDocument(graph);
  }, [graph, store]);

  useEffect(() => {
    if (!events) {
      setConnection('readonly');
      return;
    }
    let active = true;
    let detach: (() => void) | null = null;
    let since = store.getGraph().stateRevision;

    const connect = () => {
      detach = events.subscribeEvents(graph.id, since, {
        onDelta(delta: GraphDelta) {
          if (!active) return;
          const result = store.applyEvent(delta);
          if (result.status === 'resync_required') {
            void resync(result.reason ?? 'resync');
            return;
          }
          if (result.status === 'applied') {
            since = Math.max(since, delta.seq);
            const changed = delta.nodeIds?.[0] ?? null;
            if (changed) setLastChangedNodeId(changed);
            if (!followRef.current) setNewEvents((count) => count + 1);
          }
        },
        onResyncRequired(reason: string) {
          if (!active) return;
          void resync(reason);
        },
        onConnection(state) {
          if (active) setConnection(state);
        },
      });
    };

    const resync = async (reason?: string) => {
      if (!active) return;
      detach?.();
      detach = null;
      setResyncNotice(reason ?? 'resync');
      try {
        const snapshot = await events.fetchSnapshot(graph.id);
        if (!active) return;
        store.applySnapshot(snapshot);
        since = snapshot.stateRevision;
        setResyncError(null);
        setResyncNotice(null);
        connect();
      } catch (error) {
        if (!active) return;
        setResyncError(error instanceof Error ? error.message : 'resync failed');
      }
    };

    resyncRef.current = () => {
      void resync('manual_reconnect');
    };
    setConnection('live');
    connect();
    return () => {
      active = false;
      detach?.();
      resyncRef.current = () => {};
    };
  }, [events, graph.id, store]);

  const reconnectNow = useCallback(() => {
    resyncRef.current();
  }, []);
  const clearNewEvents = useCallback(() => setNewEvents(0), []);
  const setFollowPaused = useCallback((paused: boolean) => {
    if (!paused) setNewEvents(0);
  }, []);

  return {
    document,
    connection,
    newEvents,
    lastChangedNodeId,
    resyncNotice,
    resyncError,
    reconnectNow,
    clearNewEvents,
    setFollowPaused,
  };
}

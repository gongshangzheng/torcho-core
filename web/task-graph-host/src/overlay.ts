import { SNAPSHOT_SCHEMA_VERSION, SnapshotReadError, type Snapshot } from './snapshotSource.ts';

export const OVERLAY_SCHEMA_VERSION = 1 as const;

export type NodeRuntimeFacts = {
  state?: string;
  waitReason?: string;
  admissionBlock?: string;
  assignment?: string;
  evidence?: string[];
  timeline?: Array<{ at: string; kind: string; message?: string }>;
  conflicts?: string[];
};

/** A separate document keyed by node id. It never rewrites the base snapshot. */
export type Overlay = {
  schemaVersion: typeof OVERLAY_SCHEMA_VERSION;
  change: Snapshot['change'];
  baseRevision: string;
  producedAt: string;
  nodes: Record<string, NodeRuntimeFacts>;
};

/**
 * Validates an overlay against the base snapshot and returns it unchanged. A foreign change or a
 * base revision other than the snapshot's revision is an explicit error; nothing is merged or defaulted.
 */
export function checkOverlay(input: unknown, snapshot: Snapshot): Overlay {
  const overlay = input as Partial<Overlay> | null;
  if (typeof overlay?.schemaVersion !== 'number' || overlay.schemaVersion !== OVERLAY_SCHEMA_VERSION) {
    throw new SnapshotReadError(422, `unsupported overlay schemaVersion: ${String(overlay?.schemaVersion)}`);
  }
  if (typeof overlay.change?.id !== 'string' || typeof overlay.baseRevision !== 'string' || typeof overlay.producedAt !== 'string' || typeof overlay.nodes !== 'object' || overlay.nodes === null) {
    throw new SnapshotReadError(422, 'overlay is missing change, baseRevision, producedAt, or nodes');
  }
  if (overlay.change.id !== snapshot.change.id || overlay.baseRevision !== snapshot.revision) {
    throw new SnapshotReadError(409, `overlay ${overlay.change.id}@${overlay.baseRevision} does not match snapshot ${snapshot.change.id}@${snapshot.revision}`);
  }
  return overlay as Overlay;
}

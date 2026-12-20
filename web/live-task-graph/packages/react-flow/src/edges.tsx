import { BaseEdge, EdgeLabelRenderer, getBezierPath } from '@xyflow/react';
import type { EdgeProps } from '@xyflow/react';
import type { TaskEdgeData } from './types.js';

export function TaskEdgeView({
  id,
  sourceX,
  sourceY,
  targetX,
  targetY,
  sourcePosition,
  targetPosition,
  data,
  markerEnd,
}: EdgeProps) {
  const info = data as TaskEdgeData | undefined;
  const edge = info?.edge;
  const kind = edge?.kind ?? 'tree';
  const [path, labelX, labelY] = getBezierPath({
    sourceX,
    sourceY,
    sourcePosition,
    targetX,
    targetY,
    targetPosition,
    curvature: kind === 'tree' ? 0.35 : 0.5,
  });
  const status = edge?.status ?? (kind === 'dependency' ? 'pending' : undefined);
  const classes = [
    'ltg-edge',
    `ltg-edge--${kind}`,
    status ? `ltg-edge--${status}` : '',
    info?.highlighted ? 'is-highlighted' : '',
    info?.selected ? 'is-selected' : '',
  ]
    .filter(Boolean)
    .join(' ');
  const label = info?.label ?? (info?.highlighted ? edge?.label : undefined);
  return (
    <>
      <BaseEdge id={id} path={path} className={classes} markerEnd={markerEnd} />
      {label && (
        <EdgeLabelRenderer>
          <div
            className={`ltg-edge-label ltg-edge-label--${kind}`}
            style={{ transform: `translate(-50%, -50%) translate(${labelX}px, ${labelY}px)` }}
          >
            {kind === 'conflict' ? `! ${label}` : label}
          </div>
        </EdgeLabelRenderer>
      )}
    </>
  );
}

export { TaskEdgeView as TaskEdge };

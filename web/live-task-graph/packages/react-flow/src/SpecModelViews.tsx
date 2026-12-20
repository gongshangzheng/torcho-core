import { useMemo } from 'react';
import {
  Background,
  Handle,
  MarkerType,
  MiniMap,
  Position,
  ReactFlow,
} from '@xyflow/react';
import type { Edge, Node, NodeProps } from '@xyflow/react';
import { layoutDirectedGraph } from '@live-task-graph/core';
import type {
  SpecGraph,
  SpecGraphNode,
  StateMachineGraph,
  StateMachineGraphNode,
} from '@live-task-graph/core';

function SpecNodeCard({ data }: NodeProps) {
  const node = data.specNode as SpecGraphNode;
  return (
    <div
      className={`ltg-spec-node ltg-spec-node--${node.kind}`}
      data-testid={`spec-node-${node.id}`}
    >
      <Handle type="target" position={Position.Left} className="ltg-handle" isConnectable={false} />
      <div className="ltg-spec-node-head">
        <span className="ltg-badge ltg-badge--spec">{node.kind}</span>
        {node.delta && node.delta !== 'MAIN' && (
          <span className={`ltg-badge ltg-badge--delta ltg-delta-${node.delta.toLowerCase()}`}>
            {node.delta}
          </span>
        )}
      </div>
      <div className="ltg-spec-node-title">{node.label}</div>
      {node.summary && <div className="ltg-spec-node-summary">{node.summary.slice(0, 120)}</div>}
      {node.normativeKeywords?.length ? (
        <div className="ltg-spec-node-keywords">
          {node.normativeKeywords.map((kw) => (
            <span key={kw} className="ltg-badge ltg-badge--keyword">
              {kw}
            </span>
          ))}
        </div>
      ) : null}
      <Handle type="source" position={Position.Right} className="ltg-handle" isConnectable={false} />
    </div>
  );
}

function StateMachineNodeCard({ data }: NodeProps) {
  const node = data.smNode as StateMachineGraphNode;
  return (
    <div
      className={`ltg-sm-node ${node.isPseudo ? 'is-pseudo' : ''} ${node.isComposite ? 'is-composite' : ''}`}
      data-testid={`sm-node-${node.id}`}
    >
      <Handle type="target" position={Position.Left} className="ltg-handle" isConnectable={false} />
      <div className="ltg-sm-node-label">{node.label}</div>
      {node.description && <div className="ltg-sm-node-desc">{node.description}</div>}
      <Handle type="source" position={Position.Right} className="ltg-handle" isConnectable={false} />
    </div>
  );
}

const SPEC_NODE_TYPES = { spec: SpecNodeCard };
const SM_NODE_TYPES = { sm: StateMachineNodeCard };

export function SpecGraphView({ graph }: { graph?: SpecGraph }) {
  const { nodes, edges } = useMemo(() => {
    if (!graph || !graph.nodes.length) return { nodes: [] as Node[], edges: [] as Edge[] };
    const sized = graph.nodes.map((node) => ({
      id: node.id,
      width: node.kind === 'capability' ? 210 : node.kind === 'requirement' ? 270 : 230,
      height: node.kind === 'capability' ? 68 : node.kind === 'requirement' ? 108 : 82,
    }));
    const positions = layoutDirectedGraph(
      sized,
      graph.edges.map((edge) => ({ from: edge.from, to: edge.to })),
      { rankdir: 'LR', nodesep: 28, ranksep: 72 },
    );
    const rfNodes: Node[] = graph.nodes.map((node) => ({
      id: node.id,
      type: 'spec',
      position: positions[node.id] ?? { x: 0, y: 0 },
      data: { specNode: node },
      draggable: true,
      selectable: false,
    }));
    const rfEdges: Edge[] = graph.edges.map((edge) => ({
      id: edge.id,
      source: edge.from,
      target: edge.to,
      label: edge.kind === 'references' ? edge.label ?? 'ref' : undefined,
      animated: edge.kind === 'references',
      markerEnd: { type: MarkerType.ArrowClosed },
      className: `ltg-spec-edge ltg-spec-edge--${edge.kind}`,
    }));
    return { nodes: rfNodes, edges: rfEdges };
  }, [graph]);

  if (!graph || !graph.nodes.length) {
    return (
      <div className="ltg-empty-panel" data-testid="spec-empty-state">
        <h3>暂无 Spec 需求图</h3>
        <p>在快照中提供 specs/&lt;cap&gt;/spec.org 内容后可渲染需求与场景关系。</p>
      </div>
    );
  }

  return (
    <div className="ltg-alt-canvas" data-testid="spec-graph-view">
      <ReactFlow
        nodes={nodes}
        edges={edges}
        nodeTypes={SPEC_NODE_TYPES}
        fitView
        fitViewOptions={{ padding: 0.16, maxZoom: 1 }}
        nodesConnectable={false}
        proOptions={{ hideAttribution: true }}
      >
        <Background gap={22} size={1} />
        <MiniMap pannable zoomable nodeColor={() => 'var(--ltg-panel-3)'} maskColor="transparent" />
      </ReactFlow>
    </div>
  );
}

export function StateMachineGraphView({ graph }: { graph?: StateMachineGraph }) {
  const { nodes, edges } = useMemo(() => {
    if (!graph || !graph.nodes.length) return { nodes: [] as Node[], edges: [] as Edge[] };
    const sized = graph.nodes.map((node) => ({
      id: node.id,
      width: node.isPseudo ? 56 : 168,
      height: node.isPseudo ? 56 : 64,
    }));
    const rankdir = graph.direction === 'TD' ? 'TB' : graph.direction ?? 'LR';
    const positions = layoutDirectedGraph(
      sized,
      graph.edges.map((edge) => ({ from: edge.from, to: edge.to })),
      { rankdir, nodesep: 38, ranksep: 96 },
    );
    const rfNodes: Node[] = graph.nodes.map((node) => ({
      id: node.id,
      type: 'sm',
      position: positions[node.id] ?? { x: 0, y: 0 },
      data: { smNode: node },
      draggable: true,
      selectable: false,
    }));
    const rfEdges: Edge[] = graph.edges.map((edge) => ({
      id: edge.id,
      source: edge.from,
      target: edge.to,
      label: edge.event
        ? `${edge.event}${edge.guard ? ` [${edge.guard}]` : ''}${edge.effect ? ` / ${edge.effect}` : ''}`
        : edge.rawLabel,
      markerEnd: { type: MarkerType.ArrowClosed },
      className: 'ltg-sm-edge',
    }));
    return { nodes: rfNodes, edges: rfEdges };
  }, [graph]);

  if (!graph || !graph.nodes.length) {
    return (
      <div className="ltg-empty-panel" data-testid="model-empty-state">
        <h3>暂无行为模型图</h3>
        <p>在快照中提供 model.mmd（stateDiagram-v2）后可渲染状态机转移图。</p>
      </div>
    );
  }

  return (
    <div className="ltg-alt-canvas" data-testid="model-graph-view">
      <ReactFlow
        nodes={nodes}
        edges={edges}
        nodeTypes={SM_NODE_TYPES}
        fitView
        fitViewOptions={{ padding: 0.16, maxZoom: 1 }}
        nodesConnectable={false}
        proOptions={{ hideAttribution: true }}
      >
        <Background gap={22} size={1} />
        <MiniMap pannable zoomable nodeColor={() => 'var(--ltg-panel-3)'} maskColor="transparent" />
      </ReactFlow>
    </div>
  );
}

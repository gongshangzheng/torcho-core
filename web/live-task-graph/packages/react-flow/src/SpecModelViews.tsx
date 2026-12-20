import { useMemo, useState } from 'react';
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
  SpecOrgDocument,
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

export function StateMachineGraphView({ graph: initialGraph, graphs, specs = [] }: {
  graph?: StateMachineGraph;
  graphs?: { name: string; graph: StateMachineGraph; mode?: string }[];
  specs?: SpecOrgDocument[];
}) {
  const [selected, setSelected] = useState('');
  const [hovered, setHovered] = useState<string | null>(null);
  const [clicked, setClicked] = useState<string | null>(null);
  const graph = graphs?.find((item) => item.name === selected)?.graph ?? graphs?.[0]?.graph ?? initialGraph;
  const activeEdge = graph?.edges.find((edge) => edge.id === (hovered ?? clicked));
  const details = useMemo(() => {
    if (!activeEdge) return [];
    const sections = specs.flatMap((spec) => {
      type Section = { path: string; line: number; text: string; level: number; parent?: Section };
      const sections: Section[] = [];
      const stack: number[] = [];
      for (const [index, line] of spec.content.replace(/\r\n?/g, '\n').split('\n').entries()) {
        const heading = line.match(/^(\*+)\s+/);
        if (heading) {
          const level = heading[1]!.length;
          while (stack.length && sections[stack[stack.length - 1]!]!.level >= level) stack.pop();
          sections.push({ path: spec.path ?? spec.capability, line: index + 1, text: line, level, parent: sections[stack[stack.length - 1]!] });
          stack.push(sections.length - 1);
        } else if (stack.length) sections[stack[stack.length - 1]!]!.text += '\n' + line;
        else if (line.trim()) sections.push({ path: spec.path ?? spec.capability, line: index + 1, text: line, level: 0 });
      }
      return sections;
    });
    return [...new Set([activeEdge.from, activeEdge.to, activeEdge.event, activeEdge.guard, activeEdge.effect].filter((symbol): symbol is string => Boolean(symbol) && symbol !== '[*]'))].map((symbol) => {
      const escaped = symbol.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
      const pattern = new RegExp('(^|[^A-Za-z0-9_-])' + escaped + '(?=$|[^A-Za-z0-9_-])');
      const matches = sections.filter((section) => {
        if (pattern.test(section.text)) return true;
        if (!/^\*+\s+Scenario:/i.test(section.text)) return false;
        let parent = section.parent;
        while (parent !== undefined) {
          const ancestor = parent;
          if (/^\*+\s+Requirement:/i.test(ancestor.text)) return pattern.test(ancestor.text);
          parent = ancestor.parent;
        }
        return false;
      });
      const changeMatches = matches.filter((section) => /(?:^|\/)changes\//.test(section.path));
      return { symbol, matches: changeMatches.length ? changeMatches : matches };
    });
  }, [activeEdge, specs]);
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
      ariaLabel: edge.rawLabel ?? [edge.event, edge.guard, edge.effect].filter(Boolean).join(' '),
    }));
    return { nodes: rfNodes, edges: rfEdges };
  }, [graph]);

  if (!graph || !graph.nodes.length) {
    return (
      <div className="ltg-empty-panel" data-testid="model-empty-state">
        <h3>暂无行为模型图</h3>
        <p>在规划目录或变更目录中提供 fsms/&lt;name&gt;.mmd 后可渲染状态机转移图。</p>
      </div>
    );
  }

  return (
    <div className="ltg-alt-canvas" data-testid="model-graph-view">
      {graphs && graphs.length > 1 && (
        <label className="ltg-fsm-selector">状态机 <select value={graphs.find((item) => item.name === selected)?.name ?? graphs[0]!.name} onChange={(event) => { setSelected(event.target.value); setHovered(null); setClicked(null); }}>
          {graphs.map((item) => <option key={item.name} value={item.name}>{item.name}{item.mode === 'delta' ? ' (delta)' : ''}</option>)}
        </select></label>
      )}
      {activeEdge && <div className="ltg-fsm-popover" role="status" data-testid="fsm-symbol-details">
        {details.map(({ symbol, matches }) => <div key={symbol}>
          <strong>{symbol}</strong>
          {matches.length ? matches.map((match) => <div key={`${match.path}:${match.line}`}><small>{match.path}:{match.line}</small><pre>{match.text}</pre></div>) : <p>未在 spec.org 中找到对应条目：{symbol}</p>}
        </div>)}
      </div>}
      <ReactFlow
        nodes={nodes}
        edges={edges}
        nodeTypes={SM_NODE_TYPES}
        onEdgeMouseEnter={(_event, edge) => setHovered(edge.id)}
        onEdgeMouseLeave={() => setHovered(null)}
        onEdgeClick={(_event, edge) => setClicked((current) => current === edge.id ? null : edge.id)}
        onPaneClick={() => setClicked(null)}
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

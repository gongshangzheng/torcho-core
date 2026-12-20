import { parse } from 'orga';
import type {
  SpecDeltaKind,
  SpecGraph,
  SpecGraphEdge,
  SpecGraphNode,
  SpecOrgDocument,
} from '@live-task-graph/core';

type OrgaNode = {
  type?: string;
  level?: number;
  value?: string;
  style?: string;
  children?: OrgaNode[];
  position?: { start?: { line?: number } };
  path?: { protocol?: string; value?: string };
};

const DELTA_NAMES = new Map<string, SpecDeltaKind>([
  ['added requirements', 'ADDED'],
  ['modified requirements', 'MODIFIED'],
  ['removed requirements', 'REMOVED'],
  ['renamed requirements', 'RENAMED'],
  ['requirements', 'MAIN'],
]);

const NORMATIVE_KEYWORDS = ['SHALL', 'MUST', 'SHOULD', 'MAY'] as const;

function collectText(node: OrgaNode | undefined): string {
  if (!node) return '';
  if (typeof node.value === 'string') return node.value;
  if (!Array.isArray(node.children)) return '';
  return node.children.map((child) => collectText(child)).join('');
}

function collectLinkTargets(node: OrgaNode | undefined, out: string[]): void {
  if (!node) return;
  if (node.type === 'link' && node.path?.value) {
    out.push(node.path.value);
  }
  if (Array.isArray(node.children)) {
    for (const child of node.children) collectLinkTargets(child, out);
  }
}

function headlineText(section: OrgaNode): string {
  const headline = section.children?.find((child) => child.type === 'headline');
  if (!headline?.children) return '';
  return headline.children
    .filter((child) => child.type !== 'stars' && child.type !== 'todo')
    .map((child) => collectText(child))
    .join('')
    .trim();
}

function sectionBodyText(section: OrgaNode): string {
  if (!section.children) return '';
  return section.children
    .filter((child) => child.type !== 'headline' && child.type !== 'section')
    .map((child) => collectText(child))
    .join(' ')
    .replace(/\s+/g, ' ')
    .trim();
}

function sectionLinks(section: OrgaNode): string[] {
  const links: string[] = [];
  for (const child of section.children ?? []) {
    if (child.type === 'section') continue;
    collectLinkTargets(child, links);
  }
  return links;
}

function lineOf(section: OrgaNode): number | undefined {
  const headline = section.children?.find((child) => child.type === 'headline');
  return headline?.position?.start?.line ?? section.position?.start?.line;
}

function extractNormativeKeywords(text: string): string[] {
  const tokens = new Set(text.split(/[^A-Z]+/));
  return NORMATIVE_KEYWORDS.filter((keyword) => tokens.has(keyword));
}

function slugify(value: string): string {
  const lower = value
    .toLowerCase()
    .trim()
    .replace(/[^a-z0-9\u4e00-\u9fa5]+/g, '-')
    .replace(/^-+|-+$/g, '');
  return lower || 'item';
}

function parsePrefixedHeading(title: string, prefix: string): string | null {
  if (!title.toLowerCase().startsWith(prefix.toLowerCase())) return null;
  const value = title.slice(prefix.length).trim();
  return value || null;
}

export function parseSpecOrg(doc: SpecOrgDocument): SpecGraph {
  const ast = parse(doc.content) as OrgaNode;
  const nodes: SpecGraphNode[] = [];
  const edges: SpecGraphEdge[] = [];
  const capNodeId = `cap:${doc.capability}`;
  nodes.push({
    id: capNodeId,
    kind: 'capability',
    capability: doc.capability,
    label: doc.capability,
  });

  const pendingLinks: { from: string; target: string }[] = [];
  let reqCounter = 0;

  const visitSection = (section: OrgaNode, delta: SpecDeltaKind, currentReqId?: string) => {
    const title = headlineText(section);
    const normalized = title.toLowerCase();
    const matchedDelta = DELTA_NAMES.get(normalized);
    if (matchedDelta) {
      for (const child of section.children ?? []) {
        if (child.type === 'section') visitSection(child, matchedDelta, undefined);
      }
      return;
    }

    const reqName = parsePrefixedHeading(title, 'Requirement:');
    if (reqName) {
      reqCounter += 1;
      const reqId = `req:${doc.capability}:${slugify(reqName)}-${reqCounter}`;
      const body = sectionBodyText(section);
      nodes.push({
        id: reqId,
        kind: 'requirement',
        capability: doc.capability,
        label: reqName,
        delta,
        summary: body || undefined,
        parentId: capNodeId,
        normativeKeywords: extractNormativeKeywords(body),
        line: lineOf(section),
      });
      edges.push({
        id: `contains:${capNodeId}->${reqId}`,
        kind: 'contains',
        from: capNodeId,
        to: reqId,
      });
      for (const target of sectionLinks(section)) {
        pendingLinks.push({ from: reqId, target });
      }
      for (const child of section.children ?? []) {
        if (child.type === 'section') visitSection(child, delta, reqId);
      }
      return;
    }

    const scenarioName = parsePrefixedHeading(title, 'Scenario:');
    if (scenarioName && currentReqId) {
      const scenarioId = `scn:${currentReqId}:${slugify(scenarioName)}`;
      const body = sectionBodyText(section);
      nodes.push({
        id: scenarioId,
        kind: 'scenario',
        capability: doc.capability,
        label: scenarioName,
        delta,
        summary: body || undefined,
        parentId: currentReqId,
        line: lineOf(section),
      });
      edges.push({
        id: `contains:${currentReqId}->${scenarioId}`,
        kind: 'contains',
        from: currentReqId,
        to: scenarioId,
      });
      for (const target of sectionLinks(section)) {
        pendingLinks.push({ from: scenarioId, target });
      }
      return;
    }

    for (const child of section.children ?? []) {
      if (child.type === 'section') visitSection(child, delta, currentReqId);
    }
  };

  for (const child of ast.children ?? []) {
    if (child.type === 'section') visitSection(child, 'MAIN', undefined);
  }

  for (const link of pendingLinks) {
    const targetNode = nodes.find(
      (node) =>
        node.id === link.target ||
        node.label.toLowerCase() === link.target.toLowerCase() ||
        node.capability === link.target,
    );
    if (!targetNode || targetNode.id === link.from) continue;
    edges.push({
      id: `ref:${link.from}->${targetNode.id}`,
      kind: 'references',
      from: link.from,
      to: targetNode.id,
      label: 'references',
    });
  }

  return {
    nodes,
    edges,
    capabilities: [doc.capability],
  };
}

export function buildSpecGraph(docs: SpecOrgDocument[]): SpecGraph {
  const nodes: SpecGraphNode[] = [];
  const edges: SpecGraphEdge[] = [];
  const capabilities: string[] = [];
  const seenNodes = new Set<string>();
  const seenEdges = new Set<string>();

  for (const doc of docs) {
    const graph = parseSpecOrg(doc);
    if (!capabilities.includes(doc.capability)) capabilities.push(doc.capability);
    for (const node of graph.nodes) {
      if (seenNodes.has(node.id)) continue;
      seenNodes.add(node.id);
      nodes.push(node);
    }
    for (const edge of graph.edges) {
      if (seenEdges.has(edge.id)) continue;
      seenEdges.add(edge.id);
      edges.push(edge);
    }
  }

  const reqByLabel = new Map<string, SpecGraphNode[]>();
  for (const node of nodes) {
    if (node.kind !== 'requirement') continue;
    const key = node.label.toLowerCase();
    const list = reqByLabel.get(key) ?? [];
    list.push(node);
    reqByLabel.set(key, list);
  }

  for (const node of nodes) {
    if (node.kind !== 'requirement' || !node.summary) continue;
    const summaryLower = node.summary.toLowerCase();
    for (const cap of capabilities) {
      if (cap === node.capability) continue;
      if (!summaryLower.includes(cap.toLowerCase())) continue;
      const targetId = `cap:${cap}`;
      const edgeId = `ref:${node.id}->${targetId}`;
      if (seenEdges.has(edgeId)) continue;
      seenEdges.add(edgeId);
      edges.push({
        id: edgeId,
        kind: 'references',
        from: node.id,
        to: targetId,
        label: 'capability',
      });
    }
  }

  return { nodes, edges, capabilities };
}

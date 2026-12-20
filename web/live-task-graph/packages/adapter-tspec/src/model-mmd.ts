import type {
  StateMachineGraph,
  StateMachineGraphEdge,
  StateMachineGraphNode,
} from '@live-task-graph/core';

const DIRECTION_PATTERN = /^direction\s+(LR|RL|TB|TD|BT)$/i;
const NOTE_SINGLE_LINE_PATTERN = /^note\s+(right|left)\s+of\s+([A-Za-z0-9_-]+)\s*:\s*(.*)$/i;
const NOTE_MULTI_LINE_PATTERN = /^note\s+(right|left)\s+of\s+([A-Za-z0-9_-]+)\s*$/i;
const END_NOTE_PATTERN = /^end\s+note$/i;
const STATE_ALIAS_PATTERN = /^state\s+"((?:[^"\\]|\\.)*)"\s+as\s+([A-Za-z0-9_-]+)\s*(\{)?$/;
const STATE_COMPOSITE_PATTERN = /^state\s+([A-Za-z0-9_-]+)\s*\{$/;
const STATE_SIMPLE_PATTERN = /^state\s+([A-Za-z0-9_-]+)(?:\s*<<(choice|fork|join)>>)?$/;
const TRANSITION_PATTERN = /^(\[\*\]|[A-Za-z0-9_-]+)\s*-->\s*(\[\*\]|[A-Za-z0-9_-]+)(?:\s*:\s*(.*))?$/;
const STATE_LABEL_PATTERN = /^([A-Za-z0-9_-]+)\s*:\s*(.*)$/;

const START_NODE_ID = '__start__';
const END_NODE_ID = '__end__';

function parseTransitionLabel(rawLabel: string): {
  event?: string;
  guard?: string;
  effect?: string;
  note?: string;
} {
  const hashIndex = rawLabel.indexOf('#');
  const note = hashIndex >= 0 ? rawLabel.slice(hashIndex + 1).trim() || undefined : undefined;
  const body = (hashIndex >= 0 ? rawLabel.slice(0, hashIndex) : rawLabel).trim();
  if (!body) return { note };

  let guard: string | undefined;
  let beforeGuard = body;
  let afterGuard = '';
  const openBracket = body.indexOf('[');
  const closeBracket = body.indexOf(']');
  if (openBracket >= 0 && closeBracket > openBracket) {
    guard = body.slice(openBracket + 1, closeBracket).trim() || undefined;
    beforeGuard = body.slice(0, openBracket).trim();
    afterGuard = body.slice(closeBracket + 1).trim();
  }

  let event: string | undefined;
  let effect: string | undefined;
  const slashTarget = guard !== undefined ? afterGuard : beforeGuard;
  const slashIndex = slashTarget.indexOf('/');
  if (slashIndex >= 0) {
    if (guard !== undefined) {
      event = beforeGuard || undefined;
      effect = slashTarget.slice(slashIndex + 1).trim() || undefined;
    } else {
      event = slashTarget.slice(0, slashIndex).trim() || undefined;
      effect = slashTarget.slice(slashIndex + 1).trim() || undefined;
    }
  } else {
    event = beforeGuard || undefined;
  }

  return { event, guard, effect, note };
}

export function parseStateMachineMmd(source: string, filePath?: string): StateMachineGraph {
  const lines = source.replace(/\r\n?/g, '\n').split('\n');
  const nodeMap = new Map<string, StateMachineGraphNode>();
  const edges: StateMachineGraphEdge[] = [];
  const notes: StateMachineGraph['notes'] = [];
  const scopeStack: string[] = [];
  let direction: StateMachineGraph['direction'];
  let activeNote: { targetId: string; position: 'left' | 'right'; lines: string[]; line: number } | null = null;
  let edgeCounter = 0;

  const ensureNode = (
    id: string,
    line: number,
    defaults: Partial<StateMachineGraphNode> = {},
  ): StateMachineGraphNode => {
    const existing = nodeMap.get(id);
    if (existing) {
      if (defaults.label && existing.label === existing.id) existing.label = defaults.label;
      if (defaults.isComposite) existing.isComposite = true;
      if (defaults.pseudoKind) {
        existing.isPseudo = true;
        existing.pseudoKind = defaults.pseudoKind;
      }
      return existing;
    }
    const created: StateMachineGraphNode = {
      id,
      label: defaults.label ?? id,
      line,
      parentId: defaults.parentId ?? scopeStack.at(-1),
      ...(defaults.isComposite ? { isComposite: true } : {}),
      ...(defaults.isPseudo ? { isPseudo: true } : {}),
      ...(defaults.pseudoKind ? { pseudoKind: defaults.pseudoKind } : {}),
    };
    nodeMap.set(id, created);
    return created;
  };

  for (let i = 0; i < lines.length; i += 1) {
    const lineNo = i + 1;
    const trimmed = lines[i]?.trim() ?? '';

    if (activeNote) {
      if (END_NOTE_PATTERN.test(trimmed)) {
        notes.push({
          targetId: activeNote.targetId,
          position: activeNote.position,
          text: activeNote.lines.join('\n').trim(),
          line: activeNote.line,
        });
        activeNote = null;
      } else {
        activeNote.lines.push(trimmed);
      }
      continue;
    }

    if (!trimmed || trimmed.startsWith('%%')) continue;
    if (/^stateDiagram(-v2)?$/i.test(trimmed)) continue;

    const dirMatch = trimmed.match(DIRECTION_PATTERN);
    if (dirMatch?.[1]) {
      direction = dirMatch[1].toUpperCase() as StateMachineGraph['direction'];
      continue;
    }

    if (trimmed === '}') {
      scopeStack.pop();
      continue;
    }

    const noteSingle = trimmed.match(NOTE_SINGLE_LINE_PATTERN);
    if (noteSingle) {
      notes.push({
        position: noteSingle[1]!.toLowerCase() as 'left' | 'right',
        targetId: noteSingle[2]!,
        text: noteSingle[3]!.trim(),
        line: lineNo,
      });
      continue;
    }

    const noteMulti = trimmed.match(NOTE_MULTI_LINE_PATTERN);
    if (noteMulti) {
      activeNote = {
        position: noteMulti[1]!.toLowerCase() as 'left' | 'right',
        targetId: noteMulti[2]!,
        lines: [],
        line: lineNo,
      };
      continue;
    }

    const aliasMatch = trimmed.match(STATE_ALIAS_PATTERN);
    if (aliasMatch) {
      const label = aliasMatch[1]!.replace(/\\"/g, '"');
      const id = aliasMatch[2]!;
      const isComposite = Boolean(aliasMatch[3]);
      ensureNode(id, lineNo, { label, isComposite });
      if (isComposite) scopeStack.push(id);
      continue;
    }

    const compMatch = trimmed.match(STATE_COMPOSITE_PATTERN);
    if (compMatch?.[1]) {
      ensureNode(compMatch[1], lineNo, { isComposite: true });
      scopeStack.push(compMatch[1]);
      continue;
    }

    const simpleMatch = trimmed.match(STATE_SIMPLE_PATTERN);
    if (simpleMatch?.[1]) {
      const pseudoKind = simpleMatch[2]?.toLowerCase() as 'choice' | 'fork' | 'join' | undefined;
      ensureNode(simpleMatch[1], lineNo, {
        ...(pseudoKind ? { isPseudo: true, pseudoKind } : {}),
      });
      continue;
    }

    const transMatch = trimmed.match(TRANSITION_PATTERN);
    if (transMatch) {
      const rawFrom = transMatch[1]!;
      const rawTo = transMatch[2]!;
      const rawLabel = transMatch[3]?.trim() || undefined;
      const from = rawFrom === '[*]' ? START_NODE_ID : rawFrom;
      const to = rawTo === '[*]' ? END_NODE_ID : rawTo;
      if (from === START_NODE_ID) {
        ensureNode(START_NODE_ID, lineNo, { label: '[*]', isPseudo: true, pseudoKind: 'start' });
      } else {
        ensureNode(from, lineNo);
      }
      if (to === END_NODE_ID) {
        ensureNode(END_NODE_ID, lineNo, { label: '[*]', isPseudo: true, pseudoKind: 'end' });
      } else {
        ensureNode(to, lineNo);
      }
      const parsed = rawLabel ? parseTransitionLabel(rawLabel) : {};
      edgeCounter += 1;
      edges.push({
        id: `t:${from}->${to}:${edgeCounter}`,
        from,
        to,
        rawLabel,
        ...parsed,
        line: lineNo,
      });
      continue;
    }

    const labelMatch = trimmed.match(STATE_LABEL_PATTERN);
    if (labelMatch?.[1]) {
      const existing = ensureNode(labelMatch[1], lineNo);
      existing.description = labelMatch[2]?.trim() || existing.description;
    }
  }

  return {
    filePath,
    direction,
    nodes: [...nodeMap.values()],
    edges,
    notes,
  };
}

import type { GraphDelta } from '@live-task-graph/core';
import type { TorchoSseMessage } from './types.js';

const DELTA_TYPES = new Set([
  'graph.revision',
  'plan.updated',
  'plan.diff',
  'task.state',
  'node.transitioned',
  'agent.transitioned',
  'agent.sandbox',
  'agent.revocation',
  'group.updated',
  'decision.updated',
  'run.state',
  'run.assigned',
  'run.wait',
  'run.parked',
  'workspace.changed',
  'conflict.updated',
  'evidence.recorded',
  'manager.scope',
  'snapshot.required',
]);

export class TorchoContractError extends Error {
  readonly code = 'torcho_contract_invalid';

  constructor(message: string) {
    super(message);
    this.name = 'TorchoContractError';
  }
}

export class SseParser {
  private buffer = '';

  push(chunk: string): TorchoSseMessage[] {
    this.buffer += chunk.replace(/\r\n/g, '\n').replace(/\r/g, '\n');
    const messages: TorchoSseMessage[] = [];
    let boundary = this.buffer.indexOf('\n\n');
    while (boundary !== -1) {
      const raw = this.buffer.slice(0, boundary);
      this.buffer = this.buffer.slice(boundary + 2);
      const message = this.parseBlock(raw);
      if (message) messages.push(message);
      boundary = this.buffer.indexOf('\n\n');
    }
    return messages;
  }

  private parseBlock(raw: string): TorchoSseMessage | null {
    const dataLines: string[] = [];
    let id: string | undefined;
    let event: string | undefined;
    for (const line of raw.split('\n')) {
      if (!line || line.startsWith(':')) continue;
      const colon = line.indexOf(':');
      const field = colon === -1 ? line : line.slice(0, colon);
      let value = colon === -1 ? '' : line.slice(colon + 1);
      if (value.startsWith(' ')) value = value.slice(1);
      if (field === 'data') dataLines.push(value);
      else if (field === 'id') id = value;
      else if (field === 'event') event = value;
    }
    if (!dataLines.length) return null;
    return { id, event, data: dataLines.join('\n') };
  }
}

export function parseGraphDelta(input: unknown): GraphDelta {
  if (!input || typeof input !== 'object') throw new TorchoContractError('delta must be an object');
  const raw = input as Record<string, unknown>;
  if (typeof raw.seq !== 'number' || typeof raw.stateRevision !== 'number') {
    throw new TorchoContractError('delta requires numeric seq and stateRevision');
  }
  if (typeof raw.type !== 'string' || !DELTA_TYPES.has(raw.type)) {
    throw new TorchoContractError(`unsupported delta type: ${String(raw.type)}`);
  }
  if (typeof raw.producedAt !== 'string') throw new TorchoContractError('delta requires producedAt');
  if (!raw.payload || typeof raw.payload !== 'object') throw new TorchoContractError('delta requires payload');
  return raw as unknown as GraphDelta;
}

export function parseSseMessage(message: TorchoSseMessage): GraphDelta {
  let parsed: unknown;
  try {
    parsed = JSON.parse(message.data);
  } catch {
    throw new TorchoContractError('SSE data is not valid JSON');
  }
  const delta = parseGraphDelta(parsed);
  if (message.event && message.event !== 'delta' && message.event !== 'message' && message.event !== delta.type) {
    throw new TorchoContractError(`SSE event name ${message.event} does not match delta type ${delta.type}`);
  }
  return delta;
}

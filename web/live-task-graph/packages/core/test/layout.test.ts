import { describe, expect, it } from 'vitest';
import {
  ALL_VIEWS,
  COL_W,
  VIEW_CONFIG,
  autoLayout,
  createLayout,
  deserializeLayout,
  dragNode,
  ensureCoords,
  overlaps,
  resetLayout,
  serializeLayout,
  visibleBounds,
} from '../src/index.js';
import { leaf, makeDoc, scope } from './helpers.js';

function sampleDoc() {
  return makeDoc([
    scope('change'),
    scope('1'),
    leaf('1.1'),
    leaf('1.2', { dependsOn: ['1.1'] }),
    scope('2'),
    leaf('2.1', { parentId: '2', dependsOn: ['1.2'] }),
  ]);
}

const noOverlap = (coords: Record<string, { x: number; y: number }>, view: Parameters<typeof autoLayout>[0]) => {
  const cfg = VIEW_CONFIG[view];
  const entries = Object.entries(coords);
  for (let i = 0; i < entries.length; i += 1) {
    for (let j = i + 1; j < entries.length; j += 1) {
      const a = entries[i]?.[1];
      const b = entries[j]?.[1];
      if (!a || !b) continue;
      expect(overlaps(a, b, cfg.cardW, cfg.cardH), `${entries[i]?.[0]} vs ${entries[j]?.[0]}`).toBe(false);
    }
  }
};

describe('auto layout per view', () => {
  it('produces non-overlapping coordinates for all five default views', () => {
    const doc = sampleDoc();
    for (const view of ALL_VIEWS) {
      const result = autoLayout(view, doc);
      expect(Object.keys(result.coords).length).toBeGreaterThan(0);
      noOverlap(result.coords, view);
    }
  });

  it('lays out the plan tree left to right with children to the right of parents', () => {
    const { coords } = autoLayout('plan', sampleDoc());
    expect(coords['change']?.x).toBeLessThan(coords['1']?.x ?? 0);
    expect(coords['1']?.x).toBeLessThan(coords['1.1']?.x ?? 0);
    expect(coords['1.1']?.y).not.toBe(coords['1.2']?.y);
    expect(coords['1']?.y).toBeCloseTo(((coords['1.1']?.y ?? 0) + (coords['1.2']?.y ?? 0)) / 2, 5);
  });

  it('puts non-leaf nodes in a left rail and leaves in dependency wave columns for the waves view', () => {
    const result = autoLayout('waves', sampleDoc());
    expect(result.meta?.railNodeIds).toEqual(['change', '1', '2']);
    const columns = result.meta?.waves ?? [];
    expect(columns.map((column) => column.wave)).toEqual([1, 2, 3]);
    expect(columns[0]?.nodeIds).toEqual(['1.1']);
    expect(columns[1]?.nodeIds).toEqual(['1.2']);
    expect(columns[2]?.nodeIds).toEqual(['2.1']);
    expect(columns[1]?.x).toBe(columns[0]?.x ? (columns[0]?.x ?? 0) + COL_W : 0);
    expect(result.coords['change']?.x).toBeLessThan(columns[0]?.x ?? 0);
  });

  it('lays out only leaf tasks in wave columns for the dependency view', () => {
    const result = autoLayout('deps', sampleDoc());
    expect(result.coords['change']).toBeUndefined();
    expect(result.coords['1']).toBeUndefined();
    expect(result.meta?.headerNodeIds).toEqual(['change', '1', '2']);
    expect(Object.keys(result.coords).sort()).toEqual(['1.1', '1.2', '2.1']);
  });
});

describe('ensureCoords, drag and reset', () => {
  it('keeps existing and pinned coordinates and gives new nodes a free position', () => {
    const doc = sampleDoc();
    const layout = createLayout('plan', doc);
    const moved = dragNode(layout, '1.1', { x: 900, y: 500 });
    expect(moved.pinned instanceof Set && moved.pinned.has('1.1')).toBe(true);
    expect(moved.coords['1.1']).toMatchObject({ x: 900, y: 500 });

    const nextDoc = makeDoc([
      scope('change'),
      scope('1'),
      leaf('1.1'),
      leaf('1.2', { dependsOn: ['1.1'] }),
      scope('2'),
      leaf('2.1', { dependsOn: ['1.2'] }),
      leaf('2.2'),
      leaf('2.3'),
    ]);
    const ensured = ensureCoords('plan', nextDoc, moved);
    expect(ensured.coords['1.1']).toMatchObject({ x: 900, y: 500 });
    expect(ensured.coords['1.2']).toEqual(layout.coords['1.2']);
    expect(ensured.coords['2.2']).toBeDefined();
    expect(ensured.coords['2.3']).toBeDefined();
    expect(ensured.pinned instanceof Set && ensured.pinned.has('1.1')).toBe(true);

    const live = new Set(['change', '1', '1.1', '1.2', '2', '2.1', '2.2', '2.3']);
    const placed = Object.entries(ensured.coords)
      .filter(([id]) => live.has(id))
      .map(([, pos]) => pos);
    const cfg = VIEW_CONFIG.plan;
    for (let i = 0; i < placed.length; i += 1) {
      for (let j = i + 1; j < placed.length; j += 1) {
        const a = placed[i];
        const b = placed[j];
        if (!a || !b) continue;
        expect(overlaps(a, b, cfg.cardW, cfg.cardH)).toBe(false);
      }
    }
  });

  it('retains coordinates of removed nodes for ghosts and replay, while reset clears them', () => {
    const doc = sampleDoc();
    const layout = createLayout('plan', doc);
    const without = makeDoc([scope('change'), scope('1'), leaf('1.1'), leaf('1.2', { dependsOn: ['1.1'] })]);
    const ensured = ensureCoords('plan', without, layout);
    expect(ensured.coords['2']).toBeDefined();
    expect(ensured.coords['2.1']).toBeDefined();
    const reset = resetLayout('plan', without);
    expect(reset.coords['2']).toBeUndefined();
    expect(reset.pinned instanceof Set && reset.pinned.size === 0).toBe(true);
    expect(reset.coords['1.1']).toEqual(autoLayout('plan', without).coords['1.1']);
  });

  it('drags only one view and leaves other views untouched', () => {
    const doc = sampleDoc();
    const layouts = Object.fromEntries(ALL_VIEWS.map((view) => [view, createLayout(view, doc)])) as Record<
      (typeof ALL_VIEWS)[number],
      ReturnType<typeof createLayout>
    >;
    const planBefore = serializeLayout(layouts.plan);
    layouts.waves = dragNode(layouts.waves, '1.1', { x: 42, y: 77 });
    expect(layouts.waves.coords['1.1']).toMatchObject({ x: 42, y: 77 });
    expect(layouts.waves.pinned instanceof Set && layouts.waves.pinned.has('1.1')).toBe(true);
    expect(serializeLayout(layouts.plan)).toEqual(planBefore);
    expect(layouts.plan.coords['1.1']).not.toEqual({ x: 42, y: 77 });
    expect(() => dragNode(layouts.plan, '1.1', { x: 0, y: 0 })).not.toThrow();
    expect(doc.nodes.find((n) => n.id === '1.1')?.title).toBe('Task 1.1');
  });

  it('round-trips layout state through JSON with pinned as an array', () => {
    const doc = sampleDoc();
    const layout = dragNode(createLayout('deps', doc), '1.2', { x: 300, y: 180 });
    layout.zoom = 1.25;
    const serialized = serializeLayout(layout);
    expect(Array.isArray(serialized.pinned)).toBe(true);
    const restored = deserializeLayout(JSON.parse(JSON.stringify(serialized)));
    expect(restored.pinned instanceof Set).toBe(true);
    expect(restored.coords['1.2']).toMatchObject({ x: 300, y: 180 });
    expect(restored.zoom).toBe(1.25);
  });

  it('expands visible bounds for dragged nodes outside the auto layout', () => {
    const doc = sampleDoc();
    const base = visibleBounds('plan', doc, createLayout('plan', doc).coords);
    const layout = dragNode(createLayout('plan', doc), '1.1', { x: 1800, y: 900 });
    const bounds = visibleBounds('plan', doc, layout.coords);
    expect(bounds.width).toBeGreaterThan(base.width);
    expect(bounds.height).toBeGreaterThan(base.height);
  });
});

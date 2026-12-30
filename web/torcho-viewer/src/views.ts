import { readFile, readdir, stat } from 'node:fs/promises';
import path from 'node:path';
import { DEFAULT_PLANNING_DIR, SnapshotReadError, loadTspecCoreModule } from './snapshotSource.ts';

export type ScenarioView = { name: string; raw: string };

export type RequirementView = { name: string; text: string; scenarios: ScenarioView[] };

export type SpecView = {
  id: string;
  title: string;
  path: string;
  purpose: string;
  requirements: RequirementView[];
};

export type GlobalSpecs = { scope: 'global'; specs: SpecView[] };

export type DeltaOperation = {
  operation: 'ADDED' | 'MODIFIED' | 'REMOVED' | 'RENAMED';
  name: string;
  from?: string;
  raw?: string;
};

export type ChangeSpec = { capability: string; path: string; deltaOperations: DeltaOperation[] };

export type ChangeSpecs = { scope: 'change'; change: string; specs: ChangeSpec[] };

export type FsmNode = { id: string; label: string; kind?: string; text?: string };

export type FsmEdge = { id: string; from: string; to: string; kind?: string; label?: string };

export type FsmGraph = {
  id: string;
  kind: 'fsm';
  title: string;
  lifecycle: string;
  mode: string;
  path: string;
  nodes: FsmNode[];
  edges: FsmEdge[];
};

export type GlobalFsms = { scope: 'global'; fsms: FsmGraph[] };

export type ChangeFsms = { scope: 'change'; change: string; fsms: FsmGraph[] };

type ViewOptions = { cwd: string; env?: NodeJS.ProcessEnv; tspecBin?: string; planningDir?: string };

type SpecListItem = { id: string; specFile: string; title: string };

type SpecQueryModule = { listSpecs(specsDir: string, specFilename?: 'spec.md' | 'spec.org'): Promise<SpecListItem[]> };

type OrgRequirement = {
  text: string;
  name?: string;
  scenarios: Array<{ name?: string; rawText: string }>;
};

type OrgSpecModule = {
  readOrgMainSpec(content: string, name: string): {
    spec: { overview: string; requirements: OrgRequirement[] };
  };
  readOrgDelta(content: string): {
    added: Array<{ name: string; raw: string }>;
    modified: Array<{ name: string; raw: string }>;
    removedBlocks: Array<{ name: string; raw: string }>;
    renamed: Array<{ from: string; to: string }>;
  };
};

type StateMachine = {
  metadata: { slug: string; lifecycle: string; mode: string };
  states: Array<{ id: string; label: string; description?: string; isComposite?: boolean }>;
  transitions: Array<{ from: string; to: string; event?: string; guard?: string; effect?: string; rawLabel?: string }>;
};

type ModelModule = {
  checkStateMachineModel(content: string, options: { filePath: string }): { model: StateMachine; issues: Array<{ level: string; line?: number; message: string }> };
  checkCrossMachineCalls(models: StateMachine[]): Array<{ path: string; line?: number; message: string }>;
};

export function resolvePlanningRoot(options: ViewOptions): string {
  return path.resolve(options.cwd, options.planningDir ?? (options.env ?? process.env).TSPEC_DIR ?? DEFAULT_PLANNING_DIR);
}

async function readOptional(file: string): Promise<string | undefined> {
  try {
    return await readFile(file, 'utf8');
  } catch (error) {
    if ((error as { code?: string }).code === 'ENOENT') return undefined;
    throw new SnapshotReadError(502, `cannot read ${file}: ${(error as Error).message}`);
  }
}

async function isDirectory(target: string): Promise<boolean> {
  try {
    return (await stat(target)).isDirectory();
  } catch (error) {
    if ((error as { code?: string }).code === 'ENOENT') return false;
    throw new SnapshotReadError(502, `cannot inspect ${target}: ${(error as Error).message}`);
  }
}

function relativePath(root: string, file: string): string {
  return path.relative(root, file).split(path.sep).join('/');
}

export async function loadGlobalSpecs(options: ViewOptions): Promise<GlobalSpecs> {
  const root = resolvePlanningRoot(options);
  const specsDir = path.join(root, 'specs');
  if (!(await isDirectory(specsDir))) return { scope: 'global', specs: [] };
  const query = await loadTspecCoreModule<SpecQueryModule>('core/spec-query.js', options);
  const parser = await loadTspecCoreModule<OrgSpecModule>('core/parsers/org-structure.js', options);
  const specs: SpecView[] = [];
  for (const item of await query.listSpecs(specsDir, 'spec.org')) {
    const content = await readOptional(item.specFile);
    if (content === undefined) continue;
    const parsed = parser.readOrgMainSpec(content, item.id);
    specs.push({
      id: item.id,
      title: item.title,
      path: relativePath(root, item.specFile),
      purpose: parsed.spec.overview,
      requirements: parsed.spec.requirements.map((requirement) => ({
        name: requirement.name ?? requirement.text,
        text: requirement.text,
        scenarios: requirement.scenarios.map((scenario, index) => ({ name: scenario.name ?? `scenario-${index + 1}`, raw: scenario.rawText })),
      })),
    });
  }
  specs.sort((a, b) => a.id.localeCompare(b.id));
  return { scope: 'global', specs };
}

export async function loadChangeSpecs(changeId: string, options: ViewOptions): Promise<ChangeSpecs> {
  const root = resolvePlanningRoot(options);
  const changeDir = path.join(root, 'changes', changeId);
  const specsDir = path.join(changeDir, 'specs');
  if (!(await isDirectory(specsDir))) return { scope: 'change', change: changeId, specs: [] };
  const query = await loadTspecCoreModule<SpecQueryModule>('core/spec-query.js', options);
  const parser = await loadTspecCoreModule<OrgSpecModule>('core/parsers/org-structure.js', options);
  const specs: ChangeSpec[] = [];
  for (const item of await query.listSpecs(specsDir, 'spec.org')) {
    const content = await readOptional(item.specFile);
    if (content === undefined) continue;
    const delta = parser.readOrgDelta(content);
    specs.push({
      capability: item.id,
      path: relativePath(root, item.specFile),
      deltaOperations: [
        ...delta.added.map((block) => ({ operation: 'ADDED' as const, name: block.name, raw: block.raw })),
        ...delta.modified.map((block) => ({ operation: 'MODIFIED' as const, name: block.name, raw: block.raw })),
        ...delta.removedBlocks.map((block) => ({ operation: 'REMOVED' as const, name: block.name, raw: block.raw })),
        ...delta.renamed.map((pair) => ({ operation: 'RENAMED' as const, name: pair.to, from: pair.from })),
      ],
    });
  }
  specs.sort((a, b) => a.capability.localeCompare(b.capability));
  return { scope: 'change', change: changeId, specs };
}

function transitionLabel(transition: StateMachine['transitions'][number]): string {
  const head = [transition.event, transition.guard === undefined ? undefined : `[${transition.guard}]`].filter(Boolean).join(' ');
  const effect = transition.effect === undefined ? '' : `/ ${transition.effect}`;
  return [head, effect].filter(Boolean).join(' ') || transition.rawLabel || '';
}

async function loadFsmGraphs(fsmsDir: string, root: string, options: ViewOptions): Promise<FsmGraph[]> {
  if (!(await isDirectory(fsmsDir))) return [];
  const model = await loadTspecCoreModule<ModelModule>('core/model/index.js', options);
  const graphs: FsmGraph[] = [];
  const models: StateMachine[] = [];
  const invalid: string[] = [];
  for (const entry of await readdir(fsmsDir, { withFileTypes: true })) {
    if (!entry.isFile() || !entry.name.toLowerCase().endsWith('.mmd')) continue;
    const file = path.join(fsmsDir, entry.name);
    const content = await readFile(file, 'utf8');
    const checked = model.checkStateMachineModel(content, { filePath: file });
    const errors = checked.issues.filter((issue) => issue.level === 'ERROR');
    if (errors.length > 0) {
      invalid.push(...errors.map((issue) => `${relativePath(root, file)}:${issue.line ?? '?'}: ${issue.message}`));
      continue;
    }
    const parsed = checked.model;
    models.push(parsed);
    graphs.push({
      id: parsed.metadata.slug,
      kind: 'fsm',
      title: parsed.metadata.slug,
      lifecycle: parsed.metadata.lifecycle,
      mode: parsed.metadata.mode,
      path: relativePath(root, file),
      nodes: parsed.states.map((state) => ({
        id: state.id,
        label: state.label,
        ...(state.isComposite ? { kind: 'composite' } : { kind: 'state' }),
        ...(state.description === undefined ? {} : { text: state.description }),
      })),
      edges: parsed.transitions.map((transition, index) => ({
        id: `${parsed.metadata.slug}:${index}`,
        from: transition.from,
        to: transition.to,
        kind: 'transition',
        ...(transitionLabel(transition) ? { label: transitionLabel(transition) } : {}),
      })),
    });
  }
  for (const issue of model.checkCrossMachineCalls(models)) {
    invalid.push(`${relativePath(root, issue.path)}:${issue.line ?? '?'}: ${issue.message}`);
  }
  if (invalid.length > 0) throw new SnapshotReadError(502, `invalid FSM files:\n  - ${invalid.join('\n  - ')}`);
  graphs.sort((a, b) => a.id.localeCompare(b.id));
  return graphs;
}

export async function loadGlobalFsms(options: ViewOptions): Promise<GlobalFsms> {
  const root = resolvePlanningRoot(options);
  return { scope: 'global', fsms: await loadFsmGraphs(path.join(root, 'fsms'), root, options) };
}

export async function loadChangeFsms(changeId: string, options: ViewOptions): Promise<ChangeFsms> {
  const root = resolvePlanningRoot(options);
  const changeDir = path.join(root, 'changes', changeId);
  return { scope: 'change', change: changeId, fsms: await loadFsmGraphs(path.join(changeDir, 'fsms'), root, options) };
}

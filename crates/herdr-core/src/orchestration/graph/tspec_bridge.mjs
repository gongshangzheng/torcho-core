import * as fs from 'node:fs';
import * as path from 'node:path';
import { pathToFileURL } from 'node:url';

function findTspec() {
  const pathEnv = process.env.PATH ?? '';
  const extensions = process.platform === 'win32'
    ? (process.env.PATHEXT ?? '.EXE;.CMD;.BAT;.COM').split(';')
    : [''];
  for (const directory of pathEnv.split(path.delimiter)) {
    if (!directory) continue;
    for (const extension of extensions) {
      const candidate = path.join(directory, 'tspec' + extension);
      try {
        if (fs.statSync(candidate).isFile()) return candidate;
      } catch {
        // Not a candidate in this PATH entry.
      }
    }
  }
  return undefined;
}

function resolveTspecPackage() {
  const executable = findTspec();
  if (!executable) throw new Error('tspec was not found on PATH');
  let real;
  try {
    real = fs.realpathSync(executable);
  } catch {
    real = executable;
  }
  const root = path.dirname(path.dirname(real));
  const graphModule = path.join(root, 'dist', 'core', 'org-task-graph.js');
  if (!fs.existsSync(graphModule)) {
    throw new Error(
      `tspec at ${executable} does not expose the internal read-only task graph module ${graphModule}`
    );
  }
  return { root, graphModule };
}

async function main() {
  const argv = process.argv.slice(1);
  const [checkout, change] = argv[0]?.endsWith('tspec_bridge.mjs') ? argv.slice(1) : argv;
  if (!checkout || !change) throw new Error('internal graph bridge requires a checkout and a change');
  const { root: packageRoot, graphModule } = resolveTspecPackage();
  const dist = path.join(packageRoot, 'dist');
  const { resolveRootForCommand } = await import(pathToFileURL(path.join(dist, 'core', 'root-selection.js')).href);
  const { validateChangeExists } = await import(pathToFileURL(path.join(dist, 'commands', 'workflow', 'shared.js')).href);
  const { resolveSchemaForChange } = await import(pathToFileURL(path.join(dist, 'utils', 'change-metadata.js')).href);
  const { resolveSchema, resolveArtifactOutputPath } = await import(
    pathToFileURL(path.join(dist, 'core', 'artifact-graph', 'index.js')).href
  );
  const { loadProjectedOrgTaskGraph } = await import(pathToFileURL(graphModule).href);

  const root = await resolveRootForCommand({ cwd: checkout, json: true }, { allowImplicitRoot: false });
  if (!root) return;
  const resolvedChange = await validateChangeExists(change, root.path, root.changesDir);
  const changeDir = path.join(root.changesDir, resolvedChange);
  const schemaName = resolveSchemaForChange(changeDir, undefined, root.path);
  const schema = resolveSchema(schemaName, root.path);
  const taskArtifact = schema.artifacts.find((artifact) => artifact.id === 'tasks');
  if (!taskArtifact) throw new Error(`Change '${resolvedChange}' has no task manifest artifact.`);
  const sourcePath = resolveArtifactOutputPath(changeDir, taskArtifact.generates);
  const loaded = await loadProjectedOrgTaskGraph({ changeDir, sourcePath, mode: 'readonly' });
  if (loaded.missing) throw new Error(`Missing Org tasks file: ${loaded.sourcePath}`);

  const taskById = new Map(loaded.doc.tasks.map((entry) => [entry.task.id, entry.task]));
  const nodes = loaded.graph.nodes.map((node) => {
    const task = taskById.get(node.id);
    return {
      id: node.id,
      position: node.position,
      title: node.title,
      role: node.role,
      state: node.state,
      ...(task?.role !== undefined ? { taskRole: task.role } : {}),
      ...(node.driver !== undefined ? { driver: node.driver } : {}),
      ...(node.files !== undefined ? { files: node.files } : {}),
      ...(node.resources !== undefined ? { resources: node.resources } : {}),
      dependencies: node.dependencies,
      entry: { ready: node.entry.ready, blockedBy: node.entry.blockedBy },
      delivery: {
        delivered: node.delivery.delivered,
        closed: node.delivery.closed,
        cancelled: node.delivery.cancelled,
      },
      properties: {
        ...(task?.files !== undefined ? { FILES: task.files } : {}),
        ...(task?.resources !== undefined ? { RESOURCES: task.resources } : {}),
      },
    };
  });
  console.log(JSON.stringify({
    change: resolvedChange,
    graph: {
      taskModel: loaded.graph.taskModel,
      sourcePath: loaded.graph.sourcePath,
      sourceSha256: loaded.graph.sourceSha256,
      nodes,
      diagnostics: loaded.graph.diagnostics,
    },
    root: { path: root.path },
  }));
}

try {
  await main();
} catch (error) {
  const message = error instanceof Error ? error.message : String(error);
  const code = error && typeof error === 'object' && error.diagnostic && typeof error.diagnostic.code === 'string'
    ? error.diagnostic.code
    : 'task_error';
  console.log(JSON.stringify({ status: [{ severity: 'error', code, message }] }));
  process.exitCode = 1;
}

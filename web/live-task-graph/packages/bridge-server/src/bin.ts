import { realpath } from 'node:fs/promises';
import path from 'node:path';
import { startBridgeServer } from './server.js';
import { listTspecChanges } from './tspec.js';
import type { BridgeServerOptions } from './server.js';

const USAGE = `usage: live-task-graph-bridge --repo <dir> [--change <id>]... [--port <n>] [--poll-ms <n>]
  Serves read-only tspec task JSON and torcho run state on 127.0.0.1.
  Without --change, every change tspec lists for the repository is served.`;

function parseArgs(argv: string[]): Partial<BridgeServerOptions> {
  const options: Partial<BridgeServerOptions> & { changeIds?: string[] } = {};
  for (let index = 0; index < argv.length; index += 1) {
    const arg = argv[index];
    const next = argv[index + 1];
    if (arg === '--repo' && next) {
      options.repoRoot = next;
      index += 1;
    } else if (arg === '--change' && next) {
      (options.changeIds ??= []).push(next);
      index += 1;
    } else if (arg === '--port' && next) {
      options.port = Number(next);
      index += 1;
    } else if (arg === '--poll-ms' && next) {
      options.pollMs = Number(next);
      index += 1;
    } else if (arg === '--tspec' && next) {
      options.tspecBin = next;
      index += 1;
    } else if (arg === '--torcho' && next) {
      options.torchoBin = next;
      index += 1;
    } else if (arg === '--planning-dir' && next) {
      options.planningDir = next;
      index += 1;
    } else if (arg === '--help' || arg === '-h') {
      console.log(USAGE);
      process.exit(0);
    } else {
      throw new Error(`unknown argument: ${arg}`);
    }
  }
  if (options.changeIds) options.changeIds = [...new Set(options.changeIds)];
  return options;
}

async function main(): Promise<void> {
  const parsed = parseArgs(process.argv.slice(2));
  if (!parsed.repoRoot) {
    console.error(USAGE);
    process.exit(2);
  }
  const repoRoot = await realpath(path.resolve(parsed.repoRoot));
  const changeIds =
    parsed.changeIds && parsed.changeIds.length
      ? parsed.changeIds
      : await listTspecChanges({ repoRoot, planningDir: parsed.planningDir, env: parsed.tspecBin ? { TSPEC_BIN: parsed.tspecBin } : undefined });
  const bridge = await startBridgeServer({ ...parsed, repoRoot, changeIds });
  process.stderr.write(`live-task-graph bridge listening on ${bridge.url} (repo ${repoRoot}, changes: ${changeIds.join(', ') || 'none'})\n`);
  const shutdown = async () => {
    await bridge.close();
    process.exit(0);
  };
  process.on('SIGINT', () => void shutdown());
  process.on('SIGTERM', () => void shutdown());
}

main().catch((error: unknown) => {
  process.stderr.write(`${error instanceof Error ? error.message : String(error)}\n`);
  process.exit(1);
});

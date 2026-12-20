export const ORG_TASK_GRAPH_FILENAME = 'task-graph.json';
export const ORG_TASK_GRAPH_FORMAT_VERSION = 1 as const;

export type CacheRootOptions = {
  env?: Record<string, string | undefined>;
  platform?: 'darwin' | 'linux' | 'win32' | string;
  tmpdir?: string;
};

function joinPath(platform: string, ...parts: string[]): string {
  const sep = platform === 'win32' ? '\\' : '/';
  return parts
    .map((part, index) => {
      let clean = part;
      if (index > 0) clean = clean.replace(/^[\\/]+/, '');
      if (index < parts.length - 1) clean = clean.replace(/[\\/]+$/, '');
      return clean;
    })
    .filter(Boolean)
    .join(sep);
}

/**
 * Pure mirror of OpenSpec origin/main `resolveOpenSpecCacheRoot` so the browser
 * adapter can display and verify OS cache graph paths without Node `fs`/`os`.
 */
export function resolveOpenSpecCacheRoot(options: CacheRootOptions = {}): string {
  const env = options.env ?? {};
  const platform = options.platform ?? 'darwin';
  const tmpdir = options.tmpdir ?? '/tmp';

  const explicit = env.OPENSPEC_CACHE_DIR?.trim();
  if (explicit) return explicit;
  if (platform === 'win32') {
    const localAppData = env.LOCALAPPDATA?.trim();
    if (localAppData) return joinPath(platform, localAppData, 'openspec', 'cache');
    return joinPath(platform, tmpdir, 'openspec-cache');
  }
  const xdgCacheHome = env.XDG_CACHE_HOME?.trim();
  if (xdgCacheHome) return joinPath(platform, xdgCacheHome, 'openspec');
  return joinPath(platform, tmpdir, 'openspec-cache');
}

export function resolveOrgTaskGraphCacheRoot(options: CacheRootOptions = {}): string {
  const platform = options.platform ?? 'darwin';
  return joinPath(platform, resolveOpenSpecCacheRoot(options), 'task-graph');
}

export function resolveOrgTaskGraphCachePath(
  cacheDir: string,
  sourceSha256: string,
  platform = 'darwin',
): string {
  if (!/^[a-f0-9]{64}$/.test(sourceSha256)) {
    throw new Error(`Invalid Org task source SHA-256 for cache key: ${sourceSha256}`);
  }
  return joinPath(platform, cacheDir, `${sourceSha256}.json`);
}

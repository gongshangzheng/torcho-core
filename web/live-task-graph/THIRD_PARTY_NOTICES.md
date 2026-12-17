# Third-party notices

This frontend workspace is distributed under the MIT License (see `LICENSE` in this directory); the enclosing torcho-core repository keeps its own Apache-2.0 license. Direct dependencies and development tools use the following licenses at the time of writing. No GPL, AGPL, SSPL, EPL or MPL packages are installed or required. `elkjs` (EPL-2.0) is intentionally not a dependency.

## Runtime dependencies

| Package | Used by | License |
| --- | --- | --- |
| `@xyflow/react` | `@live-task-graph/react-flow`, example | MIT |
| `@dagrejs/dagre` | `@live-task-graph/core` | MIT |
| `react`, `react-dom` | example and React peer dependencies | MIT |

## Build and test dependencies

| Package | License |
| --- | --- |
| `vite`, `@vitejs/plugin-react` | MIT |
| `typescript` | Apache-2.0 |
| `vitest` | MIT |
| `@testing-library/react` | MIT |
| `jsdom` | MIT |
| `eslint`, `@eslint/js` | MIT |
| `typescript-eslint` | MIT |
| `globals` | MIT |
| `@types/react`, `@types/react-dom` | MIT |

## Transitive packages

The installed dependency tree at implementation time is made of MIT, ISC, MIT-0, Apache-2.0, BSD-2-Clause, BSD-3-Clause, BlueOak-1.0.0, Python-2.0, CC-BY-4.0 (`caniuse-lite` data) and CC0-1.0 packages. Transitive license texts are distributed with their packages in `node_modules` and must be preserved by redistributors. Run `pnpm licenses list` after installation to regenerate the full inventory for a release.

The repository contains no vendored source from other projects. The design documents in `docs/design/` were produced for this project; `docs/design/index.html` is a self-contained prototype and is not part of the built bundles.

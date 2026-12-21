# When a real runtime probe is required

Read this when planning verification for behavior that unit tests cannot exercise at the real boundary.

## Use a real or isolated probe when

- UI or WebView behavior: rendering, input, isolation, IPC boundaries, focus, or persistence. Exercise the real app or webview process in an isolated runtime; DOM or component mocks do not prove the boundary.
- Installers, packaging, upgrades, or first-run materialization: run the real installer or materializer with a scratch HOME and config root, then inspect resulting files, permissions, and preserved user files.
- Process lifecycle, terminals, signals, timeouts, or cleanup: run real processes in an isolated session and observe exit, orphan cleanup, and persisted state.
- Platform-specific behavior: file permissions, symlinks, named pipes, app bundles, or OS integration. Probe on the target platform; a mocked platform boundary is not acceptance evidence.
- Authorization and permission boundaries: exercise the real allow, ask, and deny paths, including the case that must reject without a prompt.
- Network, remote host, or cross-process boundaries: use a real local peer or loopback service and verify both success and failure or reconnect paths.

## Designing a probe

- Isolate state: scratch HOME, config root, state root, and session name; use the real binary or app; clean up afterward.
- Observe from outside the implementation: exit codes, files on disk, persisted records, logs, rendered output, or process state.
- Show the probe can fail: when practical, run it against the old behavior or a deliberately broken input so a pass means something.
- Record the exact inputs, commands, and observed results as evidence, and state what could not be probed on this machine.

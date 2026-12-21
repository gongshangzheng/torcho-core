---
name: torcho
description: "Use torcho for supervised multi-agent state-machine actions: delegate tasks into isolated worktrees, track runs with ls/get/read/send/wait/kill/report, query agent parent-child relations, walk static decision trees, manage groups and group messages, and read graph readiness."
---

This skill is for torcho, the supervised state-machine command surface over herdr-core.

Before acting, run `torcho --skill` and follow the model-facing state-machine guide.
Use `hc` for ordinary terminal work; run `hc --skill` for the terminal manual.

Core state-machine actions:

- Task runs: `torcho delegate`, `torcho ls`, `torcho get`, `torcho read`, `torcho send`, `torcho wait`, `torcho kill`, `torcho report`.
- Batch reads and dispatch: `torcho batch`, `torcho graph`, `torcho dispatch`.
- Agents: `torcho agent children <parent>`, `torcho agent parent <agent>`.
- Decisions: `torcho decision tree-put/start/answer/escalate/tick/status`.
- Groups: `torcho group create`, `torcho group claim`, `torcho group wake`, `torcho group send`, `torcho group join`, `torcho group roster`, `torcho group state`, `torcho group wait`, `torcho group monitor`.

Keep actions inside the recorded role and write scope, keep parent-child links immutable, and use the decision and group state machines rather than side channels.

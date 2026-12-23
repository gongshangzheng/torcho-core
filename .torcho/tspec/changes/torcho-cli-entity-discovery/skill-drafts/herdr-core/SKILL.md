---
name: herdr-core
description: "Operate terminals, background processes, files, and remote machines for human-driven runtime work."
---

# herdr-core

herdr-core provides `hc`, the low-level terminal, process, file, and machine
runtime for human operators and direct terminal scripts. It is not the older
`herdr` multiplexer; use `hc`, never `herdr`.

Run `hc --help` to list commands and scopes, then `hc <command> --help` or
`hc <scope> <command> --help` for exact arguments. Use `hc instructions
--list` for topics or add a key to list its children. `hc instructions <key>`
shows the description. Add `--content` to read that page.
Longer guidance is written for human terminal operations.

Use `hc` directly for human-operated terminals, servers, files, and machines.
For supervised agent dispatch, Child agents/shells, Groups, Run cancellation,
or torcho-managed Worktree access, use `torcho` under the Torcho skill instead
of driving managed entities through raw terminal commands.

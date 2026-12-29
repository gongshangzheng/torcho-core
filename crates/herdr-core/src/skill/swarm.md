## Swarm boards details

Read this reference when coordinating several agents or terminals on one
shared board, diagnosing wait or wake behavior, or interpreting stall monitor
results. Swarm is native to torcho core: rosters and messages persist in
`<state>/orchestration/swarm.json` through the same ordered single-writer path
as `core-state.json` (`format_version = 6`). There is no external orch process,
no daemon, no MagicDNS lookup, and no orch compatibility layer.

A member name is 1 to 24 lowercase ASCII characters matching
`^[a-z0-9][a-z0-9_-]{0,23}$`; `all` is reserved for `@all` broadcasts. The
member `driver` is `torcho`, the core's own terminal transport; old host
drivers map to this transport. A member's terminal is addressed by the same
terminal address `hc` uses (`t7`, a name, or `core-name/t7` on this core).
A member moves through `working`, `waiting`, `stopped`, and `killed`; `killed`
is terminal and cannot be rejoined, transitioned, woken, or resurrected by a
later `join`.

Each Group owns one immutable `board_id` and one subordinate Board whose
`group_uuid` names the Group. `group.create` is the only entry point that
creates a Board; it returns the generated `board_id` to use with `group join`,
`group send`, and the other board commands. `group.join` refuses
`--owner-agent-uuid`, `--title`, and `--description` with `invalid_binding`,
and unknown or orphan boards are rejected without creating a Board.

```sh
torcho group create --group team --mode hierarchical --owner owner-1
torcho group join <board_id> --name writer-a --terminal t5 --role executor --worktree /repo
torcho group roster <board_id> --probe
torcho group state <board_id> writer-a stopped
torcho group state <board_id> writer-a killed
```

Read-only history over a Group Board or a verified Codex subagent uses
`torcho conversation search <scope> <target>` and
`torcho conversation show <scope> <target> <locator>`. Search returns bounded
summaries, stable locators, and bound cursors; show reads original bodies with
bounded before and after context. Neither command writes a board or wakes a
member.

`swarm.post` validates and appends the message to the board first, flushes it
to disk, and only then attempts wakeups. Each `@name` or `@all` is parsed
deterministically from the body: email addresses such as `user@example.com`,
Markdown blockquote lines, fenced code blocks, inline code spans,
double-quoted spans, and backslash-escaped `\@` tokens are ignored; names
are lowercase and bounded, duplicates keep first-appearance order, and a
self-mention never wakes its author. Mentions resolve only to unique member
handles on the message's own board by exact match; `all` is reserved for
`@all`, and no prefix or cross-board lookup occurs. One message may name
several members and `@all` together: `@all` expands to every non-killed
member except the author whose `joined_seq` is before the message, sorted by
name, then explicit mentions follow in first-appearance order and deduplicate
against the broadcast. A message with no valid mention persists with empty
targets and deliveries. A `Waiting` group persists the message as history only
with empty targets and deliveries, no delivery intents, no terminal wake, and a
warning; `--no-wake` also persists only. A wake notice is sent through
`terminal.send` to the member terminal; the result always carries
`persisted: true`, the message `seq`, each delivery's status and reason, and
`needs_authority` (with its authority domain when escalated). An explicitly
named target that is missing, stopped, killed, has no terminal, or whose
terminal is gone or refuses the send is reported `undelivered` with its
reason while the message remains on the board; only an undelivered
explicit target sets `needs_authority: true`. A broadcast excludes the sender and
includes stopped members as non-explicit undelivered deliveries without setting
`needs_authority`. Partial delivery failure keeps the message and reports each
target independently; mentioning a member never grants administrative
permissions or bypasses `role_denied`. Newly joined members receive only
messages posted after they join; reading earlier history requires separate
historical-read authorization.

```sh
torcho group send team --author writer-a --kind report --body '@verifier review #1'
torcho group send team --author writer-a --body '@verifier @reviewer please review'
torcho group send team --author writer-a --body '@all sync status'
torcho group send team --author writer-a --body '> @all quoted; plain status' --no-wake
torcho group send team --author writer-a --file report.txt --no-wake
```

`wait` captures the ordered writer's commit cursor before reading the
board, then waits without polling for a matching committed message, timeout,
or disconnect. After a core restart, pass the last consumed sequence as
`--since` to resume from the persisted board. A failed storage write sends
no terminal notice or commit event. The writer may retry and commit the
message later, so check the board before repeating a failed post.

While blocked the member is `waiting` with `wait_cursor` set to `since` and
`wait_mentions_only` recorded. On exit, a member that is still waiting returns
to `working` and clears the cursor. With the default
mentions-only filter, only non-self messages naming `@member` or `@all` wake
it; `--all-messages` wakes on every non-self message after `since`. A matched
wait returns every message after `since` plus `matched_seqs`; a timeout returns
`timed_out: true` with the latest `last_seq`.

```sh
torcho group wait team --member verifier --since 2 --timeout 30
torcho group wait team --member verifier --since 2 --all-messages
```

`monitor` is a one-shot inspection. Without `--wake`, `--revive`, `--nudge`,
or `--cadence` it only reads the roster, messages, and optional terminal
probes; it writes no record and sends nothing. It classifies the board as `empty_roster`, `active_members`,
`unread_mention`, `waiting_on_idle_board`, `idle_timeout`, or
`no_suggested_target`, and returns one deterministic `suggested_target`:
the waiting member with the earliest unread matching seq, or when the board is
idle past the threshold, the reachable member whose roster entry updated most
recently. With `--wake` and a stalled verdict, it appends exactly one reminder
naming only that single suggested target (never `@all`) and wakes only that
target. A healthy board stays untouched even with `--wake`. `--probe` observes
terminal liveness without rewriting the roster: a finished terminal counts as
stopped, while a missing record stays unknown.

`--revive` is coordinator-gated and revives stopped workers that have unread
mentions by delivering a wake for their latest pending mention. It records
the delivery outcome and changes the declared state to `working` only after
an acknowledged delivery; killed members and tombstoned names are refused, and
repeated attempts are rate-limited. Each revive returns the member, its unread
sequences, the wake sequence, the state after the attempt, and the typed
delivery.
`--nudge` is coordinator-gated and sends at most one turn-end nudge per wake
sequence, recorded without automatic retry. `--cadence` is coordinator-gated
and persists `quiet_since_ms`, `last_alert_ms`, `alert_count`, and
`last_failure_ms` on the board; the defaults are 3 minutes quiet, 10 minutes
between repeats, and 3 alerts, overridable with `--quiet-ms`, `--repeat-ms`,
and `--max-alerts`. Non-positive policy values fail with `invalid_params`.
Work clears the quiet clock and alert count, and a failed delivery or commit
records the failure without advancing the alert count.
Terminal probes never rewrite declared state or trigger revive.

```sh
torcho group monitor team
torcho group monitor team --idle-seconds 120 --probe --wake
torcho group monitor team --revive --nudge --cadence --quiet-ms 180000 --repeat-ms 600000 --max-alerts 3
```

Permissions follow the orchestration operation table. A run terminal's
`run_capability` and `run_generation` resolve its recorded role before any
coordinator token, and a bound non-coordinator caller suppresses a coordinator
token; `--caller` alone grants nothing. Coordinator credentials
(`TORCHO_COORDINATOR_TOKEN` or the coordinator token file) or a coordinator-role
run capability hold `swarm.join`, `swarm.state`, and
`swarm.monitor --wake`, in addition to every worker row. A worker or planner run
capability, or a worker caller without coordinator credentials, may `swarm.post`
and `swarm.wait` for board participation, and may read `roster` and read-only
`monitor`. Wrong or absent run capabilities grant no recorded role; without a
valid coordinator capability or a non-coordinator binding, administrative
operations are refused with typed `role_denied` before any write. `--json`
prints the same typed result fields as the table above; failures print the
typed `{error: {kind, message, hint}}` shape and name the next `torcho group`
command.

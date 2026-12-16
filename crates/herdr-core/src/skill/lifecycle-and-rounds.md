## Long-lived and one-shot runs details

Read this reference when running a long-lived planner across rounds, reading `rounds[]`, diagnosing round-end back-propagation or `notes = false`, choosing an interactive or one-shot program, or detaching after the change is complete.

Lifecycle defaults follow the work role stated at admission, not the
permission tier a role profile may lower. `planner`, `architect`, and
`coordinator` runs are long-lived by default: `never` reclaim with
`independent` survival. `architect` shares the planner tier and its default
permission ceiling, so it is long-lived with `planner`. Every other role
(`executor`, `reviewer`, `explorer`, `tester`, `writer`, `researcher`,
`worker`) is one-shot by default: `when_done` reclaim with `ephemeral_parent`
survival. Explicit `--survival` and `--reclaim-policy` flags override the
defaults for any role, for example a one-shot planner with
`--survival ephemeral_parent --reclaim-policy when_done`, or a long-lived
executor with `--survival independent --reclaim-policy never`. Use an
explicit override only when the task shape, not the role, decides the
lifetime. A read-only `researcher` child uses the one-shot defaults and reports
through its final trailing output, while a `planner` child is long-lived and
independent; both record the calling terminal as `parent_terminal`. Reclaim
policy governs only the run record: no policy deletes a physical worktree or
branch, and `torcho reap` and `torcho close` never run `git worktree remove`.

Desktop visibility follows the same role split independently of a lowered
profile permission and of explicit `--survival` or `--reclaim-policy` overrides.
The default `--window auto` gives `planner`, `architect`, and `coordinator` runs
a Desktop pane in the calling terminal's `herdr.space` and keeps one-shot roles
headless. `--window tab` requests a pane for any role, and `--window none`
suppresses it. A missing calling `herdr.space` makes `auto` headless and
refuses explicit `tab` with `desktop_space_unavailable` before any record, workspace, lease, or terminal is
created.

A long-lived run needs a program that stays alive between prompts, such as
interactive `pi` without `-p`. A one-shot program (`pi -p`, a script, a test
command) exits when its turn ends whatever the policy says, and the run then
follows the ordinary settle, acceptance, and reap chain. A round is one turn
of the long-lived program, begun by upstream input and ended when the
program's OSC 7501 status leaves `working` for `done` or `idle`.

At a round end the daemon captures the turn's terminal tail onto the run
record: the last 20 non-empty lines, each cut to 300 characters with control
characters removed. `torcho get <run_id>` shows the rounds as `rounds[]`
with `round`, `state`, `ended_ms`, `final_text`, and `delivered_ms`; the
record keeps the newest 32 rounds, dropping older turn tails like history;
`torcho wait <run_id>` started before the round end returns with
`ended: true` when the round is recorded, while the run state stays
`executing`. Acceptance commands do not run at a round end and no evidence
is recorded, so a round end is never `Verified`; acceptance keeps its
existing meaning at settle, when the program itself exits. A planner with
no acceptance commands therefore reports each round without ever showing
green evidence.

The captured final lines are back-propagated to the parent terminal recorded
at admission as a marked note, when that terminal can take notes:

```text
<hc>t5 planner-0123abcd round 1 ended (done). Final: Plan drafted in proposal.org.
...last lines...
Read: the terminal reader for t5</hc>
```

The back-propagation rides the ordinary parent-notes channel, so
`notes = false` in config suppresses the typing exactly as it suppresses
every other note the daemon adds; the round stays on the record with no
`delivered_ms` and remains readable through `torcho get` and `torcho wait`.
When the parent terminal has exited, the round likewise stays undelivered
on the record until a reader takes it from `torcho get`.

Between rounds the terminal and workspace stay live and retained: nothing is
reaped or closed at a round end. Upstream sends the next round through the
original live terminal with `torcho send <run_id> <text>`, using the next prompt
as its text. A reminder sent while the round is still executing uses the same
command. The reminder is mid-turn input and neither ends the current round
nor adds an entry to `rounds[]`. Read the live screen with `torcho read <run_id>`;
see "Observe and remind while a run is executing" in the supervision manual.
Upstream detaches the planner when its OpenSpec change is complete: `torcho graph
<change> <checkout>` shows every leaf in a terminal state (`done`,
`cancelled`, or `aborted`), or the change itself archived. Exit is then two
commands in order: `torcho kill <run_id>` ends the terminal, and
`torcho decide <run_id> abort --reason '<why>' --basis '<change state>'`
terminates the record from the killed park, releases the write lease through
the audited path, and deletes the role file. Reclaim policy governs only the
run record (`never` keeps it out of `torcho reap`), and the record and its
rounds remain as history. No policy or `torcho reap`/`torcho close` command
deletes the physical worktree or branch; after the change is complete the
coordinator runs `torcho workspace preflight <workspace_id> <target>` and then
`torcho workspace remove <workspace_id> <target>` once every preflight gate
holds (including untracked files).

```sh
torcho get <run_id>                 # rounds[] shows each ended turn
torcho send <run_id> 'Update the plan for the remaining tasks'
torcho kill <run_id>
torcho decide <run_id> abort --reason 'change complete' --basis 'graph shows all leaves done'
```

An ordered chain reuses the turn model: each step's prompt is sent once when
the terminal reports OSC 7501 status, its turn end marks that step verifying,
and its acceptance runs serially before the next step activates. A failed step
parks in `NeedsHuman`; `decide retry` clears and retries only that step. After
the final step verifies the run reports chain completion and retains its live
terminal until `torcho kill`. Only an observed exit plus complete step evidence
allows `Verified`; an incomplete chain parks on exit or kill and refuses reap,
close, and `--workspace` adoption. Restart recovery parks an executing
unfinished chain without replaying prompts or acceptance.

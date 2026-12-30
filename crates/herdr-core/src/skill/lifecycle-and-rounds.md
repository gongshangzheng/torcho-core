## Long-lived and one-shot runs details

Read this reference when running a long-lived planner across rounds, reading `rounds[]`, diagnosing round-end back-propagation or `notes = false`, choosing an interactive or one-shot program, or detaching after the change is complete.

Lifecycle defaults follow the work role stated at admission, not the
permission tier a role profile may lower. `planner`, `architect`, and
`coordinator` runs are long-lived by default: `never` reclaim with
`independent` survival. `architect` shares the planner tier and its default
permission ceiling, so it is long-lived with `planner`. Every other role
(`executor`, `reviewer`, `explorer`, `verifier`, `writer`, `researcher`)
is one-shot by default: `when_done` reclaim with `ephemeral_parent`
survival. Explicit `--survival` and `--reclaim-policy` flags override the
defaults for any role, for example a one-shot planner with
`--survival ephemeral_parent --reclaim-policy when_done`, or a long-lived
executor with `--survival independent --reclaim-policy never`. Use an
explicit override only when the task shape, not the role, decides the
lifetime. A read-only `researcher` child uses the one-shot defaults and reports
through its final trailing output, while a `planner` child is long-lived and
independent; both record the calling terminal as `parent_terminal`. Reclaim
policy governs only the run record: no policy deletes a physical worktree or
branch, and internal completion never runs `git worktree remove`.

Desktop visibility defaults to visible for all spawned Subagent roles under
`--window auto` (inheriting the calling terminal's `herdr.space`), independent
of lowered profile permissions or `--survival`/`--reclaim-policy` overrides.
`--window tab` requires a calling `herdr.space`, and `--window none` opts into
headless. A missing calling `herdr.space` makes `auto` start without a Desktop
pane and refuses explicit `tab` with `desktop_space_unavailable` before creating
records or terminals.

A long-lived run needs a program that stays alive between prompts, such as
interactive `pi` without `-p`. A one-shot program (`pi -p`, a script, a test
command) exits when its turn ends whatever the policy says, and the run then
follows the ordinary settle, acceptance, and reap chain. A round is one turn
of the long-lived program, begun by upstream input and ended when the
program's OSC 7501 status leaves `working` for `done`. A non-chain
`when_done` worker whose program stays live across a turn also records that
round and back-propagates it to `parent_terminal`; an interrupted turn that
returns to `idle` is not a round. The run still settles only at exit.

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

Entering verification requires the bound worktree to be clean under
`git status --porcelain`; otherwise the transition is refused with the dirty
paths. The entry records the full HEAD commit, while the parent note carries a
single-line header in the form `[VERIFY] <handle> · <short_hash> <subject> ·
Ready for independent verifier.` ahead of the round or exit message; a state
switch with no turn end sends that header alone. Signing verification requires
an independent verifier principal distinct from the driver, and the worktree
must remain clean after acceptance.

Between rounds the terminal and workspace stay live and retained: nothing is
reaped or closed at a round end. Upstream sends the next round through the
original live terminal with `torcho child send <child-handle> <text>`, using the next prompt
as its text. A reminder sent while the round is still executing uses the same
command. The reminder is mid-turn input and neither ends the current round
nor adds an entry to `rounds[]`. Read the live screen with `torcho read <run_id>`;
see "Observe and remind while a run is executing" in the supervision manual.
Upstream detaches the planner when its tspec change is complete and every leaf
is in a terminal state (`done`, `cancelled`, or `aborted`), or the change itself
archived. Exit is then two
commands in order: `torcho run cancel <run_id>` ends the terminal, and
`torcho decision answer --node <run_id> --slug <option>` (after
`torcho decision start --node <run_id> --tree <tree_id> --owner human:<id>`) terminates the record from the killed park, releases the write lease through
the audited path, and deletes the role file. Reclaim policy governs only the
run record (`never` keeps it out of automatic reclaim), and the record and its
rounds remain as history. No policy or internal completion
deletes the physical worktree or branch; after the change is complete the
coordinator runs `torcho workspace preflight <workspace_id> <target>` and then
`torcho workspace remove <workspace_id> <target>` once every preflight gate
holds (including untracked files).

```sh
torcho get <run_id>                 # rounds[] shows each ended turn
torcho child send <child-handle> 'Update the plan for the remaining tasks'
torcho run cancel <run_id>
torcho decision answer --node <run_id> --slug change_complete
```

An ordered chain reuses the turn model: each step's prompt is sent once when
the terminal reports OSC 7501 status, its turn end marks that step verifying,
and its acceptance runs serially before the next step activates. A failed step
parks in `Waiting(needs_authority)`; `torcho decision answer --slug retry_step` clears and retries only that step. After
the final step verifies the run reports chain completion and retains its live
terminal until `torcho run cancel`. Only an observed exit plus complete step evidence
allows `Verified`; an incomplete chain parks on exit or kill and refuses reap,
close, and `--workspace` adoption. Restart recovery parks an executing
unfinished chain without replaying prompts or acceptance.

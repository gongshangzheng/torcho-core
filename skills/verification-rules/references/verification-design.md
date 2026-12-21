# Designing acceptance that is not a formality

Read this when planning checks for a change or judging whether a verification plan proves anything.

## Make each check falsifiable

- State the observation that proves the behavior and the failure it would show. If reverting the change or breaking the behavior would still pass the check, the check is not evidence.
- Prefer public behavior at the boundary: observable output, persisted state, side effects, or user-visible result. Do not assert a private helper or a value the test itself just constructed.
- Avoid checks that reproduce the implementation: mocks that return the implementation's own answer, snapshots refreshed to match the new output, and assertions that only prove a wrapper forwards a call.
- Cover at least one negative case per contract: invalid input, unauthorized action, missing resource, boundary value, or repeated action. A plan with only the happy path is incomplete.

## Boundary-specific checks

- Whitelists and policy gates: plan one allowed positive case and one negative case that is rejected directly without an interactive prompt. A prompt on the negative case means the boundary is wrong.
- Deletions and retirements: scan every layer that can still carry the old path or name: source, tests, docs, configuration, schema, scripts, distribution artifacts, generated outputs, and cross-references. Name each layer in the plan or state why it does not exist.
- Installers and upgrades: cover fresh install, upgrade over an existing install, and leftovers from unmanaged or older files. Verify that replaced files are removed or updated and user-owned files are preserved.
- Cross-repository or cross-component contracts: when a contract changes, verify both the producer and the consumer against the same version, shape, error codes, and behavior. One side's unit test does not prove the other side still works.
- State and lifecycle changes: check the transition, the rejection of invalid transitions, persistence across restart, and cleanup after failure or completion.

## Evidence and gaps

- Name the concrete observation that will be recorded as evidence and what a failure looks like.
- A passing command, a clean status, or a reviewed diff is not acceptance evidence by itself; it must be tied to the behavior it demonstrates.
- State scenarios or boundaries that are intentionally out of scope and why. Do not leave them implicit.

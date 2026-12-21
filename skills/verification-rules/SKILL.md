---
name: verification-rules
description: "Planner rules for semantic acceptance that machine gates cannot decide: designing checks that can fail for the right reason, when real runtime or end-to-end probes are required, citing spec scenarios without restating them, and routing high-risk changes to independent review."
---

# Verification rules

Machine gates decide whether commands, schemas, and state machines pass. This skill covers only what they cannot: whether the planned acceptance actually proves the behavior.

## Core rules

- Every check must be able to fail for the intended reason. Reject checks that pass regardless of the change, mirror the implementation, or hide failures.
- Verify at the boundary that carries the risk. Unit tests alone do not prove runtime behavior.
- Cite the spec scenario by path and heading; do not restate its prose in the plan.
- High-risk changes need independent review as a separate planned step.
- Report observed facts: what was checked, what was not covered, and what remains uncertain.

## Route on demand

- Non-formal check design: negative cases, whitelists, layered deletion coverage, installer leftovers, cross-repo contracts -> `references/verification-design.md`
- When a unit test is not enough and how to run a real or isolated probe -> `references/runtime-probes.md`
- Spec scenario references and independent review for high-risk changes -> `references/spec-and-review.md`

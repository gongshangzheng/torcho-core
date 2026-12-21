# Spec references and independent review

Read this when mapping acceptance to spec scenarios or deciding review depth.

## Reference spec scenarios without restating them

- Cite the spec by path and requirement or scenario heading, for example the scenario heading under the change's `spec.org` or the baseline spec. The spec is the single source of truth; do not paste or paraphrase its prose into the task plan.
- State only the observable result that will show the cited scenario holds. Keep the mapping from acceptance step to scenario heading explicit.
- If a scenario is missing, ambiguous, or contradicts the change, surface it as a planning gap or spec change instead of inventing acceptance criteria.
- Mark scenarios that are intentionally out of scope and give the reason.

## High-risk changes need independent review

Treat a change as high-risk when its blast radius includes authorization or permissions, data loss or migration, worktree or lease state, state-machine transitions, installer or release behavior, cross-repository contracts, platform boundaries, destructive deletion, or UI/WebView isolation.

- Plan an independent review as its own step, separate from implementation and authoring. The reviewer reads the change, the cited spec scenarios, and the recorded evidence, then reports blocking findings with file and line references.
- Review must state what was inspected and what remains uncovered. Unresolved high-risk findings block acceptance; they are not notes to carry forward.
- Ordinary changes still need observable evidence; a second reader is optional when risk is low.

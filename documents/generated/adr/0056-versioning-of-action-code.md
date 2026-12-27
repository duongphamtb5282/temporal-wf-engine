# ADR 0056: Versioning of action code

**Tags:** versions, actions, audit

Status: Accepted by the user on 2026-12-26. Date: 2026-12-26. Mode: Fast path. Trade-offs: TO-123, TO-124. Extends ADR 0055.

## Context

Flow versions, predefined steps, sub-workflows and evaluation behaviour are all fixed when a run starts. Action code is not. If the calculation inside `pricing.quote` changes, every open run uses the new code after the deploy, while the audit still names the same flow version.

## Decision

1. An action whose meaning, input model or output model changes gets a new name, such as `pricing.quote.v2`. Flows move to it by publishing a new version. Only fixes that keep the meaning may change an action in place.
2. A committed file, `actions.lock`, lists each action with a hash of its models and of its function's source. CI fails when a model hash changes under the same name. When only the source hash changes, the author must update the file, and the reviewer confirms that the meaning is the same.
3. An old action stays in the code until no active version, pinned sub-workflow or open run needs it. `manage.py rule_engine_action_usage <name>` reports this. Removing it means archived versions that use it can no longer be restored: AD-36 refuses them.
4. Every worker has a build id, `RULE_ENGINE_BUILD_ID`, set to the image digest or commit. Each effect step records the build that performed it: in the step row on Postgres, and in the receipt and activity result on Temporal. The sealed trail keeps the list of builds and which step used which.
5. Workflow code never reads the build id, because it would differ on replay. `compute` and `decision` steps are covered by the flow version and `semantics_version`.

## Alternatives

- **Freeze action code per run with Worker Versioning.** Old workers would have to run for up to 30 days per release (ADR 0050).
- **A version number as a separate field on the step.** Clearer to query, but it changes the definition format and registry for the same result.
- **Rely on review alone.** A changed calculation looks like any other code change.

## Consequences

- Two versions of an action can exist side by side for up to 30 days, plus undo time.
- The source hash covers the action's own function, not the helpers it calls. Review must catch those.
- Business calculations are better kept in formulas, which are versioned and approved. Actions should load and save data.

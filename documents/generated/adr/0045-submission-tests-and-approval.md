# ADR 0045: Submission, tests and approval

**Tags:** lifecycle, approval, testing, security

Status: Accepted by the user on 2026-12-26. Date: 2026-12-26. Mode: Fast path. Trade-offs: TO-90 to TO-92, TO-104.

## Context

Today anyone with `rule_engine.author` can publish alone. Authoring is opening to non-engineers, and the user chose that a second person must approve.

## Decision

1. States: `DRAFT`, `SUBMITTED`, `PUBLISHED`, `ARCHIVED`. A rejected submission returns to `DRAFT` with a reason.
2. Submission expands predefined steps, pins sub-workflows, validates, runs the tests, and freezes the result with its hash. Any later edit cancels the submission.
3. The approver needs `rule_engine.approve` and must not have submitted or edited the draft.
4. The approver sees the difference from the live version on the graph, contract changes, predefined steps with their risk, connectors and permissions used, triggers, and test results.
5. The rule is enforced in the service function, under a lock on the flow. `start_run` and a database constraint also refuse an unapproved version, because the admin site can edit `active_version` today. The existing `publish/` endpoint then requires an approved submission.
6. Test cases mock every step that has an effect and run on the pure semantics core. At least one is required.
7. Predefined steps, triggers, event sources, connectors and changes to `run_permission` have their own versions and the same approval. A connector is included because changing its address changes what approved flows do.
8. One person can disable or re-enable a flow, restore a version that was approved before, or rotate a secret. All are audited.
9. A Git flow is submitted by the deployment identity with the commit id. The authors of its commits count as editors, so they cannot approve it. A merged review counts as the second person only if the host turns on `TRUST_GIT_REVIEW`; it is off by default.

## Alternatives

- **Approve only risky flows.** Faster, but the user chose approval for all, and a condition alone can change a price or a refusal.
- **Let authors publish directly.** No separation of duties.
- **Approve in an external ticket.** The approval would not be tied to the exact version.

## Consequences

- This changes `publish/` for existing hosts. `REQUIRE_APPROVAL` can be turned off, and an audit record then says so.
- A team with one approver stops when that person is away. Each scope needs at least two.

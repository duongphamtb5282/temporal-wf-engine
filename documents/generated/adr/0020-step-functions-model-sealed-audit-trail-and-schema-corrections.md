# Step Functions model, sealed audit trail, schema corrections

**Tags:** flows, rule engine, audit, storage, portability

Status: Proposed. Mode: Fast path. Refines ADR 0019: decision 5 (where step results are stored) is replaced; the rest of 0019 stands. Nothing here is built. The spike behind the numbers is `../architecture/audit-storage-spike.sql`; the full review is `../architecture/rule-engine-evaluation-and-db-review.md`.

You said a rule includes workflow and condition, like AWS Step Functions, and asked for a generic engine, a better audit design and a review of the database design. The review found real problems, listed below with evidence.

## Decision

1. **A rule is a state machine, with a type.** The step vocabulary already maps to Step Functions (Task, Choice, Parallel, Map, Wait, Pass, Succeed and Fail). A rule gets an immutable `execution_type`, as Step Functions does:
   - `STANDARD`: durable, each step claimed once, may wait for days or for a signal. This is what the engine does today.
   - `EXPRESS`: runs in memory inside one request, at most the synchronous time cap, no waits, no signals, no detached steps, no retry delays (the engine must not sleep). It writes no per-step rows. A use case that needs an answer in the request binds only `EXPRESS` rules.
2. **Audit is one sealed record per finished execution.** When an execution reaches a terminal state, the same transaction inserts one `FlowAudit` row: summary columns that can be searched, plus a packed binary `trail` of its steps (fixed-size events that refer to steps by their index in the version). Two timing tiers follow.
   - Hot tables (`FlowRun`, `FlowBranchRun`, `FlowStepRun`) keep operational detail for `MAX_DEADLINE + 5 days` and are dropped by partition.
   - `FlowAudit` is partitioned monthly by finish time, immutable once the month ends, kept for the audit period (default 7 years), then exported as compressed files with a manifest and dropped.
   - Tamper evidence comes from hourly anchors: one `AuditAnchor` row per scope and hour holds the count and a root hash of that hour's records and the previous anchor's root. There is no per-record chain, so inserts never serialize.
   - The trail contains no facts, only step, status, code and timing. Sampled step results live in a separate short-retention table with one row per execution.
   - An `EXPRESS` execution writes only its audit record, at a log level of `ALL`, `ERROR` or `OFF`.
3. **Correct the schema before adding features.** Migration 0003 fixes the problems found in the review: the full version row and parsed definition are loaded on every claim, ten indexes on `FlowRun` of which several are redundant or mostly empty, a missing index for the run list, random UUID keys, no database-level state checks. The list is in section 3 of the review.
4. **Two ways to deploy, one API.** Embedded in a Django host (actions run in-process) or as a standalone service (any language calls the HTTP API; integrations are `request` steps, and a callback is a signal). The HTTP contract is published as OpenAPI. This is what lets the NestJS health-care project and a Django e-commerce project share one engine.
5. **Close the gaps a generic rule needs.** In priority order: list and nested access in expressions (a basket total needs a sum); error details visible to `on_error` handlers; version aliases with traffic weights; redrive from the failed step; a dry run with mocked integrations; encryption of sensitive saved values; exact decimal strings for money.

## Alternatives

Keep one row per step and partition it. Simple, and measured at 2,086 bytes per execution, 8.4 times the packed trail.

Store the trail as readable JSON. Measured at 863 bytes compact and 1,410 verbose; readable in SQL and three to five times larger.

A per-record hash chain gives the strongest evidence and makes every insert wait for the previous one.

Ship the trail to an external store (ClickHouse, object storage) through the event sink. Cheapest at very large volume and adds infrastructure; kept as the path when volume passes about 5 million executions a day.

Run Express rules through the existing durable runner. No new code, and every step still costs a row write and a transaction.

## Consequences

The trail is binary, so a decoder in the library is the only reader; the API returns JSON and the format carries a version number. Searching inside a trail is not possible; every searchable fact is a summary column.

Express rules lose waits and long retries by design. A flow that needs them is `STANDARD`, and the type cannot be changed later.

Anchors can be verified but not repaired; they prove that records changed, not what they were.

The hot tables are partitioned, which needs raw SQL and a maintenance command, as in ADR 0019.

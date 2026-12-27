# ADR 0059: Align the Temporal runtime with organisation ADR 0084

**Tags:** temporal, runtime, gateway, versioning, scope

Status: Points 1 to 5 were decided by the user on 2026-12-27, in answer to five questions. Points under "Still open" are not decided. Date: 2026-12-27. Source: organisation ADR 0084, "Workflow runtime for multi-step business workflows" (`architecture/docs/adr/0084-workflow-runtime-for-multi-step-business-workflows.mdx`, status Proposed, 2026-12-23). Replaces decision 9 of ADR 0050 and the part of AD-13 that rejects Worker Versioning. Keeps ADR 0058.

## Context

The user asked on 2026-12-27 that this repository serve Temporal only, as a complete solution that uses Temporal behind a wrapper, and named ADR 0084 as the reference. ADR 0084 chooses self-hosted Temporal behind a **Workflow Gateway** service and a **Workflow SDK** in Python and npm. It reads starts and signals from the Kafka outbox, pins the interpreter workflow with Worker Versioning, records every step attempt, and runs a codec server for engineers.

This repository already implements a wrapper of its own (ADRs 0039 to 0058, the spine `temporal-runtime-spine`): an in-process runtime port, rows written before Temporal is called, a sweeper, receipts, and a sealed trail. The gap analysis (`architecture/temporal-adr-0084-gap-analysis.md`) compares the two point by point.

## Decision

1. **The way there.** The two designs are reconciled first, then the plan continues: TMP-05 (interpreter workflow) next, and the Postgres runner is removed in TMP-12 as ADR 0058 planned. Nothing is removed before Temporal can run every flow.
2. **The wrapper stays in the process, and a gateway can be cut out later.** The runtime port (AD-1, AD-39) stays inside the Django app. The REST surface that ADR 0084 gives the gateway (run status, cancel, signal, run lists filtered by organisation with a capped page size, audit) is served by `flow_api`, so a separate Gateway service can take it over later without changing its callers. Services and the Angular app never call Temporal directly.
3. **Starts and signals are rows first; Kafka is one more trigger.** AD-4 stays: the row commits, Temporal is called after the commit, and the sweeper re-sends what was not acknowledged. Kafka outbox events of other services start runs and send signals through the same service calls, as ADR 0046 describes. Both give what ADR 0084 requires: an outage delays runs and fails no request, and a repeated start or a late approval creates no second run.
4. **Worker Versioning, Pinned.** `FlowRunWorkflow` is a Pinned workflow: a run stays on the worker deployment version on which it started, and moves to new code only when it continues as new. Old worker versions keep running until their runs have finished, including undo. Replay checks stay as a gate in CI and in verify mode (AD-13). `workflow.patched()` is still allowed for a fix that must reach runs already in flight. The pinned server 1.32.4 supports it; ADR 0084 needs 1.29.1 or later.

5. **The workflow records every attempt; there are no attempt rows.** AD-7 stays. The workflow records each business attempt of a step, including one whose worker was lost and that `resolve_step` settled (`RUN_ABANDONED` or `REQUEST_OUTCOME_UNKNOWN`). They show in `run_state` while the run is open and in the sealed trail when it ends. Temporal's own retries after a lost worker, at most 6 (AD-6), show as that one attempt; how many there were is in Temporal's history.

## Still open

Each needs a decision by the user before the task that depends on it:

- **Workflow id and search attribute** (ADR 0084 Tenancy): an id that starts with the organisation, and the organisation as a search attribute. Today the id is `run:<run id>` (AD-4) and search attributes hold run id, scope, flow and cluster (AD-11).
- **Codec server** behind Pomerium, for engineers to read payloads in the Temporal UI. AD-12 says none is deployed.
- **Workers in other languages** (Node), with a written codec spec and shared test vectors, and an npm SDK.

## Alternatives

- **Re-architect around ADR 0084 first.** A new spine with a separate gateway service and SDKs before more code. Not chosen: the port, rows, receipts, codec and activities that exist already give the same guarantees.
- **A separate Gateway service now.** A new deployable and API contract. Not chosen for now; point 2 keeps that door open.
- **Kafka as the only way in.** Not chosen: it would replace the start path built in TMP-01 and add a broker to every test.
- **Patching and replay only (the former AD-13).** Not chosen: the user prefers ADR 0084's Pinned workflows.
- **Activities write a start and an end row for every try**, as ADR 0084 says. Not chosen: two writes per attempt on the engine database, against the sealed trail of AD-7, and a cleanup job.

## Consequences

- Each release keeps its worker deployment running while it has open runs, up to the longest deadline of 30 days plus undo. The worker command (TMP-07) takes a deployment name and a build id, and deployment must not stop a version that still has runs.
- Worker Versioning needs its own task: TMP-15 in `tasks/temporal-plan.md`.
- The REST surface is checked against ADR 0084 in TMP-13, and the Kafka trigger is built in TMP-14.
- ADR 0084 is still Proposed. If the ARB changes it, this record is revisited.

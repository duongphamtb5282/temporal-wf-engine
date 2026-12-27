# Gap analysis: this repository against organisation ADR 0084

Date: 2026-12-27. Compares organisation ADR 0084 (Proposed, 2026-12-23) with the approved design of this repository (spine `temporal-runtime-spine`, ADRs 0039 to 0058) and with the code as of today. Decisions taken from it: [ADR 0059](../adr/0059-align-with-adr-0084-workflow-runtime.md).

Status words: **same** (both say it, and the code has it or a task builds it), **decided** (they differed; ADR 0059 settles it), **open** (they differ and nobody has decided), **planned** (agreed, not built yet).

## Components

| ADR 0084 says | This repository | Status |
| --- | --- | --- |
| Temporal, self-hosted, behind a `WorkflowRuntime` port; services and the UI never call Temporal | Runtime port `flow_core/execution/runtime.py`; only `flow_temporal/client.py` connects; an import check proves it (AD-39) | same |
| A Workflow Gateway service is the only one that starts, signals, queries and cancels | The port is in the Django process; `flow_api` serves runs, cancel, signals and lists | decided (ADR 0059, 2) |
| The gateway reads starts and signals from Kafka, keyed by workflow id | Row first, Temporal after commit, sweeper re-sends (AD-4, built in TMP-01); Kafka triggers designed in ADR 0046 | decided (ADR 0059, 3); Kafka trigger is TMP-14 |
| The gateway checks permissions per organisation and writes audit records | Scope and permission checks in `flow_api`; sealed trail, change history and anchors (ADR 0048) | same |
| Run lists are paginated, filtered by organisation, with a capped page size | `runs/` is filtered by scope, pages with a keyset cursor, at most 50 a page (`RUN_LIST_LIMIT`) | same |
| A step catalog: name, task queue, input schema, timeouts, retries | The action registry and `actions.lock` (types and timeouts), the `catalog/` endpoint, connectors | same for Python steps; task queues per step are open with other languages |
| A Workflow SDK in Python and npm, with the same API | The engine is a Django app; no npm SDK | open |
| Worker part of the SDK wraps codec, tracing, logging | `flow_temporal/codec.py`, trace ids from ADR 0022, JSON logs without values | same; the worker itself is TMP-07 |

## Encryption and tenancy

| ADR 0084 says | This repository | Status |
| --- | --- | --- |
| Inputs, results and error messages encrypted before Temporal | Compress, then AES-256-GCM, failures encrypted too (AD-11, TMP-03) | same |
| A written codec spec with shared test vectors, for Python and Node | One Python implementation and its tests | open (only needed for other languages) |
| A codec server behind Pomerium for engineers | None (AD-12) | open |
| mTLS and the JWT authorizer switched on | TLS options in `flow_temporal/conf.py`; authorizer is an operations task for `/infra` | same; server side is `/infra` |
| One namespace per environment, shared by all organisations | One cluster per cell, namespace in the options (AD-2) | same |
| Workflow id starts with the organisation id; organisation as a search attribute | Id `run:<run id>`; search attributes hold run id, scope, flow, cluster | open |
| Fairness between organisations only after the spike proves it | The scope is meant as the fairness key (AD-15); not built until the worker (TMP-07) | planned, to be proved on the pinned server |

## Design rules of ADR 0084

| Rule | This repository | Status |
| --- | --- | --- |
| An outage delays runs; a duplicate start or a late approval never makes a second run | Rows first, `USE_EXISTING` and `REJECT_DUPLICATE`, signals deduplicated by row id, `check_wait` lets an approval saved in time win (AD-4, AD-35) | same |
| A repeat is harmless; every step has an idempotency key | `run:branch:step` keys, receipts for effects and requests (AD-5, AD-35, TMP-04) | same |
| A step whose target cannot detect a repeat is a point of no return, at most one per workflow | `no_return` with `confirm`, only on the main path (AD-33); "at most one" is not enforced | open: whether to limit it to one |
| Until the point of no return, failure or cancel undoes every started step; after it, cancel is refused and the rest retries | AD-9 and AD-33, built in the core for both runtimes; workflow side is TMP-05 | planned (TMP-05) |
| Events tell only what is final | Publish steps go through the outbox; nothing stops an author from publishing before an undoable step | open: a check at submission is possible |
| Every step attempt is recorded, start and end, also when cut off | The workflow records every business attempt, also one settled by `resolve_step`, in `run_state` and the sealed trail; Temporal's own retries after a lost worker count as that attempt | decided (ADR 0059, 5); built in TMP-05 |
| Permissions are ours; each service starts only its own use cases | Per-scope permissions and run permission per flow; "a service only its own use cases" is not modelled | open, with TMP-14 |
| A release does not break runs in flight; interpreter Pinned with Worker Versioning | Was: patching and replay only | decided (ADR 0059, 4); TMP-15 |
| A rule change applies to new runs only; the run records the versions it uses | The version and `semantics_version` are frozen in the run and in the workflow input (AD-3, AD-13) | same for flow versions; rule programs of another engine are not used here |

## What "Temporal only" still needs in this repository

| Task | What | Blocks the removal of `flow_legacy`? |
| --- | --- | --- |
| TMP-05 | Interpreter workflow | yes |
| TMP-06 | Sweeper, reconciler, outages | yes |
| TMP-07 | Worker command (with TMP-15) | yes |
| TMP-08 | The same results on both runtimes | yes |
| TMP-09 | History and replay corpus | no |
| TMP-10 | Run graph | no |
| TMP-11 | Immediate flows on Temporal | yes |
| TMP-12 | Remove the Postgres runner (`flow_legacy`) | is the removal |
| TMP-13 | REST surface checked against ADR 0084: status, cancel, signal and lists exist; what is left is a contract test per endpoint and the run graph of TMP-10 | no |
| TMP-14 | Kafka triggers into start and signal (ADR 0046) | no |
| TMP-15 | Worker Versioning, Pinned | no, but must be in place before the first production release |

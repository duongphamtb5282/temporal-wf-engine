# Plan: core engine, phases P0 and P1

Status: Approved by the user on 2026-12-26, including the rule in T02. Test cases: [test-cases.md](../qa/test-cases.md). Design: approved by the user on 2026-12-26.

Readers: the engineer who builds it (`/developer`), and `/qa`. Sources: [reliability-guarantees.md](../architecture/reliability-guarantees.md), [workflow-platform.md](../architecture/workflow-platform.md) section 12, the two spines (AD-1 to AD-38) and ADRs 0039 to 0056.

## 1. Goal

Make today's Postgres engine safe to build on: failed runs are undone correctly, every run and change can be audited, nobody publishes alone, and rules can change without downtime. No Temporal cluster, Kafka or new infrastructure is needed.

**38 tasks in 7 phases:** 15 small and 23 medium. 2 are critical risk and 24 high, so 26 stop for your approval before their commit.

## 2. Starting point

- Engine 0.1.0 at commit `078d3af`: all 152 tests pass on Postgres 16. Two lint findings (UP042). There is no CI configuration.
- No complexity scorecard exists. Sizes are estimates from reading the code.
- Defects this plan fixes: requests that timed out are never undone (T11), an action whose `save` fails stays in the database and is never undone (T09), an unsafe request can be sent twice after a worker dies (T10), and any signed-in caller in a scope can read any run in it (T02).

## 3. Not in this plan

| Left out | Comes in |
| --- | --- |
| Predefined steps, test cases with mocks, Git-managed flows, new formula functions | P2 |
| Run graph, metrics, trace exporter | P3 |
| Sub-workflow | P4 |
| Kafka, CDC, outbox sources | P5 |
| Temporal runtime, `check_wait`, deadline extension | P6 |
| Console screens for submit, approve and audit | Separate plan. The console is not in this repository |
| Deleting finished runs after 7 days | With the Temporal runtime, when volume needs it |

**Effect on submission:** the design requires at least one passing test case before submission. Test cases arrive in P2, so until then submission does not ask for them.

## 4. Order

```mermaid
flowchart TB
  P1["Phase 1: Safety net<br/>T01–T03"]
  P2["Phase 2: Semantics core<br/>T04–T07"]
  P3["Phase 3: Safe undo<br/>T08–T15"]
  P4["Phase 4: Sealed audit trail<br/>T16–T18"]
  P5["Phase 5: Change history and approval<br/>T19–T28"]
  P6["Phase 6: One run at a time per record<br/>T29–T32"]
  P7["Phase 7: Changing rules safely<br/>T33–T38"]
  P1 --> P2
  P2 --> P3
  P3 --> P4
  P4 --> P5
  P5 --> P6
  P6 --> P7
```

Tasks inside a phase run in the order listed. With two developers, phases 3 and 4 can overlap after T08, and phase 6 can run beside phase 5 after T19. Migrations must be merged one at a time.

## 5. Choices made while planning

| Choice | Reason |
| --- | --- |
| Conformance tests come before the refactor | They prove that moving code changes nothing |
| `semantics_version` is stored on the flow version and copied to the run | The design says published versions keep the old undo behaviour, so the run alone cannot decide |
| One function ends a run (T08) | Four places write a final status today. The trail, the concurrency key and replacement all need one |
| Existing versions get an approval record before approval is enforced (T21) | Otherwise every live flow would stop starting |
| Worker capabilities are refreshed by the readiness check, per instance | Avoids background threads in web processes. `[ASSUMPTION]`: hosts call it from their probe |
| Who may read a run (T02) | The finding names the gap, not the rule. The starter, authors and operators is the narrowest set that keeps current uses. Confirmed by the user |

## 6. Tasks

Every task follows red, green, refactor, and ends with `scripts/check.sh` passing. Paths are inside `rule_engine/` unless they start with `tests/` or `scripts/`.

### Phase 1: Safety net

Close the open security finding and pin today's behaviour with tests before anything moves.

#### T01: One command runs every check

- **Depends on:** nothing
- **Size:** S
- risk: low
- **Files:** `scripts/check.sh`, `errors.py`, `README.md`
- **Done when:**
  - [ ] T01-AC1: One command starts the test database if needed, then runs lint, a missing-migration check and all tests, and fails if any part fails.
  - [ ] T01-AC2: The two current lint findings (UP042) are resolved without changing how the enums print or compare.
- **Check:** Run it on a clean checkout; break one test and see it fail.

#### T02: Reading a run needs permission (finding M-02)

- **Depends on:** T01
- **Size:** S
- risk: high
- **Rules:** ADR 0042
- **Files:** `views.py`, `tests/test_security_and_api.py`
- **Done when:**
  - [x] T02-AC1: A run is readable by the caller who started it, and by anyone in its scope with `rule_engine.author` or `rule_engine.operate`.
  - [x] T02-AC2: Everyone else gets no run data: 401 if not signed in, 403 without permission in the same scope, 404 from another scope. Exception accepted by the user on 2026-12-26: a caller with the `send_permission` of a signal is told that the run has finished when the signal comes too late. A step without `send_permission` permits everyone in the scope.
- **Check:** Parametrised test over every client type, checking the response body as well as the code.

#### T03: Conformance suite describes today's engine

- **Depends on:** T01
- **Size:** M
- risk: low
- **Rules:** AD-14
- **Files:** `tests/conformance/`
- **Done when:**
  - [x] T03-AC1: Each scenario compares status, outcome, output, error code, step order, undo order, events and spans.
  - [x] T03-AC2: Scenarios cover every step type, every join policy, retry, cancel, deadline, signal, timeout and undo.
  - [x] T03-AC3: The suite takes a list of runtimes; the list holds only `postgres`.
- **Check:** Passes with no change to `rule_engine/`. Reverse the undo order by hand and see it fail.

**Checkpoint:** All checks pass with one command. The conformance suite passes on unchanged engine code.

### Phase 2: Semantics core

Separate what a flow means from how it is run, so both runtimes share it later.

#### T04: Step evaluation moves to a pure package

- **Depends on:** T03
- **Size:** M
- risk: medium
- **Rules:** AD-3
- **Files:** `semantics/`, `engine/runner.py`, `conditions.py`, `expressions.py`, `paths.py`
- **Done when:**
  - [ ] T04-AC1: `compute`, `decision`, error routing and `save` are evaluated in `rule_engine/semantics/`, and the runner calls them.
  - [ ] T04-AC2: A test fails if anything under `semantics/` imports Django, settings, the clock or `random`, directly or through another module.
  - [ ] T04-AC3: Existing import paths keep working.
- **Check:** Conformance and all existing tests unchanged and passing.

#### T05: Retry and join decisions become pure

- **Depends on:** T04
- **Size:** M
- risk: medium
- **Rules:** AD-3, AD-17
- **Files:** `semantics/`, `http/retry.py`, `engine/fanout.py`
- **Done when:**
  - [ ] T05-AC1: Retry decisions take limits, time and the random source as arguments.
  - [ ] T05-AC2: The join decision is a function of the policy and the branch counts.
- **Check:** Table tests for each policy; conformance passing.

#### T06: Runs carry a semantics version

- **Depends on:** T05
- **Size:** M
- risk: high
- **Rules:** AD-13
- **Files:** `models.py`, migration, `engine/service.py`, `semantics/`
- **Done when:**
  - [ ] T06-AC1: A version stores `semantics_version` when it is published, and a run copies it at start.
  - [ ] T06-AC2: All existing versions and runs get 1, which means today's behaviour. New versions get 2 once task T09 needs it.
  - [ ] T06-AC3: The migration adds defaulted columns only and does not rewrite the tables.
- **Check:** Migrate a database with open runs; they finish as before.

#### T07: The core runs in Temporal's sandbox

- **Depends on:** T05
- **Size:** S
- risk: low
- **Rules:** AD-3
- **Files:** `tests/`, `pyproject.toml` (dev extra)
- **Done when:**
  - [ ] T07-AC1: A test loads and runs `semantics/` inside the Python SDK's workflow sandbox, without a server.
  - [ ] T07-AC2: `temporalio` is a development dependency only, and nothing in `rule_engine/` imports it, directly or through another module (AD-39).
- **Check:** The test passes; installing the package without extras does not install `temporalio`.

**Checkpoint:** Conformance results are identical before and after. The core imports no Django.

### Phase 3: Safe undo

Fix the two undo defects found in the current engine, then add the author controls. New behaviour applies to semantics version 2.

#### T08: One function ends a run

- **Depends on:** T06
- **Size:** M
- risk: medium
- **Rules:** AD-5, AD-34
- **Files:** `engine/finalize.py`, `engine/runner.py`
- **Done when:**
  - [ ] T08-AC1: Success, failure, undone and undo-failed all end through one function, in one transaction, with the run row locked.
  - [ ] T08-AC2: Events and spans are the same as before, once per run.
- **Check:** Conformance passing; search shows no other code writes a terminal status.

#### T09: A failed save rolls the action back

- **Depends on:** T08
- **Size:** S
- risk: medium
- **Rules:** AD-33
- **Files:** `engine/runner.py`, `semantics/`
- **Done when:**
  - [ ] T09-AC1: On version 2, an action whose `save` path is missing leaves no change in the database, and the step fails.
  - [ ] T09-AC2: On version 1, behaviour is unchanged.
- **Check:** Test with an action that writes a row, on both versions.

#### T10: Requests are written down before they are sent

- **Depends on:** T08
- **Size:** M
- risk: high
- **Rules:** AD-35, ADR 0054
- **Files:** `models.py`, migration, `engine/runner.py`, `http/request_step.py`
- **Done when:**
  - [ ] T10-AC1: On version 2, every request except GET, HEAD and OPTIONS commits `SENT` before sending and `DONE` with the saved values after the answer.
  - [ ] T10-AC2: After a worker dies between the two, an unsafe request is not sent again and an idempotent one is.
  - [ ] T10-AC3: A worker that has lost its claim can neither send nor overwrite the receipt.
- **Check:** Kill the worker at each point; count the calls the fake service received.

#### T11: Uncertain requests are undone

- **Depends on:** T10
- **Size:** M
- risk: high
- **Rules:** AD-33, ADR 0052
- **Files:** `semantics/`, `engine/runner.py`
- **Done when:**
  - [ ] T11-AC1: A request counts as certainly failed only if every attempt was not sent or was refused with a 4xx other than 408.
  - [ ] T11-AC2: Undo includes uncertain requests, in reverse order with succeeded steps.
  - [ ] T11-AC3: Every receipt still `SENT` becomes `UNKNOWN` before undo starts, also after cancel, deadline or a revoked user.
- **Check:** Tests: charge times out, answers 500, answers without the expected field, worker dies and the run is cancelled.

#### T12: `confirm` settles an uncertain request

- **Depends on:** T11
- **Size:** M
- risk: high
- **Rules:** ADR 0052
- **Files:** `schema/definition.py`, `schema/validate.py`, `engine/runner.py`
- **Done when:**
  - [ ] T12-AC1: If `confirm` finds the result, the step succeeds with its saved values.
  - [ ] T12-AC2: It is asked again before an uncertain step is undone. If the service says the result does not exist and the undo needs a saved value, that undo is skipped.
  - [ ] T12-AC3: Validation requires `confirm` when `compensate` uses a value the same step saves.
- **Check:** Tests with the service answering yes, no, and not at all.

#### T13: Undo keeps trying for 24 hours

- **Depends on:** T11
- **Size:** S
- risk: medium
- **Rules:** ADR 0052
- **Files:** `semantics/`, `engine/runner.py`, `conf.py`
- **Done when:**
  - [ ] T13-AC1: On version 2, an undo step retries for up to 24 hours while the service is unavailable, at most 5 minutes apart.
  - [ ] T13-AC2: A definite refusal ends the run `COMPENSATION_FAILED` at once, and the run is marked `needs_attention`.
- **Check:** Move the test clock; no real waiting.

#### T14: Point of no return

- **Depends on:** T12, T13
- **Size:** M
- risk: high
- **Rules:** AD-33
- **Files:** `schema/`, `engine/runner.py`, `engine/service.py`, migration
- **Done when:**
  - [ ] T14-AC1: After a `no_return` step succeeds, or is left uncertain, a failure undoes nothing and marks the run `needs_attention`.
  - [ ] T14-AC2: Cancel is then refused with 409 and changes nothing.
  - [ ] T14-AC3: Validation allows it only on the main path, requires `confirm` on such a request, and requires later requests to be safe to repeat.
- **Check:** Tests for failure before, at and after the step.

#### T15: Authors declare how each effect is undone

- **Depends on:** T14
- **Size:** S
- risk: medium
- **Rules:** ADR 0052
- **Files:** `schema/definition.py`, `schema/validate.py`
- **Done when:**
  - [ ] T15-AC1: Publishing a new version fails unless each action, request that changes something, and `publish` step has `compensate`, `no_return`, or `undo: "none"` with a reason.
  - [ ] T15-AC2: The error names the step. Versions already published are not affected.
- **Check:** Validation tests; the README example flow updated.

**Checkpoint:** Every undo test in reliability-guarantees.md section 7 that needs no Temporal passes. Version 1 flows behave as before.

### Phase 4: Sealed audit trail

One record per finished run that survives the run itself.

#### T16: Every finished run is sealed

- **Depends on:** T08, T06
- **Size:** M
- risk: high
- **Rules:** AD-7, AD-27, ADR 0020, ADR 0041
- **Files:** `audit.py`, `semantics/trail.py`, `models.py`, migration, `engine/finalize.py`
- **Done when:**
  - [ ] T16-AC1: The transaction that ends a run also writes one `FlowAudit` row, in a table partitioned by month.
  - [ ] T16-AC2: It holds steps, attempts, codes, times, the branch taken, which checks were true and control events, but no input, variable or payload.
  - [ ] T16-AC3: The trail size is measured on the reference flow of 8 steps and written into ADR 0041.
- **Check:** A run containing marker values; none of them appear in the row. Rollback leaves neither status nor trail.

#### T17: Reading the trail of a run

- **Depends on:** T16
- **Size:** S
- risk: high
- **Rules:** AD-27
- **Files:** `audit.py`, `urls.py`
- **Done when:**
  - [ ] T17-AC1: `GET audit/runs/<id>/` returns what started the run, its version and hash, each step, each decision and each intervention.
  - [ ] T17-AC2: It needs `rule_engine.audit`. Other callers get 403 and no data; another scope gets 404.
- **Check:** Authorization test over every client type.

#### T18: Audit partitions are created and dropped

- **Depends on:** T16
- **Size:** S
- risk: critical
- **Rules:** ADR 0048
- **Files:** `management/commands/`, `conf.py`
- **Done when:**
  - [ ] T18-AC1: A command creates the next months' partitions and is safe to run twice at once.
  - [ ] T18-AC2: It drops only whole partitions past the retention setting, lists them first, and needs an explicit flag to drop.
  - [ ] T18-AC3: If no partition exists for a month, runs still finish.
- **Check:** Test with old and new partitions; check the new ones are untouched.

**Checkpoint:** Every finished run has exactly one trail, also under concurrency. Its size is measured.

### Phase 5: Change history and approval

No one can put a flow live alone, and every change is recorded.

#### T19: Every change to a flow is recorded

- **Depends on:** T16
- **Size:** M
- risk: high
- **Rules:** AD-27, ADR 0048
- **Files:** `audit.py`, `models.py`, migration, `engine/service.py`, `authoring.py`
- **Done when:**
  - [ ] T19-AC1: Creating, editing, publishing, enabling and disabling each write one `FlowChangeEvent` with actor, time and hashes, in the same transaction.
  - [ ] T19-AC2: `FlowControlEvent` keeps the run id as a plain value, so it outlives the run.
  - [ ] T19-AC3: Deleting a flow no longer deletes versions that the audit names.
- **Check:** One test per change; a failed change leaves no record.

#### T20: Submit a draft for approval

- **Depends on:** T19, T15
- **Size:** M
- risk: high
- **Rules:** AD-23, ADR 0045
- **Files:** `lifecycle.py`, `models.py`, migration, `authoring.py`
- **Done when:**
  - [ ] T20-AC1: `submit/` validates the draft and freezes it with its hash and submitter. Everyone who edited it is remembered.
  - [ ] T20-AC2: Any later edit returns it to `DRAFT`.
- **Check:** API tests, including an edit made while a submission is saved.

#### T21: Existing live flows count as approved

- **Depends on:** T20
- **Size:** S
- risk: critical
- **Rules:** ADR 0045
- **Files:** migration
- **Done when:**
  - [ ] T21-AC1: Every version that is or was published gets an approval record marked as existing before this change.
  - [ ] T21-AC2: It works in batches, can be run again, and leaves no active version without a record.
- **Check:** Run on a copy with many flows; every flow still starts. Must be released before T22 and T23.

#### T22: A second person approves

- **Depends on:** T20, T21
- **Size:** M
- risk: high
- **Rules:** AD-23
- **Files:** `lifecycle.py`, `authoring.py`, `conf.py`
- **Done when:**
  - [ ] T22-AC1: `approve/` needs `rule_engine.approve` and refuses the submitter and every editor with `SELF_APPROVAL`. Nothing changes on refusal.
  - [ ] T22-AC2: An approval applies only to the exact hash. Two approvals at once publish once.
  - [ ] T22-AC3: `publish/` answers 409 `APPROVAL_REQUIRED`. With `REQUIRE_APPROVAL=False` it works as before and the audit says so.
- **Check:** Permission matrix test; concurrent approve and edit.

#### T23: An unapproved version cannot run

- **Depends on:** T22
- **Size:** M
- risk: high
- **Rules:** AD-23
- **Files:** `engine/service.py`, `admin.py`, migration
- **Done when:**
  - [ ] T23-AC1: `start_run` refuses a version without a matching approval.
  - [ ] T23-AC2: The database refuses to make an unapproved version active, even by direct SQL.
  - [ ] T23-AC3: Lifecycle fields and `run_permission` are read-only in the admin.
- **Check:** Direct SQL test; admin form test.

#### T24: Disable, enable and restore

- **Depends on:** T22
- **Size:** S
- risk: high
- **Rules:** AD-23
- **Files:** `lifecycle.py`, `authoring.py`
- **Done when:**
  - [ ] T24-AC1: One person with `rule_engine.operate` can disable, enable, or restore a version approved earlier. Each is audited with a reason.
  - [ ] T24-AC2: Restoring a version that was never approved is refused.
- **Check:** Authorization tests; new runs use the restored version.

#### T25: See what changes before approving

- **Depends on:** T20
- **Size:** S
- risk: medium
- **Rules:** ADR 0045
- **Files:** `lifecycle.py`, `authoring.py`
- **Done when:**
  - [ ] T25-AC1: `diff/` shows changed steps, contract changes, connectors, permissions and the reasons given for `undo: "none"`, against the live version.
- **Check:** Compare two known versions.

#### T26: Connector and run-permission changes need approval

- **Depends on:** T22
- **Size:** M
- risk: high
- **Rules:** AD-23
- **Files:** `models.py`, migration, `lifecycle.py`, `engine/service.py`
- **Done when:**
  - [ ] T26-AC1: An edit to a connector or to `run_permission` creates a pending version; the live one stays in use until a second person approves.
  - [ ] T26-AC2: Existing connectors count as approved.
  - [ ] T26-AC3: Rotating a secret needs only `rule_engine.operate` and is audited.
- **Check:** Change a connector address: requests use the old one until approval.

#### T27: Limited authors

- **Depends on:** T20
- **Size:** S
- risk: high
- **Rules:** AD-21
- **Files:** `lifecycle.py`, `authoring.py`
- **Done when:**
  - [ ] T27-AC1: `rule_engine.compose` may submit only `decision`, `compute`, `delay`, `parallel`, `for_each` and `end`, checked on the server in every nested part.
  - [ ] T27-AC2: A raw action, request, publish or signal step is refused with `STEP_NOT_ALLOWED`, naming the step.
- **Check:** Submit each step type, also inside a branch and a `compensate`.

#### T28: The audit can be shown to be unchanged

- **Depends on:** T19, T17
- **Size:** M
- risk: high
- **Rules:** AD-27, ADR 0020
- **Files:** `audit.py`, `management/commands/`, docs
- **Done when:**
  - [ ] T28-AC1: An hourly anchor covers all three audit records and is passed to a host hook for write-once storage.
  - [ ] T28-AC2: Changing or deleting any anchored row is detected by a verify command.
  - [ ] T28-AC3: The README gives the database grants, and a test shows that a role with them cannot update or delete audit rows.
  - [ ] T28-AC4: `GET audit/changes/` lists changes and needs `rule_engine.audit`.
- **Check:** Tamper with one row by SQL; the verify command names it.

**Checkpoint:** A permission matrix test shows no way to publish alone through the API, service, admin or command.

### Phase 6: One run at a time per record

Optional protection against two runs working on the same record.

#### T29: Refuse a second run for the same record

- **Depends on:** T08, T06, T14
- **Size:** M
- risk: high
- **Rules:** AD-34, ADR 0053
- **Files:** `schema/definition.py`, `models.py`, migration, `engine/service.py`
- **Done when:**
  - [ ] T29-AC1: With `concurrency: "refuse"`, a second start for a busy key gets 409 `KEY_BUSY`, and no run is created.
  - [ ] T29-AC2: The same request sent twice at once returns the same run to both callers.
  - [ ] T29-AC3: A flow without the setting behaves as before and takes no extra lock.
- **Check:** Threaded tests; query count for the default case unchanged.

#### T30: Later runs wait their turn

- **Depends on:** T29
- **Size:** M
- risk: high
- **Rules:** AD-34
- **Files:** `engine/concurrency.py`, `engine/finalize.py`, `engine/runner.py`
- **Done when:**
  - [ ] T30-AC1: With `queue`, a waiting run is never claimed, and starts in saved order when the holder ends, in the same transaction.
  - [ ] T30-AC2: Its deadline starts when it gets the key. At most 100 wait; more get `KEY_QUEUE_FULL`.
  - [ ] T30-AC3: Waiting runs do not count towards the scope's pending limit.
  - [ ] T30-AC4: A periodic check starts a waiting run whose key has no holder.
- **Check:** 100 threads on one key; finish and start at the same moment, repeated.

#### T31: Keep only the newest, cancel and signal while waiting

- **Depends on:** T30
- **Size:** M
- risk: high
- **Rules:** AD-34
- **Files:** `engine/concurrency.py`, `engine/service.py`
- **Done when:**
  - [ ] T31-AC1: With `latest`, a new start ends the run already waiting with `SUPERSEDED`.
  - [ ] T31-AC2: Cancelling a waiting run ends it at once. A signal to it is kept until it runs.
  - [ ] T31-AC3: Finishing one run while cancelling the next never deadlocks.
- **Check:** Threaded test of finish, cancel and start together.

#### T32: Runs that need attention hold their key

- **Depends on:** T30, T19
- **Size:** S
- risk: high
- **Rules:** ADR 0053
- **Files:** `engine/concurrency.py`, `views.py`
- **Done when:**
  - [ ] T32-AC1: A run marked `needs_attention` keeps its key. `release-key/` needs `rule_engine.operate`, is audited, and starts the next run.
- **Check:** Authorization test; second release changes nothing.

**Checkpoint:** 100 simultaneous starts for one key never overlap, on real Postgres with real threads.

### Phase 7: Changing rules safely

Deploy first, then publish; replace open runs when a rule was wrong; know which code ran.

#### T33: The audit names the build that ran

- **Depends on:** T16
- **Size:** S
- risk: high
- **Rules:** AD-38, ADR 0056
- **Files:** `conf.py`, `models.py`, migration, `engine/runner.py`
- **Done when:**
  - [ ] T33-AC1: Each step with an effect records `RULE_ENGINE_BUILD_ID`, and the sealed trail keeps it. If it is not set, the record says `unknown`.
- **Check:** Run half a flow under one build id and half under another.

#### T34: Changed actions are caught

- **Depends on:** T01
- **Size:** M
- risk: medium
- **Rules:** AD-38
- **Files:** `registry.py`, `management/commands/`, `scripts/check.sh`
- **Done when:**
  - [ ] T34-AC1: A command writes `actions.lock`. In check mode it fails when an action's models change under the same name.
  - [ ] T34-AC2: If only the source changed, it fails until the file is updated.
  - [ ] T34-AC3: `rule_engine_action_usage <name>` lists active versions and open runs that need an action.
- **Check:** Change a model, a body and nothing; compare the results.

#### T35: Publish only what every worker can run

- **Depends on:** T22, T24, T34
- **Size:** M
- risk: high
- **Rules:** AD-36, ADR 0055
- **Files:** `capabilities.py`, `models.py`, migration, `lifecycle.py`
- **Done when:**
  - [ ] T35-AC1: Each instance records its actions, functions and semantics versions, refreshed by its readiness check.
  - [ ] T35-AC2: Approve and restore are refused with `WORKERS_NOT_READY`, naming what is missing and where, if any live instance lacks something or none is live.
  - [ ] T35-AC3: An instance that lacks something a live version or open run needs reports not ready, unless the override is set.
- **Check:** Two processes with different actions; approve during and after the "deploy".

#### T36: List and cancel the open runs of a version

- **Depends on:** T22, T14
- **Size:** M
- risk: high
- **Rules:** AD-37
- **Files:** `engine/replacement.py`, `authoring.py`, migration
- **Done when:**
  - [ ] T36-AC1: The list shows each run's step, what would be undone, and which runs have passed the point of no return.
  - [ ] T36-AC2: Cancelling as a batch needs `rule_engine.operate`, a reason and confirmation of the list seen. A list that changed since is refused.
  - [ ] T36-AC3: The batch runs at a limited rate and continues after a crash.
- **Check:** Kill the worker in mid-batch; every run is cancelled once.

#### T37: Replace the open runs of a version

- **Depends on:** T36, T31, T32
- **Size:** M
- risk: high
- **Rules:** AD-37, ADR 0055
- **Files:** `engine/replacement.py`, `engine/finalize.py`
- **Done when:**
  - [ ] T37-AC1: After undo succeeds, a new run starts on the active version in the same transaction, with the same input, requester and correlation key, ahead of waiting runs.
  - [ ] T37-AC2: No new run starts if undo failed. Runs past the point of no return are only listed.
  - [ ] T37-AC3: Replacement is refused if the active version is the faulty one or does not accept the input.
  - [ ] T37-AC4: Repeating the original request returns the new run.
- **Check:** Tests per outcome, with and without a concurrency key.

#### T38: Upgrade guide and release

- **Depends on:** T28, T35, T37, T33, T26, T27, T25, T18, T09
- **Size:** S
- risk: low
- **Files:** `README.md`, `CHANGELOG.md`, `pyproject.toml`
- **Done when:**
  - [ ] T38-AC1: The guide lists each change that affects hosts, the release order (T21 before T22 and T23), the new permissions and settings, and how to turn approval off.
  - [ ] T38-AC2: Following it on a copy of a 0.1 database works.
- **Check:** Do the upgrade from the guide alone.

**Checkpoint:** A rolling deploy with a publish in the middle causes no failed step.

## 7. Risks

| Risk | Effect | Handling |
| --- | --- | --- |
| Approval breaks the current console's Publish button | Authors cannot publish | Hosts keep `REQUIRE_APPROVAL=False` until the console supports it (T22) |
| T21 misses a live version | That flow stops starting | The migration fails if any active version has no record; it is released first |
| Authors must declare undo for every effect (T15) | Republishing an old flow fails until it is updated | The error names each step; the guide explains it |
| Refactoring the runner changes behaviour quietly | Wrong results in live flows | Conformance suite first, then small steps |
| Extra writes for receipts and the trail | Slower runs | Measure in T10 and T16 with `tests/bench_engine.py`; report the change |
| Deadlocks between finishing, starting and cancelling | Failed requests | One written lock order (ADR 0053) and threaded tests |
| Dropping an audit partition cannot be undone | Lost evidence | Listing first, explicit flag, critical risk (T18) |

## 8. Needed from you

| Question | Blocks |
| --- | --- |
| Who approves in each scope? At least two people are needed (Q7) | Turning approval on, not building it |
| Where will checks run automatically? The repository has no CI | Nothing; `scripts/check.sh` runs locally until then |

## 9. Next

`/developer` starts with T01, using the [test cases](../qa/test-cases.md). Section 2 there lists eight points to settle on the way.

# Test cases: core engine, phases P0 and P1

Status: Accepted by the user on 2026-12-26, with the readings in section 2. Plan: [plan.md](../tasks/plan.md), approved by the user on 2026-12-26.

Readers: the engineer who builds each task. Each case becomes a failing test before the code is written. Nothing here has been run: the features do not exist yet.

**237 cases for all 97 acceptance criteria of 38 tasks, plus 9 end-to-end scenarios.** Every criterion has at least one case (section 6).

## 1. How to read a case

- **Id:** `TC-T09-02` is case 02 of task T09. **AC** is the criterion in the plan, so `1` under T09 means `T09-AC1`.
- **Priority:** P1 protects money, data, access or audit, or proves the criterion itself. P2 is an edge case. P3 is a measurement or self-check.
- "Parametrised" means one test function with several rows, not several copies.

| Layer | Meaning | Cases |
| --- | --- | --- |
| Unit | Pure function or source check, no database | 21 |
| Service | Engine called in Python, on real Postgres | 98 |
| API | HTTP request through Django's test client | 59 |
| Concurrency | Real threads or processes on real Postgres | 21 |
| Migration | Migration steps, direct SQL or database roles | 13 |
| Command | Shell script or management command | 23 |
| Manual | Needs a person | 2 |

172 cases are P1, 62 are P2 and 3 are P3. There are no browser tests, because the console is not in this repository.

## 2. Settle these before the task starts

Writing the cases showed eight places where the plan is silent or differs from the design. The cases follow the reading in the last column.

| # | Tasks | Problem | Reading used in the cases |
| --- | --- | --- | --- |
| 1 | T22, T23 | With `REQUIRE_APPROVAL=False` nobody approves, yet T23 makes the database refuse an unapproved version. Hosts that turn approval off could not publish | Publishing then writes an approval record marked "approval off" |
| 2 | T35 | The plan refreshes a worker's record when its readiness check is called. ADR 0055 says every 20 seconds, and ignores a worker after 60. A probe slower than 60 seconds makes a healthy worker disappear | Follow the plan, make the limit a setting, and state in the guide that the probe must be faster than the limit |
| 3 | T18 | Trails saved while a month has no partition go to a default partition. Postgres then refuses to create that month's partition | The command moves those rows as part of creating the partition |
| 4 | T29 to T31 | T29 adds the setting, but `queue` and `latest` work only after T30 and T31 | Publishing them is refused until then |
| 5 | T19, T24 | No service function enables or disables a flow today, only the admin | T19 adds the functions with their audit; T24 adds the endpoints |
| 6 | T15, T22, T26, T35 | These rules make the current fixtures `make_flow` and `connector` fail, and with them many of the 152 tests | Change the fixtures only: declare undo, approve as a second person, register a live worker. Existing assertions stay as they are |
| 7 | T09 to T15 | Tests for version 1 behaviour need version 1 flows after new flows get version 2 | A fixture option, `make_flow(..., semantics_version=1)`, used only in tests |
| 8 | T02 | An operator may read a run, but its steps and trace still need `rule_engine.author` | Unchanged, because the criterion covers only the run itself |
| 9 | T02 | Added during T02. Refusing a late signal shows a permitted sender that the run has finished, even if they may not read it | Accepted by the user on 2026-12-26. Everyone without permission for that signal gets the same 403 whether or not the run has finished |

## 3. Test data and fixtures

Existing and reused: `scope`, `principal`, `make_flow`, `connector`, `start`, `settle`, `time_travel`, `FakeSender`, and `_in_threads` from `test_postgres_concurrency.py`.

| New | For | Provides |
| --- | --- | --- |
| `client_as(role, scope)` | All permission cases | Test client for: nobody, `flows.run` only, composer, author, approver, operator, auditor. Extends `tests/hooks.py` |
| `order_flow` | T09 to T16, T36, T37 | Reserve stock, charge, ship, receipt, each with its undo |
| `FakeSender` by path, with a hook during the call | T10 to T14 | Different answers for charge, `confirm` and refund; a look at the database in mid-call |
| `crash_at(point)` | T10, T36 | Stops a worker at a named point: before `SENT`, after `SENT`, after `DONE`, mid-batch |
| `migrate_to(name)` | T06, T19, T21, T26 | A database at an older migration, filled with rows |
| `second_person`, `live_worker` | T22 onwards, T35 | An approver who did not edit; a worker record that is up to date |
| `sql_as(role)` | T23, T28 | A connection with limited rights |
| Dump of a 0.1.0 database | T38 | Made at commit `078d3af`, before T06 changes the tables |

Rules for every test:

- Use the test clock. Never sleep.
- Use `example.com` addresses. Nothing reaches the network.
- When something is refused, check the code **and** that nothing changed: rows, events, and calls received by the fake service.
- Concurrency tests commit for real (`transaction=True`) and have a time limit. If one fails now and then, it has found a bug. Do not re-run it until it passes.

**Make the 0.1.0 dump first.** After T06 is merged it needs an old checkout.

## 4. Cases by task

Tasks are in build order. Within a task, write P1 cases first.


### Phase 1: Safety net


#### T01: One command runs every check

Risk: low. File: `tests/test_check_script.py`

| Case | AC | Layer | P | Given and when | Then |
| --- | --- | --- | --- | --- | --- |
| TC-T01-01 | 1 | Command | 1 | Test database stopped. Run `scripts/check.sh` | Database starts, lint, migration check and all tests run, exit code 0 |
| TC-T01-02 | 1 | Command | 1 | One part broken at a time: a lint error, a model field without migration, a failing test (parametrised, in a temporary copy of the repo) | Exit code is not 0 each time, and the output names the part that failed |
| TC-T01-03 | 2 | Unit | 2 | `ErrorCategory.CONFLICT` and `FlowErrorCode.NOT_FOUND`: `str()`, `format()`, `==` with the plain string, JSON dump, `.value` | Same results as at commit `078d3af`, written as literals. Note that `StrEnum` changes `str()`, so a plain swap must fail this test |
| TC-T01-04 | 2 | Command | 3 | Run `ruff check` | No finding, and UP042 is not ignored in the configuration |

#### T02: Reading a run needs permission (finding M-02)

Risk: high. File: `tests/test_security_and_api.py`

| Case | AC | Layer | P | Given and when | Then |
| --- | --- | --- | --- | --- | --- |
| TC-T02-01 | 1 | API | 1 | GET a run as: its starter without other permissions; an author; an operator who did not start it (parametrised) | 200 with the run's id each time; sensitive input still shown as `***` |
| TC-T02-02 | 2 | API | 1 | GET a run as: nobody signed in; a user of the same scope with only `flows.run` who did not start it; an author and an operator of another scope (parametrised) | 401, 403, 404, 404. Body holds only `error`: no input, output, status or flow slug |
| TC-T02-03 | 2 | API | 1 | Run started by `user:7`. GET as `app:7` with only `flows.run` | 403. The starter is matched on kind and id, not on id alone |
| TC-T02-04 | 2 | API | 2 | Run started by a caller with no recorded id (empty `requested_by_id`). GET as a principal whose id is empty | 403. Two empty ids are not a match |
| TC-T02-05 | 2 | API | 2 | GET a random UUID as an author | 404 with the same body as a run in another scope |
| TC-T02-06 | 2 | API | 2 | GET `runs/`, `runs/<id>/steps/` and `runs/<id>/trace/` as the starter without `rule_engine.author` | Still 403, as today |

#### T03: Conformance suite describes today's engine

Risk: low. File: `tests/conformance/`

| Case | AC | Layer | P | Given and when | Then |
| --- | --- | --- | --- | --- | --- |
| TC-T03-01 | 1 | Service | 1 | Run one scenario with an action, a failing request and an undo through the harness | The result holds status, outcome, output, error code, step order, undo order, events and spans, each compared with a written expected value |
| TC-T03-02 | 1 | Service | 1 | Harness self-test: change one of the eight fields in the expected result at a time (parametrised) | The comparison fails and names that field |
| TC-T03-03 | 2 | Service | 1 | One scenario for each step type: action, request, publish, decision, compute, delay, await_signal, parallel, for_each, end | Each passes on unchanged engine code |
| TC-T03-04 | 2 | Service | 1 | One scenario for each join policy (`all`, `any`, `quorum`, `all_settled`), one passing and one failing | Each passes on unchanged engine code |
| TC-T03-05 | 2 | Service | 1 | Scenarios for retry then success, retries used up, cancel while waiting, deadline passed, signal before and during the wait, signal timeout, undo of three steps | Each passes; undo order is the exact reverse |
| TC-T03-06 | 2 | Unit | 2 | Compare the step types and join policies in `schema/definition.py` with those used by the scenarios | None is missing, so a step type added later without a scenario fails here |
| TC-T03-07 | 3 | Unit | 2 | Read the list of runtimes; then add a fake runtime to it | The list is `["postgres"]`; with the fake added, every scenario is collected twice |

### Phase 2: Semantics core


#### T04: Step evaluation moves to a pure package

Risk: medium. File: `tests/test_semantics.py`

| Case | AC | Layer | P | Given and when | Then |
| --- | --- | --- | --- | --- | --- |
| TC-T04-01 | 1 | Unit | 1 | Call the pure functions for `compute`, `decision`, error routing and `save` with plain dictionaries, without the database fixture | `Decimal` result exact; the matching case chosen, or the default; the error route or none; saved variables, or a failure for a missing path |
| TC-T04-02 | 1 | Service | 2 | Replace each pure function with one that records its call, then run a flow | The runner used it once per step |
| TC-T04-03 | 2 | Unit | 1 | Scan the imports of every module under `semantics/`, following imports inside the package | None reaches `django`, `rule_engine.conf`, `rule_engine.clock`, `time`, `random`, or `datetime.now` |
| TC-T04-04 | 2 | Unit | 2 | Self-test: a temporary module that imports `rule_engine.clock` through a helper | The scan reports it with its import chain |
| TC-T04-05 | 3 | Unit | 2 | Import every name that `conditions`, `expressions` and `paths` exported at `078d3af` (written list) | All import, and are the same objects as in `semantics/` |

#### T05: Retry and join decisions become pure

Risk: medium. File: `tests/test_semantics.py`

| Case | AC | Layer | P | Given and when | Then |
| --- | --- | --- | --- | --- | --- |
| TC-T05-01 | 1 | Unit | 1 | Retry table: attempts left and used up, fixed and exponential, `Retry-After` above and below the limit, jitter with a given random source | Exact decision and delay for each row; the same inputs give the same answer twice |
| TC-T05-02 | 1 | Unit | 2 | Call the decision with the Django setting `MAX_RETRY_DELAY_SECONDS` changed | No effect: only the argument counts |
| TC-T05-03 | 2 | Unit | 1 | Join table for each policy: none finished, just below, exactly at and past the threshold, all failed, some cancelled, `min_success` equal to the number of branches | Exact decision (wait, succeed, fail) for each row |
| TC-T05-04 | 2 | Unit | 2 | `for_each` over an empty list, for each policy | Same decision as today, recorded from the unchanged code first |

#### T06: Runs carry a semantics version

Risk: high. File: `tests/test_semantics_version.py`

| Case | AC | Layer | P | Given and when | Then |
| --- | --- | --- | --- | --- | --- |
| TC-T06-01 | 1 | Service | 1 | Publish a version, start a run, then change the default semantics version and publish again | The first run and version keep their number; the new version and its runs have the new one |
| TC-T06-02 | 1 | Service | 2 | Try to change `semantics_version` on a published version through the service | `ImmutableVersionError`; the row is unchanged |
| TC-T06-03 | 2 | Migration | 1 | Migrate from 0006 with runs that are pending, waiting for a signal, waiting for a retry, and undoing. Let them finish | All versions and runs have 1. Each run ends with the status, output and undo order it has without the migration |
| TC-T06-04 | 2 | Service | 1 | After T06 and before T09, publish a version. After T09, publish another | 1, then 2 |
| TC-T06-05 | 3 | Migration | 1 | Compare `pg_class.relfilenode` of both tables before and after the migration, and read its SQL | Unchanged, so no table was rewritten; only columns with constant defaults are added |

#### T07: The core runs in Temporal's sandbox

Risk: low. File: `tests/test_semantics_sandbox.py`

| Case | AC | Layer | P | Given and when | Then |
| --- | --- | --- | --- | --- | --- |
| TC-T07-01 | 1 | Unit | 2 | Import and run a compute, a decision, a join and a retry decision inside the SDK's sandboxed workflow runner | Same results as outside it; no restricted-module error; no server is contacted |
| TC-T07-02 | 1 | Unit | 3 | Self-test: run a function that calls `random.random()` in the same way | The sandbox refuses it, which proves that it is active |
| TC-T07-03 | 2 | Command | 2 | Read the built package's metadata, and follow the imports of every module in `rule_engine/` | `temporalio` is listed only under the `dev` extra, and no module reaches it, directly or through another module (AD-39) |

### Phase 3: Safe undo


#### T08: One function ends a run

Risk: medium. File: `tests/test_finalize.py`

| Case | AC | Layer | P | Given and when | Then |
| --- | --- | --- | --- | --- | --- |
| TC-T08-01 | 1 | Service | 1 | End a run as `SUCCEEDED`, `FAILED`, `COMPENSATED` and `COMPENSATION_FAILED` (parametrised) | Exactly one call to the finalize function; the queries show the run row locked with `FOR UPDATE` before the `UPDATE` |
| TC-T08-02 | 1 | Service | 1 | Make the end of the transaction fail after the status is written | The run is not final and no event was sent; the next attempt ends it once |
| TC-T08-03 | 1 | Concurrency | 1 | Two threads end the same run at once | One succeeds and the other changes nothing; one final status, one event |
| TC-T08-04 | 1 | Unit | 2 | Search `rule_engine/` for writes of a final status | Found only in `engine/finalize.py` |
| TC-T08-05 | 2 | Service | 1 | Each of the four endings, with an event sink and a trace exporter that record | The same events and root spans as before the change, each exactly once |
| TC-T08-06 | 2 | Service | 2 | The event sink raises an error | The run is still final, and is not ended again |

#### T09: A failed save rolls the action back

Risk: medium. File: `tests/test_undo.py`

| Case | AC | Layer | P | Given and when | Then |
| --- | --- | --- | --- | --- | --- |
| TC-T09-01 | 1 | Service | 1 | Version 2: an action inserts a row, and its `save` names a path the answer does not have | The row is not in the database; the step is `FAILED`; the action's own undo is not called |
| TC-T09-02 | 1 | Service | 1 | Same, with a succeeded step before it | That earlier step is undone once |
| TC-T09-03 | 1 | Service | 2 | Version 2: the `save` is valid | The row exists and the variable is set |
| TC-T09-04 | 2 | Service | 1 | Version 1: the same flow as the first case | The row remains and the step is `FAILED`, as today |

#### T10: Requests are written down before they are sent

Risk: high. File: `tests/test_request_receipts.py`

| Case | AC | Layer | P | Given and when | Then |
| --- | --- | --- | --- | --- | --- |
| TC-T10-01 | 1 | Service | 1 | Version 2, POST. The fake sender reads the receipt from a second database connection while it is called | It sees `SENT`, already committed. After the answer the receipt is `DONE` with the saved values |
| TC-T10-02 | 1 | Service | 2 | Each method: GET, HEAD, OPTIONS, POST, PUT, PATCH, DELETE, and GraphQL query and mutation (parametrised; through the spec where a method has no step) | No receipt for GET, HEAD and OPTIONS; one for every other request, including any GraphQL POST |
| TC-T10-03 | 1 | Service | 2 | Version 1, POST | No receipt; behaviour as today |
| TC-T10-04 | 2 | Concurrency | 1 | Unsafe POST. The worker dies after `SENT`, before or after the service was reached (parametrised); another worker claims the run | The service received at most one call; the receipt becomes `UNKNOWN` |
| TC-T10-05 | 2 | Concurrency | 1 | Same with `idempotent: true`, and with PUT and DELETE | Sent again with the same idempotency key; the run succeeds |
| TC-T10-06 | 2 | Concurrency | 1 | The worker dies after `DONE` is committed and before the step is recorded | The saved answer is used; one call in total |
| TC-T10-07 | 3 | Concurrency | 1 | Worker A stops just before `SENT`; its claim expires and worker B takes over; A continues | A sends nothing and writes nothing |
| TC-T10-08 | 3 | Concurrency | 1 | Worker A is waiting for the answer when B takes over; A then receives 200 | A cannot change the receipt written by B |
| TC-T10-09 | 1 | Service | 3 | Run `tests/bench_engine.py` before and after | Measured, not pass or fail: the added time per request is reported in the task |

#### T11: Uncertain requests are undone

Risk: high. File: `tests/test_undo.py`

| Case | AC | Layer | P | Given and when | Then |
| --- | --- | --- | --- | --- | --- |
| TC-T11-01 | 1 | Unit | 1 | Table of attempt lists: not sent; 400; 404; 409; 429; 408; 500; 503; timeout; connection lost; 200 with an unusable answer; [timeout, then 400]; [not sent, then 422] | Certain only for: not sent, 400, 404, 409, 429 and [not sent, then 422]. All others uncertain |
| TC-T11-02 | 2 | Service | 1 | Reserve (succeeds), charge (times out), ship never reached | Undo calls in this order: refund, release. The run ends `COMPENSATED` |
| TC-T11-03 | 2 | Service | 1 | Charge answers 500; charge answers 200 without the field that `save` needs (parametrised) | Refunded in both cases |
| TC-T11-04 | 2 | Service | 1 | Five steps. Each in turn is refused with 422 | Exactly the steps before it are undone, in reverse; the refused one is not |
| TC-T11-05 | 2 | Service | 2 | Two uncertain requests in parallel branches, then the run fails | Each is undone once, after all branches have ended |
| TC-T11-06 | 2 | Service | 1 | Version 1: the charge times out | Not undone, as today |
| TC-T11-07 | 3 | Service | 1 | A `SENT` receipt is left by a dead worker, then: cancel; deadline passed; the requester loses permission (parametrised) | The receipt is `UNKNOWN` before the first undo call, and the charge is refunded |
| TC-T11-08 | 3 | Service | 2 | Same, with the receipt in a `for_each` branch | Also changed and undone |

#### T12: `confirm` settles an uncertain request

Risk: high. File: `tests/test_confirm.py`

| Case | AC | Layer | P | Given and when | Then |
| --- | --- | --- | --- | --- | --- |
| TC-T12-01 | 1 | Service | 1 | The charge times out; `confirm` answers 200 with an id | The step is `SUCCEEDED`, `charge_id` is saved, the flow continues, one POST in total |
| TC-T12-02 | 1 | Service | 1 | `confirm` answers 404 | The step fails with the original error code and is marked uncertain |
| TC-T12-03 | 1 | Service | 1 | `confirm` times out or answers 500 | The step fails and stays uncertain. It is not treated as "does not exist" |
| TC-T12-04 | 2 | Service | 1 | The charge is uncertain and a later undo needs `charge_id`. The second `confirm` finds it | The refund is sent with the id that was found |
| TC-T12-05 | 2 | Service | 1 | The second `confirm` answers 404 and the undo needs `charge_id` | The refund is skipped and recorded as skipped; the stock before it is still released; `COMPENSATED` |
| TC-T12-06 | 2 | Service | 2 | The second `confirm` answers 404, but the undo uses only the order id | The refund is still sent |
| TC-T12-07 | 2 | Service | 1 | `confirm` is unavailable during undo | Retried with the undo's limits; the refund is neither skipped nor sent without its value |
| TC-T12-08 | 3 | Unit | 1 | `compensate` uses `$.vars.charge_id` saved by the same step, without `confirm` | Refused, naming the step. Accepted when the value comes from the input or an earlier step |
| TC-T12-09 | 3 | Unit | 2 | `confirm` with a method other than GET, or outside the connector's allowed paths | Refused |

#### T13: Undo keeps trying for 24 hours

Risk: medium. File: `tests/test_undo.py`

| Case | AC | Layer | P | Given and when | Then |
| --- | --- | --- | --- | --- | --- |
| TC-T13-01 | 1 | Service | 1 | Version 2: the undo gets 503. Move the clock step by step | Tries again, never more than 5 minutes apart. After 23 h 59 min the run is still `COMPENSATING`; if the service then answers 200 it ends `COMPENSATED` |
| TC-T13-02 | 1 | Service | 1 | The undo gets 503 for more than 24 hours | `COMPENSATION_FAILED` and `needs_attention`; steps before it are not undone |
| TC-T13-03 | 1 | Service | 2 | The run's own deadline passes while undoing | Undo continues |
| TC-T13-04 | 1 | Service | 2 | Version 1 | Stops after 5 attempts, as today |
| TC-T13-05 | 2 | Service | 1 | The undo gets 422 | Ends at once with one call: `COMPENSATION_FAILED`, `needs_attention`, earlier steps not undone |

#### T14: Point of no return

Risk: high. File: `tests/test_no_return.py`

| Case | AC | Layer | P | Given and when | Then |
| --- | --- | --- | --- | --- | --- |
| TC-T14-01 | 1 | Service | 1 | Reserve, charge, ship (`no_return`), receipt. The receipt step fails for good | No undo call; `FAILED`; `needs_attention` |
| TC-T14-02 | 1 | Service | 1 | Ship is uncertain and `confirm` is down | No undo call; `FAILED`; `needs_attention` |
| TC-T14-03 | 1 | Service | 1 | Ship is refused with 422, or fails before it is sent | Charge and stock are undone as usual; `COMPENSATED`; no attention flag |
| TC-T14-04 | 1 | Service | 2 | The deadline passes after ship succeeded | No undo; `FAILED`; `needs_attention` |
| TC-T14-05 | 2 | API | 1 | Cancel after ship succeeded | 409 `NOT_CANCELLABLE`. `cancel_requested` stays false, no control event is written, and the run finishes normally |
| TC-T14-06 | 2 | Concurrency | 1 | Cancel and the end of the ship step happen at the same moment, repeated 50 times | Either the cancel was accepted before the step and everything is undone, or it got 409 and nothing is. Never a mix |
| TC-T14-07 | 3 | Unit | 1 | `no_return` inside a parallel branch; inside a `for_each`; on a request without `confirm`; followed by an unsafe POST (parametrised) | Each refused, naming the step |
| TC-T14-08 | 3 | Unit | 2 | `no_return` on an action, and on a request with `confirm`, followed by an idempotent request | Accepted |

#### T15: Authors declare how each effect is undone

Risk: medium. File: `tests/test_publish.py`

| Case | AC | Layer | P | Given and when | Then |
| --- | --- | --- | --- | --- | --- |
| TC-T15-01 | 1 | Service | 1 | Publish a flow whose action, POST request or `publish` step declares nothing (parametrised) | `PublishError`; the version stays a draft |
| TC-T15-02 | 1 | Service | 1 | Each of `compensate`, `no_return`, and `undo: "none"` with a reason | Published |
| TC-T15-03 | 1 | Service | 2 | `undo: "none"` with the reason missing, empty or only spaces | Refused |
| TC-T15-04 | 1 | Service | 2 | GET request, decision, compute, delay, await_signal, parallel, for_each and end without a declaration | Published |
| TC-T15-05 | 2 | Service | 1 | Two steps lack a declaration, one of them inside a branch | Both are named, not only the first |
| TC-T15-06 | 2 | Service | 1 | A version published before the change; start it after | Starts and behaves as before |

### Phase 4: Sealed audit trail


#### T16: Every finished run is sealed

Risk: high. File: `tests/test_audit_trail.py`

| Case | AC | Layer | P | Given and when | Then |
| --- | --- | --- | --- | --- | --- |
| TC-T16-01 | 1 | Service | 1 | End one run in each of the four ways | Exactly one `FlowAudit` row each, in the partition of the month in which it ended |
| TC-T16-02 | 1 | Service | 1 | Writing the trail fails | Neither the final status nor a trail is saved; the retry gives both once |
| TC-T16-03 | 1 | Concurrency | 1 | 50 runs end on 10 threads | 50 rows for 50 different runs |
| TC-T16-04 | 2 | Service | 1 | A run whose input, variables, action result, request and answer bodies, signal payload and error text each hold a different marker | None of the markers is in the row, searched as raw bytes and after decoding |
| TC-T16-05 | 2 | Service | 1 | A flow with a retry, a decision with three checks, a parallel step, a signal and a cancel | The decoded trail lists each attempt, code, time, the case chosen, the result of each check, and the control event |
| TC-T16-06 | 2 | Unit | 1 | Trail codec: encode then decode for 0, 1 and 200 steps, and `for_each` with 100 items | Equal to the input |
| TC-T16-07 | 2 | Service | 2 | Delete the run row | The trail remains and can be read |
| TC-T16-08 | 3 | Service | 2 | Measure the row for the reference flow of 8 steps | Evidence: ADR 0041 holds the number, and the test fails if the size grows by more than 20% `[ASSUMPTION]` |

#### T17: Reading the trail of a run

Risk: high. File: `tests/test_audit_api.py`

| Case | AC | Layer | P | Given and when | Then |
| --- | --- | --- | --- | --- | --- |
| TC-T17-01 | 1 | API | 1 | GET the trail of a finished run with a retry, a decision and a cancel | 200 with the starter, version number and hash, each step, each decision and each intervention, compared exactly |
| TC-T17-02 | 1 | API | 2 | GET the trail of a run that is still open | 404, with a message that no trail exists yet `[ASSUMPTION]` |
| TC-T17-03 | 2 | API | 1 | As: nobody; the run's starter; author; operator; approver; auditor; auditor of another scope (parametrised) | 401, 403, 403, 403, 403, 200, 404. Refused bodies hold only `error` |

#### T18: Audit partitions are created and dropped

Risk: critical. File: `tests/test_audit_partitions.py`

| Case | AC | Layer | P | Given and when | Then |
| --- | --- | --- | --- | --- | --- |
| TC-T18-01 | 1 | Command | 1 | Run the create command twice in a row, then in two processes at once | The next months exist once each; both exit with 0 |
| TC-T18-02 | 1 | Command | 2 | Run it on 31 December and on 31 January | The correct months, with no gap or overlap |
| TC-T18-03 | 2 | Command | 1 | Partitions of 1, 13 and 14 months ago with rows; retention 13 months. Run without the flag | It lists only the 14-month one and drops nothing |
| TC-T18-04 | 2 | Command | 1 | Same, with the flag | Only that one is dropped. Row counts of the others are unchanged |
| TC-T18-05 | 2 | Command | 1 | A partition whose last day is exactly at the retention limit; retention set to 0 or below | The first is kept. The second is refused and nothing is dropped |
| TC-T18-06 | 3 | Service | 1 | Remove the current month's partition and end a run | The run ends and its trail is saved |
| TC-T18-07 | 3 | Command | 1 | Then run the create command while such rows exist outside any monthly partition | The month's partition is created and holds those rows; none is lost |

### Phase 5: Change history and approval


#### T19: Every change to a flow is recorded

Risk: high. File: `tests/test_change_history.py`

| Case | AC | Layer | P | Given and when | Then |
| --- | --- | --- | --- | --- | --- |
| TC-T19-01 | 1 | Service | 1 | Create, edit, publish, enable and disable a flow (parametrised) | One `FlowChangeEvent` each, with the actor's kind and id, the time, and the hash before and after |
| TC-T19-02 | 1 | Service | 1 | A change that fails: invalid draft, breaking change not accepted, rolled-back transaction | No event, and the flow is unchanged |
| TC-T19-03 | 1 | Service | 2 | Save a draft that is identical to the stored one | No event `[ASSUMPTION]` |
| TC-T19-04 | 1 | Service | 2 | Read the stored events after an edit that contains a marker value | Only hashes; the marker is not in the row |
| TC-T19-05 | 2 | Service | 1 | Cancel a run, then delete the run | The control event remains with the run's id |
| TC-T19-06 | 2 | Migration | 1 | Migrate a database with existing control events | Every event keeps its run id, action, actor and time |
| TC-T19-07 | 3 | Service | 1 | Delete a flow that has a published version named by the audit | The version and its definition remain; the change history remains |

#### T20: Submit a draft for approval

Risk: high. File: `tests/test_lifecycle_api.py`

| Case | AC | Layer | P | Given and when | Then |
| --- | --- | --- | --- | --- | --- |
| TC-T20-01 | 1 | API | 1 | Submit a valid draft that two people edited | 200; `SUBMITTED` with hash, submitter and time; both editors and the submitter are stored |
| TC-T20-02 | 1 | API | 1 | Submit an invalid draft; submit when there is no draft | 400 with each error; 404 or 409. The status is unchanged and no event is written |
| TC-T20-03 | 1 | API | 1 | Submit as: nobody; `flows.run` only; approver only; composer; author; author of another scope (parametrised) | 401, 403, 403, 403, 200, 404. Refused calls change nothing. T27 changes the composer row to 200, so that raw steps can never be submitted before the check exists |
| TC-T20-04 | 2 | API | 1 | Edit after submission | Back to `DRAFT`; hash and submitter cleared; earlier editors are still remembered |
| TC-T20-05 | 2 | Concurrency | 1 | Edit and submit at the same moment, repeated 50 times | The frozen hash always matches the stored definition. Never `SUBMITTED` with a different definition |

#### T21: Existing live flows count as approved

Risk: critical. File: `tests/test_migrations.py`

| Case | AC | Layer | P | Given and when | Then |
| --- | --- | --- | --- | --- | --- |
| TC-T21-01 | 1 | Migration | 1 | Versions: active; archived (published earlier); draft; a disabled flow's active version | An approval marked as existing before this change for all but the draft |
| TC-T21-02 | 1 | Migration | 1 | Migrate, then start every flow that was live | All start |
| TC-T21-03 | 2 | Migration | 1 | More versions than one batch, with the migration stopped after the first batch and run again | Every version has exactly one record |
| TC-T21-04 | 2 | Migration | 1 | An active version is left without a record on purpose (hash empty) | The migration stops with an error that names it. It does not finish quietly |
| TC-T21-05 | 2 | Migration | 2 | Run it on a database that already has the records | No new rows |

#### T22: A second person approves

Risk: high. File: `tests/test_approval.py`

| Case | AC | Layer | P | Given and when | Then |
| --- | --- | --- | --- | --- | --- |
| TC-T22-01 | 1 | API | 1 | Approve as: nobody; author only; composer; operator; approver of another scope; approver who neither wrote nor submitted (parametrised) | 401, 403, 403, 403, 404, 200 |
| TC-T22-02 | 1 | API | 1 | Approve as the submitter; as someone who edited early on and not since; both also hold `rule_engine.approve` | 403 `SELF_APPROVAL`. Still `SUBMITTED`, active version unchanged, no approval record |
| TC-T22-03 | 1 | API | 2 | The editor signs in as a different kind of principal with the same id | Treated as a different principal; the audit names both kind and id |
| TC-T22-04 | 2 | API | 1 | Approve with the hash of an earlier submission | 409; nothing is published |
| TC-T22-05 | 2 | Concurrency | 1 | Two approvers approve at once | One publication, one approval record, one change event. The other gets 409 |
| TC-T22-06 | 2 | Concurrency | 1 | Approve and edit at the same moment, repeated 50 times | The active version is always exactly what was approved |
| TC-T22-07 | 3 | API | 1 | `publish/` as an author with approval on | 409 `APPROVAL_REQUIRED`; the draft is unchanged |
| TC-T22-08 | 3 | API | 1 | `REQUIRE_APPROVAL=False`, then `publish/` | Published as before; the change event says that approval was off |
| TC-T22-09 | 3 | Service | 1 | Call `publish_version` from code with approval on | Refused in the same way as the API |
| TC-T22-10 | 1 | API | 2 | Reject with and without a reason | With one: `DRAFT`, and the reason is recorded. Without one: 400 `[ASSUMPTION]` |

#### T23: An unapproved version cannot run

Risk: high. File: `tests/test_approval.py`

| Case | AC | Layer | P | Given and when | Then |
| --- | --- | --- | --- | --- | --- |
| TC-T23-01 | 1 | Service | 1 | `start_run` on an active version whose approval is missing, or whose hash differs | Refused; no run row |
| TC-T23-02 | 2 | Migration | 1 | Direct SQL: set `active_version` to an unapproved version; insert a flow that already points to one | The database raises an integrity error; the row is unchanged |
| TC-T23-03 | 2 | Migration | 1 | Direct SQL: change `definition` or `definition_hash` of the active version; delete its approval | Refused, or the next `start_run` refuses it. An unapproved definition never runs |
| TC-T23-04 | 2 | Service | 1 | `REQUIRE_APPROVAL=False`: publish and start | Works. The stored record says that approval was off (see point 1) |
| TC-T23-05 | 3 | API | 1 | POST the admin form with a changed `active_version`, `status`, hash and `run_permission` | The stored values are unchanged and the fields are shown read-only |
| TC-T23-06 | 3 | API | 2 | Add a new flow or version in the admin with these fields filled | Not saved as live |

#### T24: Disable, enable and restore

Risk: high. File: `tests/test_lifecycle_api.py`

| Case | AC | Layer | P | Given and when | Then |
| --- | --- | --- | --- | --- | --- |
| TC-T24-01 | 1 | API | 1 | Disable, enable and restore as an operator, with a reason | 200 each; one event each with actor and reason. New runs are refused, accepted, or use the restored version |
| TC-T24-02 | 1 | API | 1 | Each of the three as: nobody; author; approver; operator of another scope | 401, 403, 403, 404. Nothing changes and no event is written |
| TC-T24-03 | 1 | API | 2 | Without a reason | 400; nothing changes |
| TC-T24-04 | 1 | Service | 1 | Restore while a run of the newer version is open | That run finishes on its own version |
| TC-T24-05 | 2 | API | 1 | Restore a draft, a submitted version, and one that was rejected (parametrised) | 409; the active version is unchanged |

#### T25: See what changes before approving

Risk: medium. File: `tests/test_lifecycle_api.py`

| Case | AC | Layer | P | Given and when | Then |
| --- | --- | --- | --- | --- | --- |
| TC-T25-01 | 1 | API | 1 | Two known versions that differ in one step, one input field, one connector, the permission and one `undo: "none"` reason | Exactly those five differences and nothing else |
| TC-T25-02 | 1 | API | 2 | The first version of a flow; two identical versions | Everything shown as added; an empty list |
| TC-T25-03 | 1 | API | 2 | As: nobody; `flows.run` only; composer; author; approver; author of another scope | 401, 403, 200, 200, 200, 404 |

#### T26: Connector and run-permission changes need approval

Risk: high. File: `tests/test_connector_approval.py`

| Case | AC | Layer | P | Given and when | Then |
| --- | --- | --- | --- | --- | --- |
| TC-T26-01 | 1 | Service | 1 | Change a connector's address and send a request before and after approval | The fake sender sees the old address before, and the new one after |
| TC-T26-02 | 1 | API | 1 | The person who changed the connector approves it | 403 `SELF_APPROVAL`; the old address stays in use |
| TC-T26-03 | 1 | Service | 1 | Change `run_permission`, then start as someone who has only the new permission, before and after approval | Refused before, accepted after |
| TC-T26-04 | 1 | Service | 2 | Two pending edits, then approve the first | Refused, because it is not the latest `[ASSUMPTION]`; or only the approved values go live. Never a mix of both |
| TC-T26-05 | 1 | Service | 1 | Turn off `require_auth`, or widen the allowed paths, without approval | Not in effect |
| TC-T26-06 | 2 | Migration | 1 | Migrate a database with connectors and send a request | Works; each connector has one approved version with the same values |
| TC-T26-07 | 3 | API | 1 | Rotate a secret as: operator; author; nobody | 200, 403, 401. The next request uses the new value; one event; neither value is in the event or the answer |

#### T27: Limited authors

Risk: high. File: `tests/test_limited_authors.py`

| Case | AC | Layer | P | Given and when | Then |
| --- | --- | --- | --- | --- | --- |
| TC-T27-01 | 1 | API | 1 | A composer submits a flow that uses each allowed type: decision, compute, delay, parallel, for_each, end | 200 |
| TC-T27-02 | 1 | API | 1 | A composer submits an `await_signal` | `STEP_NOT_ALLOWED` |
| TC-T27-03 | 2 | API | 1 | A composer submits action, request, publish and await_signal, each on the main path, in a parallel branch and in a `for_each` body (parametrised) | 403 `STEP_NOT_ALLOWED`, naming the step. Still a draft |
| TC-T27-04 | 2 | API | 1 | A composer submits an allowed step that has an action in `compensate` or a request in `confirm` | Refused by validation or `STEP_NOT_ALLOWED`; never accepted |
| TC-T27-05 | 2 | API | 1 | An author writes a request step; a composer then edits the text of another step and submits | Refused: the check covers the whole draft, not only the edit |
| TC-T27-06 | 2 | API | 2 | An author submits the same flows | Accepted |

#### T28: The audit can be shown to be unchanged

Risk: high. File: `tests/test_audit_anchor.py`

| Case | AC | Layer | P | Given and when | Then |
| --- | --- | --- | --- | --- | --- |
| TC-T28-01 | 1 | Command | 1 | Write rows to all three records and run the anchor command | One anchor that covers each new row; the host hook receives it once |
| TC-T28-02 | 1 | Command | 1 | The host hook fails; run again | The failure is reported with a non-zero exit code. The next run passes on the missed anchor, so there is no gap |
| TC-T28-03 | 1 | Command | 2 | An hour without rows; two processes at once | An anchor for the empty hour; one anchor for each hour |
| TC-T28-04 | 1 | Concurrency | 1 | A transaction opened before the anchor saves its row after it | The row is covered by the next anchor and does not raise a false alarm |
| TC-T28-05 | 2 | Command | 1 | By SQL: change one row; delete one row; insert one with an old time (parametrised over the three records) | The verify command fails and names the record and the row or the hour |
| TC-T28-06 | 2 | Command | 1 | Change a row and rebuild its anchor in the database; compare with the copy given to the hook | Detected |
| TC-T28-07 | 2 | Command | 2 | Drop an expired partition, then verify | No false alarm for that month |
| TC-T28-08 | 3 | Migration | 1 | Create a role with the README's grants and connect as it | INSERT and SELECT work. UPDATE, DELETE and TRUNCATE are refused on all three tables and on the monthly partitions themselves |
| TC-T28-09 | 4 | API | 1 | `GET audit/changes/?flow=` as: nobody; author; operator; auditor; auditor of another scope | 401, 403, 403, 200 with the exact events, and an empty list or 404 without the other scope's events |
| TC-T28-10 | 4 | API | 2 | More events than one page, several in the same instant | No event is skipped or repeated |

### Phase 6: One run at a time per record


#### T29: Refuse a second run for the same record

Risk: high. File: `tests/test_concurrency_key.py`

| Case | AC | Layer | P | Given and when | Then |
| --- | --- | --- | --- | --- | --- |
| TC-T29-01 | 1 | API | 1 | `refuse`: start for order 7 while another run holds it | 409 `KEY_BUSY`; one run row |
| TC-T29-02 | 1 | Service | 1 | Same order number in another scope, and in another flow | Both start |
| TC-T29-03 | 1 | Service | 1 | The holder ends in each way without attention; start again | Accepted |
| TC-T29-04 | 1 | Concurrency | 1 | 50 threads start for one key with different idempotency keys | One run; 49 `KEY_BUSY` |
| TC-T29-05 | 1 | Unit | 2 | `refuse` without `correlation`; start with an empty key | Refused at publish; refused at start with 400 |
| TC-T29-06 | 2 | Concurrency | 1 | The same idempotency key on 20 threads at once | All get the same run id; none gets `KEY_BUSY` |
| TC-T29-07 | 3 | Service | 1 | A flow without the setting: count the queries of a start, and look for `pg_advisory` | Same number as before the change; no advisory lock |
| TC-T29-08 | 3 | Service | 2 | Publish `queue` or `latest` before T30 and T31 are built | Refused as not supported yet, so it is never treated as `allow` |

#### T30: Later runs wait their turn

Risk: high. File: `tests/test_concurrency_queue.py`

| Case | AC | Layer | P | Given and when | Then |
| --- | --- | --- | --- | --- | --- |
| TC-T30-01 | 1 | Concurrency | 1 | 100 threads start for one key with `queue`; 8 workers run them; each run records its start and end | No two overlap; all 100 finish, in the order they were saved |
| TC-T30-02 | 1 | Concurrency | 1 | Finish a run while another start for its key is being saved, repeated 200 times | Never a waiting run without a holder |
| TC-T30-03 | 1 | Service | 1 | Run the claim query, `process_due`, the sweeper and a direct `advance_run` on a waiting run | None of them runs it |
| TC-T30-04 | 1 | Service | 1 | The transaction that ends the holder is rolled back | The next run is still waiting |
| TC-T30-05 | 2 | Service | 1 | Deadline of 1 hour; the run waits for 3 hours | It then starts with a full hour |
| TC-T30-06 | 2 | API | 1 | The 100th waiting run, and one more | Accepted; 409 `KEY_QUEUE_FULL` with no row |
| TC-T30-07 | 3 | Service | 2 | The scope's limit is 5 and 5 runs wait for a key | Another asynchronous start is accepted |
| TC-T30-08 | 4 | Service | 1 | Set a waiting run's key free by SQL; run the periodic check, twice | The oldest waiting run starts, once |
| TC-T30-09 | 1 | API | 2 | `mode=sync` on a `queue` flow | 400 `INVALID_MODE`; no run |

#### T31: Keep only the newest, cancel and signal while waiting

Risk: high. File: `tests/test_concurrency_queue.py`

| Case | AC | Layer | P | Given and when | Then |
| --- | --- | --- | --- | --- | --- |
| TC-T31-01 | 1 | Service | 1 | `latest`: run 1 works, run 2 waits, start run 3 | Run 2 ends with `SUPERSEDED` and has one trail; run 3 waits; run 1 is not touched |
| TC-T31-02 | 1 | Concurrency | 2 | 30 threads start at once with `latest` | At most one waiting run at any time; the last one saved runs |
| TC-T31-03 | 2 | Service | 1 | Cancel a waiting run | It ends at once with no step run and no undo; the holder and the other waiting runs are unaffected |
| TC-T31-04 | 2 | Service | 1 | Signal a waiting run whose flow awaits that signal | Saved; it does not start early; once it runs, the signal is taken |
| TC-T31-05 | 3 | Concurrency | 1 | Finish run 1, cancel run 2 and start run 3 together, repeated 200 times with a lock timeout of 5 seconds | No deadlock error (`40P01`) and no timeout; the key has one holder or is free |

#### T32: Runs that need attention hold their key

Risk: high. File: `tests/test_concurrency_queue.py`

| Case | AC | Layer | P | Given and when | Then |
| --- | --- | --- | --- | --- | --- |
| TC-T32-01 | 1 | Service | 1 | End the holder as `COMPENSATION_FAILED`, and as failed after `no_return` (parametrised), with a run waiting | The waiting run does not start, not even after the periodic check |
| TC-T32-02 | 1 | API | 1 | `release-key/` as: nobody; author; the run's starter; operator; operator of another scope | 401, 403, 403, 200, 404. Only the 200 starts the next run and writes one event |
| TC-T32-03 | 1 | API | 1 | Release twice, and twice at once | The next run starts once; one audit event |
| TC-T32-04 | 1 | API | 1 | Release the key of a run that is still working | 409; it keeps the key |

### Phase 7: Changing rules safely


#### T33: The audit names the build that ran

Risk: high. File: `tests/test_build_id.py`

| Case | AC | Layer | P | Given and when | Then |
| --- | --- | --- | --- | --- | --- |
| TC-T33-01 | 1 | Service | 1 | Run the first half under build `a1` and the second under `b2`, with an undo under `b2` | Each action, request, publish and undo names its own build, in the step row and the trail |
| TC-T33-02 | 1 | Service | 2 | The setting is missing or empty | `unknown`; the run is not affected |
| TC-T33-03 | 1 | Service | 2 | Decision and compute steps | No build is recorded for them |

#### T34: Changed actions are caught

Risk: medium. File: `tests/test_actions_lock.py`

| Case | AC | Layer | P | Given and when | Then |
| --- | --- | --- | --- | --- | --- |
| TC-T34-01 | 1 | Command | 1 | Write the file, then change: an input field, an output field, a field's type, a default (parametrised), under the same name | Check mode fails and names the action |
| TC-T34-02 | 1 | Command | 2 | Change nothing; run in another process with a different hash seed | Passes; the file is identical byte for byte |
| TC-T34-03 | 1 | Command | 1 | Add an action; remove one | Fails until the file is updated |
| TC-T34-04 | 2 | Command | 1 | Change only the function's body | Fails with a different message, and passes once the file is updated |
| TC-T34-05 | 2 | Command | 2 | Change only comments or formatting `[ASSUMPTION]` | Same result as a body change, because the hash covers the source text |
| TC-T34-06 | 3 | Command | 1 | An action used: in an active version; in `compensate`; inside a branch; only by an open run of an archived version; nowhere | Listed for the first four with version or run; "not used" for the last |
| TC-T34-07 | 3 | Command | 2 | An unknown action name | Error and non-zero exit code |

#### T35: Publish only what every worker can run

Risk: high. File: `tests/test_capabilities.py`

| Case | AC | Layer | P | Given and when | Then |
| --- | --- | --- | --- | --- | --- |
| TC-T35-01 | 1 | Service | 1 | Call the readiness check twice on one instance | One row with its actions and model hashes, functions and semantics versions; only the last-seen time changes |
| TC-T35-02 | 1 | Concurrency | 2 | Two instances report at once | Two rows |
| TC-T35-03 | 2 | API | 1 | Two live instances, one without the action. Approve; restore | 409 `WORKERS_NOT_READY`, naming the action and the instance. Nothing is published |
| TC-T35-04 | 2 | API | 1 | The second instance now has it; approve again | 200 |
| TC-T35-05 | 2 | API | 1 | Same action name but a different model hash; a missing formula function; a missing semantics version | Refused, naming each |
| TC-T35-06 | 2 | API | 1 | No live instance; one that was last seen longer ago than the limit | Refused; ignored |
| TC-T35-07 | 2 | Service | 1 | The action is used only in a `compensate`, or inside a branch | Still checked |
| TC-T35-08 | 3 | API | 1 | An instance lacks an action that a live version needs; one that only an open run of an archived version needs | Not ready, naming it |
| TC-T35-09 | 3 | API | 1 | The same with the override set | Ready; the override is visible in the answer or the log |
| TC-T35-10 | 3 | Service | 2 | The database cannot be reached during the check | Not ready; no unhandled error |

#### T36: List and cancel the open runs of a version

Risk: high. File: `tests/test_replacement.py`

| Case | AC | Layer | P | Given and when | Then |
| --- | --- | --- | --- | --- | --- |
| TC-T36-01 | 1 | API | 1 | Open runs: waiting after two effects; past `no_return`; already undoing; and one of another version | Exactly the first three, each with its step, the steps that would be undone in order, and its mark |
| TC-T36-02 | 2 | API | 1 | Cancel the batch without a reason; without the list's confirmation; as author, approver, nobody, or operator of another scope | 400, 400, 403, 403, 401, 404. No run is changed |
| TC-T36-03 | 2 | API | 1 | A new run opens, or one finishes, after the list was seen | 409; no run is changed |
| TC-T36-04 | 2 | API | 1 | A valid batch | Accepted; one audit event with actor, reason and count; every run is cancelled and undone |
| TC-T36-05 | 3 | Concurrency | 1 | Kill the worker in mid-batch, then continue | Every run is cancelled exactly once; undo calls are not repeated |
| TC-T36-06 | 3 | Service | 1 | 25 runs at the default rate, with the test clock | At most 10 are handled in each second |
| TC-T36-07 | 3 | Service | 2 | A run finishes by itself before its turn | Reported as finished; not an error |

#### T37: Replace the open runs of a version

Risk: high. File: `tests/test_replacement.py`

| Case | AC | Layer | P | Given and when | Then |
| --- | --- | --- | --- | --- | --- |
| TC-T37-01 | 1 | Service | 1 | Replace a run, with and without a concurrency key | After its undo, one new run on the active version: same input, requester and correlation key, a fresh deadline, key `replace:<old id>`. The old run names it |
| TC-T37-02 | 1 | Service | 1 | Another run is already waiting for the key | The replacement runs first, then the waiting one |
| TC-T37-03 | 1 | Service | 1 | The transaction that ends the old run fails | No new run; after the retry there is exactly one |
| TC-T37-04 | 1 | Concurrency | 1 | Two workers handle the same run of the batch | One new run |
| TC-T37-05 | 2 | Service | 1 | The undo fails | No new run; `COMPENSATION_FAILED`; the key is kept; the batch lists it for a person |
| TC-T37-06 | 2 | Service | 1 | Runs past `no_return`, and runs already undoing | Not changed; listed for a person |
| TC-T37-07 | 2 | Service | 1 | A run succeeds before the cancel reaches it | Reported as finished; no new run |
| TC-T37-08 | 3 | API | 1 | The active version is the faulty one; the active version needs an input field that the old runs lack | 409 in both cases before any run is cancelled |
| TC-T37-09 | 4 | API | 1 | Repeat the original request with its idempotency key; repeat it after a second replacement | The newest run each time; nothing new starts |
| TC-T37-10 | 4 | API | 2 | Repeat with the same key and a different input | 409 `IDEMPOTENCY_CONFLICT` |

#### T38: Upgrade guide and release

Risk: low. File: `tests/test_upgrade.py`

| Case | AC | Layer | P | Given and when | Then |
| --- | --- | --- | --- | --- | --- |
| TC-T38-01 | 1 | Manual | 2 | Compare the guide with the changes: settings added to `conf.py`, permissions, error codes and migrations | Each is in the guide. The release order and how to turn approval off are there. Settings and permissions are compared by a script, the text by a reader |
| TC-T38-02 | 2 | Migration | 1 | Load a database dump made by 0.1.0 with live flows, open runs and connectors; apply the steps of the guide | All migrations apply; live flows start; open runs finish; approval works |
| TC-T38-03 | 2 | Manual | 1 | Someone who did not write the guide does the upgrade using only the guide | No step is missing. Any question asked is a defect in the guide |

## 5. End-to-end scenarios

They run over HTTP with real worker processes and real Postgres, at the checkpoint of each phase. File: `tests/test_end_to_end.py`.

| Case | Checkpoint | Tasks | Scenario | Expect |
| --- | --- | --- | --- | --- |
| E2E-01 | Phase 1 | T01–T03 | Run `scripts/check.sh` on a clean checkout | Exit code 0; the conformance suite passes with no change under `rule_engine/` |
| E2E-02 | Phase 2 | T04–T07 | Compare conformance results at the commits before T04 and after T07 | Identical |
| E2E-03 | Phase 3 | T08–T15 | Over HTTP with a worker: reserve, charge without an answer, ship refused | GET the run: `COMPENSATED`. The fake services received one charge, one refund, one release |
| E2E-04 | Phase 4 | T16–T18 | Start 200 runs of mixed kinds on 8 workers; finish all; compare finished runs with trails | Equal sets of ids, no duplicates |
| E2E-05 | Phase 5 | T19–T28 | Author creates and submits; the author's approval is refused; a second person approves; a run starts; an auditor reads who wrote, submitted and approved the version | Each answer has the right code, and the audit names both people |
| E2E-06 | Phase 5 | T19–T28 | For author, submitter, editor and operator, try to publish alone through the API, service, admin form, commands and SQL | Every one is refused. The active version never changes |
| E2E-07 | Phase 6 | T29–T32 | Start 100 runs for one key over HTTP at the same moment, with 8 workers | No overlap; all finish in order |
| E2E-08 | Phase 7 | T33–T38 | Two worker processes under load. Restart them one by one with a new action, and try to publish during and after | Refused during, accepted after. No run fails with `ACTION_NOT_REGISTERED` |
| E2E-09 | Phase 7 | T36, T37 | Publish a faulty formula, open 20 runs, publish the fix, replace the batch | 20 new runs end with the correct value; the trail links each to its old run |

## 6. Coverage

Generated from the plan: each criterion with the numbers of its cases.

| Task | Risk | Criteria and cases |
| --- | --- | --- |
| T01 | low | AC1: 01, 02; AC2: 03, 04 |
| T02 | high | AC1: 01; AC2: 02, 03, 04, 05, 06 |
| T03 | low | AC1: 01, 02; AC2: 03, 04, 05, 06; AC3: 07 |
| T04 | medium | AC1: 01, 02; AC2: 03, 04; AC3: 05 |
| T05 | medium | AC1: 01, 02; AC2: 03, 04 |
| T06 | high | AC1: 01, 02; AC2: 03, 04; AC3: 05 |
| T07 | low | AC1: 01, 02; AC2: 03 |
| T08 | medium | AC1: 01, 02, 03, 04; AC2: 05, 06 |
| T09 | medium | AC1: 01, 02, 03; AC2: 04 |
| T10 | high | AC1: 01, 02, 03, 09; AC2: 04, 05, 06; AC3: 07, 08 |
| T11 | high | AC1: 01; AC2: 02, 03, 04, 05, 06; AC3: 07, 08 |
| T12 | high | AC1: 01, 02, 03; AC2: 04, 05, 06, 07; AC3: 08, 09 |
| T13 | medium | AC1: 01, 02, 03, 04; AC2: 05 |
| T14 | high | AC1: 01, 02, 03, 04; AC2: 05, 06; AC3: 07, 08 |
| T15 | medium | AC1: 01, 02, 03, 04; AC2: 05, 06 |
| T16 | high | AC1: 01, 02, 03; AC2: 04, 05, 06, 07; AC3: 08 |
| T17 | high | AC1: 01, 02; AC2: 03 |
| T18 | critical | AC1: 01, 02; AC2: 03, 04, 05; AC3: 06, 07 |
| T19 | high | AC1: 01, 02, 03, 04; AC2: 05, 06; AC3: 07 |
| T20 | high | AC1: 01, 02, 03; AC2: 04, 05 |
| T21 | critical | AC1: 01, 02; AC2: 03, 04, 05 |
| T22 | high | AC1: 01, 02, 03, 10; AC2: 04, 05, 06; AC3: 07, 08, 09 |
| T23 | high | AC1: 01; AC2: 02, 03, 04; AC3: 05, 06 |
| T24 | high | AC1: 01, 02, 03, 04; AC2: 05 |
| T25 | medium | AC1: 01, 02, 03 |
| T26 | high | AC1: 01, 02, 03, 04, 05; AC2: 06; AC3: 07 |
| T27 | high | AC1: 01, 02; AC2: 03, 04, 05, 06 |
| T28 | high | AC1: 01, 02, 03, 04; AC2: 05, 06, 07; AC3: 08; AC4: 09, 10 |
| T29 | high | AC1: 01, 02, 03, 04, 05; AC2: 06; AC3: 07, 08 |
| T30 | high | AC1: 01, 02, 03, 04, 09; AC2: 05, 06; AC3: 07; AC4: 08 |
| T31 | high | AC1: 01, 02; AC2: 03, 04; AC3: 05 |
| T32 | high | AC1: 01, 02, 03, 04 |
| T33 | high | AC1: 01, 02, 03 |
| T34 | medium | AC1: 01, 02, 03; AC2: 04, 05; AC3: 06, 07 |
| T35 | high | AC1: 01, 02; AC2: 03, 04, 05, 06, 07; AC3: 08, 09, 10 |
| T36 | high | AC1: 01; AC2: 02, 03, 04; AC3: 05, 06, 07 |
| T37 | high | AC1: 01, 02, 03, 04; AC2: 05, 06, 07; AC3: 08; AC4: 09, 10 |
| T38 | low | AC1: 01; AC2: 02, 03 |

### Criteria that a test cannot fully prove

| Criterion | Why | What is done |
| --- | --- | --- |
| T16-AC3 | It asks for a measurement | The number goes into ADR 0041; a test guards against later growth |
| T38-AC1 | Whether a guide is complete is a judgement | A script compares settings and permissions; a person reads the rest |
| T38-AC2 | The migration can be tested, the wording cannot | An automated upgrade, plus one by a person who did not write the guide |
| T28-AC1 | Write-once storage belongs to the host | The hook is tested; each host must check its own storage |

## 7. Highest risks first

If time is short, these cases come before all others.

| Risk | Cases |
| --- | --- |
| A customer is charged and never refunded, or charged twice | T10, T11, T12 |
| Live flows stop starting after the upgrade | T21, T23, T38 |
| Audit records are lost or changed without notice | T16, T18, T28 |
| One person publishes alone | T22, T23, T26, E2E-06 |
| Two runs change one record, or a waiting run never starts | T30, T31, E2E-07 |
| Data is shown to the wrong person | T02, T17 |

## 8. What becomes automated

All cases except the two manual ones are automated with `pytest` while the task is built, and run in `scripts/check.sh`. The end-to-end scenarios and the repeated concurrency cases may take minutes. Mark them `slow` so that a developer can leave them out while working on one test. `scripts/check.sh` always runs everything, as T01-AC1 requires.

## 9. Next

`/developer` takes T01 and writes its cases first. After each phase, `/qa run` executes the suite and reports the results.

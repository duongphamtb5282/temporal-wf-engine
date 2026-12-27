# ADR 0058: Temporal is the only runtime, in a project of its own

**Tags:** runtime, temporal, scope

Status: The direction was decided by the user on 2026-12-27 ("i only want temporal as the comprehensive solution"). Point 4 was approved by the user on 2026-12-27 ("yes, run immediate flows on Temporal as well"). Points 3 and 5 were shown to the user, who did not comment on them. Date: 2026-12-27. Replaces decision 1 of ADR 0039 in part, and the parts of AD-1, AD-2 and AD-14 that keep a second runtime.

## Context

ADR 0039 added Temporal beside the Postgres runner. The runner stayed for flows that answer at once, for small hosts without a cluster, and as the reference for the conformance suite.

On the same day the user asked for two separate solutions: "I would like separe rule_engine and temporal as separate solutions, if you want to reuse rule_engine , just copy code".

## Decision

0. This project, `temporal`, is separate from `rule-engine-core`: its own repository, environment and database. It started as a copy of the engine (commit 4755cdc there). Neither imports the other. `rule-engine-core` keeps its Postgres runner and does not get the Temporal package.
1. In this project every run is executed by Temporal. The Postgres runner is removed: `engine/runner.py`, `engine/scheduler.py`, the branch rows, the claims, the Celery dispatcher and the command `rule_engine_process_due`.
2. `rule_engine` stays. It holds the flow format, authoring, approval, API, audit trail, actions and connectors. Postgres stays the database of the engine.
3. The runner is removed last, after both runtimes give the same results in the conformance suite (TMP-08). Its results are then kept as the expected values of the suite.
4. A flow that answers at once runs on Temporal too. The caller waits up to `SYNC_TIMEOUT_SECONDS` (10 s) and gets the result, or 202 with the run id if it is not ready.
5. No installation of this project exists yet, so there are no open Postgres runs to finish, and the copied migrations are replaced by one first migration.

## Alternatives

- **Keep both.** The approved design until now. Two runtimes to keep equal for good.
- **Run pure flows in the web process, without a runner.** Fast, but a second way to execute a flow.

## Consequences

- The engine code exists twice. A fix in one project has to be made in the other by hand, if it needs it.
- Both use the Python package name `rule_engine`, so they cannot be installed in one environment. Each has its own. The user confirmed on 2026-12-27 that both keep the name.
  **Changed later on 2026-12-27:** at the user's request ("I do not want include my own rule engine before") this project no longer uses any `rule_engine` name: packages `flow_*`, label and tables `flow_core`, settings `FLOW_*`, commands `flow_*`, permissions `flow.*`, one initial migration. See "Renamed and moved" in the README and ADR 0059. The two projects no longer share a package name, an app label or a setting prefix; installing both in one environment has not been tried.
- Every installation, also for development, needs a Temporal server. Tests use the time-skipping server.
- An immediate flow can no longer run inside the caller's open transaction, because the worker must see the saved run. Its actions no longer roll back with the caller.
- An immediate flow gets slower by several round trips to Temporal. To be measured in TMP-11.
- During a Temporal outage, immediate flows give 202 instead of a result.
- Sending outbox messages and starting runs that wait for a key move from the old sweeper to the Temporal sweeper.
- The runtime name stays on each run, because it names the cluster (AD-2).

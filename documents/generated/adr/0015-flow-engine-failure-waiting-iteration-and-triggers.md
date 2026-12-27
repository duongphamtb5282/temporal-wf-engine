# Flow engine: failure model, waiting, iteration, triggers

**Tags:** flows, rule engine, resilience, api, workflow

ADR 0013 and ADR 0014 define typed flows, configurable calls, retries, and parallel branches. Two outside projects were studied to find what else a generic engine needs: WorkflowMaster (a small visual workflow tool) and FlowX (a platform with durable execution, compensation, and a strict policy order).

They show four gaps. Failures only had a route, with no way to undo earlier effects. A flow could not wait for a person or a callback. Fan-out over a list, and calling one flow from another, were missing. And runs could only start from one API call, with no protection for a worker that wakes up after losing its run.

## Decision

1. **Failures carry a code and a category, and completed steps can be undone.** Every failure has a stable code and one of six categories. A step routes on the most specific match. A step may declare how to undo itself. When a run fails, completed steps are undone in reverse order, each with its own retries. If undoing fails, the run is marked and raises an alert for an operator. This replaces the sentence in ADR 0013 that said there is no automatic rollback.
2. **A flow can wait, and call other flows.** A flow can wait for a time, for a signal from an authorized sender, or for a person's approval. Waiting holds no worker. A flow can call another flow and either wait for it or let it run on its own. The called version is fixed when the caller is published, so flows cannot form a cycle.
3. **One bounded fan-out, and a run that cannot be corrupted.** Parallel branches and per-item loops share one runtime. Loops must declare a maximum item count and concurrency. Every run has a deadline that no retry may pass. Every claim carries a number that every write must match, so a worker that lost its run cannot write.
4. **Runs start from many places through one envelope, and the contract is protected.** Triggers are data: API call, schedule, signed inbound webhook, and later Saleor events. Each builds the same envelope and gets a key that names the occurrence, so a duplicate firing starts nothing new. Publishing writes a manifest of the flow's contract and refuses breaking changes unless they are acknowledged and the contract version is raised.

## Alternatives

Only routing to an error step, as in ADR 0013, keeps the engine small and leaves every flow author to hand-build the undo path and the ordering of it.

Polling for every wait avoids a signal mechanism and wastes calls and delays the answer.

Separate runtimes for `parallel` and `for_each` are simpler to read and duplicate the join, cancel, and drain logic where bugs hide.

Compiling flows from code, as FlowX does, gives compile-time checks and removes operator editing. Publish-time validation gives most of the checks.

A transactional outbox for events is deferred. Saleor already schedules events after commit.

## Consequences

Authors who want undo write a compensation per step, and it must be safe to repeat. Flows with compensation run asynchronously.

Signals add an external surface that needs permission checks and a buffer for early arrivals.

Inbound webhooks are the first REST surface. They are signed and answer only with a run id.

A breaking contract change becomes a deliberate act. Clients can pin the contract version they were built for.

Replay from a chosen step is not available because the engine does not keep per-step variables. Replay from the start is.

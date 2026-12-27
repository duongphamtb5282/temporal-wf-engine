# ADR 0039: Temporal as a second runtime

**Tags:** runtime, temporal, scalability, dependencies

Status: Accepted by the user on 2026-12-26. Date: 2026-12-26. Mode: Fast path. Trade-offs: TO-70 to TO-72, TO-82, TO-83.

## Context

The Postgres runner keeps claims, waits, joins and step rows in the host's primary database. The target is 1 to 50 million runs a month, self-hosted. Replacing only the dispatcher would not help, because it only wakes work; the state stays in Postgres. The Postgres runner's production limit has not been measured. A laptop reached 58 runs a second on pure flows with four threads.

## Decision

1. Temporal is a second runtime for the existing engine. The flow format, API, designer and Postgres runner stay.
2. It ships as an optional package, `rule_engine_temporal`, in this repository, installed with the `temporal` extra. The core never imports it. `RULE_ENGINE_RUNTIMES` maps runtime names to classes.
3. `Flow.runtime` selects the runtime for new asynchronous runs. Inline runs always use Postgres. `FlowRun.runtime` records the choice and never changes.
4. A runtime name includes its cluster, for example `temporal:eu-1`. Shard count is fixed when a cluster is built, so growth beyond it means a new cluster: point new runs at it and drain the old one.
5. One workflow, `FlowRunWorkflow`, interprets every published definition. Publishing a flow never needs a deploy.
6. Routing, joins, value saving and retry rules move into `rule_engine.semantics`, with no Django, settings, clock or random. Callers pass in the time and any jitter. Both runtimes use it and pass one conformance suite.
7. Each cell runs its own Temporal cluster on its own Postgres, separate from the application database. Workers run from the host project's image, because actions are host code.
8. `semantics_version`, frozen at start, selects behaviour in the semantics core. Changes to it or to the workflow must replay stored histories in CI.
9. Fork, join and detached behaviour stay as they are in the Postgres runner (AD-17, AD-18).

## Alternatives

- **Scale the Postgres runner only.** Partitioning and more workers would raise its limit by an unknown amount. It remains the right choice for small hosts. Measure it first if the real volume stays near 1 million a month.
- **Replace the Postgres runner.** Every host, including small ones, would need a Temporal cluster.
- **A separate workflow service.** It would duplicate the flow format, designer and permissions, and lose actions that commit with host data.
- **Generate a workflow per flow.** Every publish would become a deploy.
- **Temporal Cloud.** Less to operate, but the user chose self-hosting.

## Consequences

- There are two runtimes to keep equal. The conformance suite is the control, and AD-14 lists every permitted difference.
- An operator is needed for upgrades, backups and on-call. Upgrades go one minor version at a time.
- Workers must not import `saleor.core.shutdown`. Its SIGTERM handler exits the process and would cut off running steps.

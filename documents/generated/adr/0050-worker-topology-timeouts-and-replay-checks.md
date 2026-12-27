# ADR 0050: Worker topology, timeouts and replay checks

**Tags:** temporal, workers, scalability, resilience

Status: Accepted by the user on 2026-12-26. Date: 2026-12-26. Mode: Fast path. Trade-offs: TO-105 to TO-108. Refines ADR 0039 and ADR 0041 decision 8.

## Context

The first design named the queues but not how workers run, and set no activity timeouts. Its limit of 2,000 activities in one fork could produce about 12,000 history events. Temporal's guidance is to stay within "a few thousand". The user supplied six articles as reference. Their site refused automated access, so this record uses Temporal's own documentation on the same topics.

## Decision

1. Activities are synchronous and run in a thread pool. Django's ORM and `requests` block, and would stall an event loop.
2. Slots are fixed-size and equal to the thread count. Resource-based slots react to CPU and memory, but our limit is database connections.
3. Workflow and activity work run in separate deployments, one per queue. Each has at least two processes on different hosts. Pollers use autoscaling.
4. Workers scale on two signals together: schedule-to-start delay and free slots.
5. Every activity has a start-to-close timeout of its own limit plus 10 seconds, at most 60 seconds. Work above 50 seconds belongs in another system that answers with a signal.
6. No heartbeats. They are meant for long activities, and start-to-close already finds a lost worker within 60 seconds.
7. A fork may hold 1,000 activities, and the workflow continues as new after 3,000 events. Bigger loops use a sub-workflow per item.
8. A new worker image replays recent real histories in verify mode before it takes work. CI alone is not enough, because real histories are encrypted and CI must not have the key.
9. Worker Versioning stays deferred.

## Alternatives

- **Asynchronous activities.** More calls per process, but every action author would have to avoid blocking code.
- **One worker type for all queues.** Fewer pods, but a slow service or a busy process delays every run.
- **Worker Versioning now.** Temporal strongly recommends it. With runs of up to 30 days, each release would keep its old workers running for that long.
- **Long activities with heartbeats.** A shutdown would cut them off or have to wait for them.

## Consequences

- At least six worker processes run in each cell, even when idle. Each connector queue adds two.
- Actions slower than 50 seconds cannot run on Temporal unchanged. They stay on the Postgres runner or are split.
- Threads times processes must be checked against the database whenever workers scale. The autoscaler's maximum enforces it.

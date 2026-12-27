# ADR 0053: Concurrent runs on one record

**Tags:** concurrency, locking, triggers

Status: Accepted by the user on 2026-12-26. Date: 2026-12-26. Mode: Fast path. Trade-offs: TO-115, TO-116. Refines TO-95 of ADR 0046.

## Context

The engine protects its own state with constraints and locks. Nothing prevents two runs, or a run and a person, from changing the same business record at once. CDC makes this common, because every change to an order can start a run.

## Decision

1. A flow may set `concurrency` to `allow` (default), `refuse`, `queue` or `latest`. All but `allow` need `correlation`, and a start with an empty key is refused.
2. The engine applies it in the database, above the runtime port. A start and the end of a run both take a transaction-level advisory lock on scope, flow and key. The run is stored as `HOLDING` or `WAITING`, and a unique index allows one `HOLDING` run per key. After taking the lock, a start looks up its idempotency key again before it applies `concurrency`, so a repeated request gets the existing run.
3. A `WAITING` run is not given to a runtime. The claim query and the sweeper skip it, and `begin_run` refuses it. A signal to it is saved and sent after it gets the key. Cancel ends it directly in the database. It does not count towards the scope's pending limit. Whatever writes a terminal status, including the reconciler, gives the key to the oldest waiting run in the same transaction and starts it after commit. A run that ends marked for attention (`COMPENSATION_FAILED`, `RUNTIME_LOST`, or failed at or after `no_return`) keeps the key until an operator releases it. A periodic check promotes a waiting run whose key has no holder.
4. `latest` ends the run it replaces with `SUPERSEDED`. `queue` allows 100 waiting runs per key; more are refused with `KEY_QUEUE_FULL`, and an event is recorded for replay.
5. Children of a sub-workflow step neither take nor wait for a key. A flow with `queue` or `latest` cannot run synchronously.
6. Lock order: the row of the run that is ending, then the key, then rows of waiting runs. Any change to a `WAITING` run takes the key first, then its row, and reads `key_state` again.
7. Actions that change a record compare its version in the update. A mismatch is reported as `CONFLICT`. Flows cannot contain cycles, so `on_error` routes it to a second read-and-write pair or to a person. Step templates with risk `WRITE` state how they do this.

## Alternatives

- **A lock in Redis.** It can expire while the run is still working, and is one more system that must be up.
- **Use Temporal's workflow id as the lock.** Works only on Temporal, and refuses the second start instead of queueing it.
- **Hold a database lock for the whole run.** Runs can last days.
- **One Kafka partition per record.** Orders the starts, not the work that follows.

## Consequences

- A run that waits for a person holds its key for that long. Such flows should use `latest`, or hand the wait to a separate flow.
- Host code that starts several `queue` flows in one transaction must start them in key order, or Postgres may stop one of them as a deadlock.
- The key is per flow. Different flows, and sub-workflow children, can still meet on one record; the version check covers them.
- The engine cannot force an action to check a version. Review of the action must.

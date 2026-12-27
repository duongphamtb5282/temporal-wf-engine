# ADR 0054: Continuing after a runtime outage

**Tags:** temporal, resilience, recovery, timeouts

Status: Accepted by the user on 2026-12-26. Date: 2026-12-26. Mode: Fast path. Trade-offs: TO-117 to TO-119. Replaces point 7 of ADR 0040.

## Context

After an outage, Temporal replays history and continues at the first step without a result. Receipts cover actions that committed but could not report. Three cases were left open. An unsafe request that was answered but not reported was treated as unknown. Timers that expired during the outage fire before the sweeper delivers saved signals, so an approval given on time could be lost. Runs whose deadline passed during the outage would all fail and undo their work at once.

## Decision

1. Every request that can change something (not GET, HEAD or OPTIONS) commits a `SENT` receipt before sending and `DONE` with the saved values after the answer. A repeated attempt returns a `DONE` receipt. If it finds `SENT`, an idempotent request, PUT or DELETE is sent again and stays uncertain until it succeeds. For an unsafe request the receipt changes to `UNKNOWN`, `confirm` is tried, and the request is never sent again. The first attempt can only change `SENT` to `DONE`, so a late answer cannot overwrite `UNKNOWN`. Because an unsafe request cannot be sent twice, Temporal may retry the activity 6 times like any other.
2. If saving the answer fails, the worker still returns it to Temporal.
3. Before it takes a signal timeout, a join timeout or the run deadline, the workflow calls `check_wait`. It returns a cancel if there is one; for a signal wait, the oldest unseen signal with the awaited name saved before the wait's deadline; for a join or the run, a later limit; otherwise "expired". The Postgres runner already looks for a signal first, but accepts late ones. New versions use the saved time on both runtimes.
4. The sweeper probes each runtime every 10 seconds and records outages in `RuntimeOutage`. When a run deadline or join timeout expires, `check_wait` adds the outage time since the run or fork started that has not been added before, up to 24 hours in total. An outage that is still open counts until now. A child's limit is its parent's extended deadline, so a child started after an outage gets the same time.
5. The sweeper re-sends at a limited rate, fairly between scopes.

## Alternatives

- **Fall back to the Postgres runner during an outage.** Two runtimes could execute one run (AD-2).
- **Pause all timers.** Temporal has no such switch for a whole namespace.
- **Let operators extend deadlines.** Workers resume as soon as Temporal is back, before anyone can act.

## Consequences

- Two extra commits for each request that can change something, and one extra activity for each expired wait.
- A run can last up to 24 hours longer than its declared limit. Clean-up jobs and version removal (AD-13) must allow for it.
- A request cut off between sending and saving stays uncertain. `confirm` or the undo step settles it.
- An outage of the workers alone is not recorded and extends nothing.

# ADR 0043: Run graph view

**Tags:** ui, api, observability

Status: Accepted by the user on 2026-12-26. Date: 2026-12-26. Mode: Fast path. Trade-offs: TO-80, TO-81. Builds on ADR 0023.

## Context

Operators see a run today as a table of steps. They need to see where a run is on the flow graph, live, whichever runtime executes it. The Temporal UI shows workflow events, not the author's steps, and bypasses our permissions.

## Decision

1. The engine adds `GET runs/<id>/graph/`. It joins the published definition the run is pinned to with the run's state, and returns nodes, edges and status in one document.
2. The response has the same shape for both runtimes and for open and closed runs. The source is step rows on Postgres, the query on open Temporal runs, and the trail on closed ones.
3. Reading requires the run's scope and either `rule_engine.author` or `rule_engine.operate`.
4. Compensation is shown on the node it undoes, not as an edge.
5. The document holds no variables, inputs, outputs or request bodies. Errors show code, category and redacted detail.
6. The console polls every 2 seconds with an ETag while the run is open and the tab is visible. It stops at a terminal status.
7. A `for_each` step is one node with counts of its items by state. Opening it lists its items, in pages.
8. A new read-only component uses `@foblex/flow`, which the console already has. The designer canvas is not reused, because it is tied to editing. Positions are computed from the edges.
9. Status is shown by icon and text as well as colour, and a step list gives the same information to keyboard and screen-reader users.
10. Run actions stay as they are: cancel and requeue on the run page. None are added to the graph.

## Alternatives

- **Embed the Temporal UI.** Shows events instead of steps, and encrypted data.
- **Server-sent events.** Faster updates, but long-lived connections on web pods.
- **Use the designer's saved layout.** Missing for flows published by API, and stored in block form rather than steps.

## Consequences

- One API works for the console, mobile and support tools.
- Up to 2 seconds of delay. Pure steps finish too fast to be seen running.

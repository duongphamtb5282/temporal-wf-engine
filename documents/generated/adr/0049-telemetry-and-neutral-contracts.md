# ADR 0049: Telemetry and neutral contracts

**Tags:** monitoring, tracing, opentelemetry, api

Status: Accepted by the user on 2026-12-26. Date: 2026-12-26. Mode: Fast path. Trade-offs: TO-101, TO-102. Extends ADR 0022 decision 3 and ADR 0020 decision 4.

## Context

The engine accepts and sends W3C trace context and can export spans through a hook. It has no metrics. The user wants one generic engine: a library first, ready to become a service.

## Decision

1. A `METRICS` hook joins `TRACE_EXPORTER`. Both do nothing by default. The `otel` extra implements them with OpenTelemetry, which Prometheus and most vendors can read.
2. One trace covers the whole path: caller or event, run, steps, outbound calls, published messages and child runs. A Kafka event continues the trace in its headers. A CDC event has none, so its run starts a new trace that records the topic position.
3. Spans are the engine's own, the same on both runtimes. Temporal's tracing plugin stays off; its documentation calls it experimental and it would duplicate our spans.
4. Metric labels come from a fixed list with few values. Run ids and scopes are never labels.
5. Three views: a business view in the console (runs, outcomes and duration per flow, from daily rollups), an operations dashboard, and alerts on symptoms.
6. The HTTP API is described by a committed OpenAPI file, and the definition by a JSON Schema. CI fails if they are out of date or if the core imports a host.

## Alternatives

- **Prometheus client in the core.** A dependency for every host, and hosts on other systems gain nothing.
- **Temporal metrics only.** They describe workers and queues, not flows, and miss Postgres runs.
- **Build the service now.** Adds deployment, login and tenant management before a second product needs it.

## Consequences

- Hosts must run a metrics and trace backend. Without one, only the console's business view is available.
- Moving to a service later needs no change to flows or clients, but custom actions would have to become requests.

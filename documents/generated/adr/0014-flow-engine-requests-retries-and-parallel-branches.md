# Flow engine: configurable requests, retries, parallel branches

**Tags:** flows, rule engine, api, resilience, security

ADR 0013 defines flows as typed, bounded, versioned definitions. This ADR adds what makes the engine generic: calling any REST or GraphQL service from configuration, surviving flaky upstreams, and running independent calls side by side.

Operators want to say "call this service with this method and payload, and retry like this" without a deploy. The upstream should also be able to steer retries, for example by asking the caller to wait. Independent calls should not wait for each other. All of this has to hold with many pods, a shared database, and a broker that can deliver a task twice.

## Decision

1. **Calls are configuration.** A request step describes a REST call (method, path, query, body) or a GraphQL call (document, variables). The host and credentials come from an admin-managed connector that the step refers to by name. A flow never contains a host or a secret.
2. **Retries are a per-step policy, and the upstream can steer them.** A step sets the number of attempts, the backoff, which failures to retry, and where a delay may come from, including the `Retry-After` header and a field in the response body. A response can also trigger a retry, which is how a flow polls a job. Retrying a call that may have side effects needs an explicit declaration that it is safe.
3. **Independent calls run in parallel branches that join.** A parallel step starts named branches. The join waits for all of them, the first, or a minimum number. Branches cannot see each other's data; results are merged under their branch name at the join.
4. **Waiting and joining are recorded in the database, and the queue only triggers them.** A retry delay or a join deadline is a row the system can find again. A lost or duplicated message cannot lose a run or run it twice. Flows that retry or fork run asynchronously.

## Alternatives

Raw URLs in flow definitions are the simplest for authors and put hosts and request targets under the control of anyone who can edit a flow. We keep a full-URL option as an open question.

Celery's own retry as the only mechanism loses scheduled work when a pod dies and cannot represent an API-supplied delay beyond the broker's maximum delay.

Running parallel branches on threads inside the request ties up a web worker and shares database connections across threads. It is deferred.

Shared variables across branches avoid a merge step and create write races.

## Consequences

Operators need a connector before they can call a service. Rotating a credential changes the connector and takes effect for flows already published.

A flow that retries or forks cannot answer in the same request. Clients poll the run or listen for the completion event.

The engine stores attempt metadata (status code, duration, delay) and never request or response bodies.

An upstream outage can cause many retries at once. Jitter and attempt limits reduce this; a per-connector circuit breaker is deferred.

Nested parallel steps and fan-out over a list are not part of the first version.

# Flow engine: typed payloads, allowlisted actions, bounded runs

**Tags:** flows, rule engine, api, security, observability

Operators need to change business logic (a decision, a calculation, which service to call) without a deploy. The health-care `rules-service` does this with rules, steps, and flows stored as data. It works, but three things stop us from copying it: it evaluates stored formula text as code, it calls any method by name on any registered service, and a client has no way to learn what payload a flow expects.

Saleor already runs as many identical pods against one shared Postgres. A flow engine here must be stateless, bounded, and safe when the broker delivers a task twice.

## Decision

1. **One definition model, immutable versions.** A flow is a named set of typed steps with its routing on each step. Publishing creates a version that never changes. A run records the version it used, so it can be explained and replayed. The three health-care shapes (single rule, multi-step rule, flow) collapse into this one.
2. **The flow declares its own payload.** Each flow defines its input fields and its output. A client reads that contract from the API, sends one payload, and gets one result. Bad input is rejected before any step runs. GraphQL is the contract; a REST adapter is deferred.
3. **Steps can only do allowlisted things.** A step calls a registered, typed action or a named connector. Formulas are parsed by a restricted evaluator, never executed as code. Flow data never holds a raw URL or a secret.
4. **A run is bounded and does not hold the database.** Every run has a step limit and a deadline. No database transaction stays open across an outbound call. Short runs answer in the request. Long runs go to a dedicated Celery queue and are claimed so a redelivered task cannot run twice. A step that fails is routed by error code to an explicit step. Undoing earlier side effects is covered by declared compensation (ADR 0015).

Builds on ADR 0012: every run and every step carries the trace id.

## Alternatives

Copying the health-care engine as-is keeps the code we already have and keeps its code-execution path.

A third-party rule library (`simpleeval`, CEL) saves writing an evaluator and adds a dependency whose sandbox we do not control.

Normalized step and route tables allow querying by step, which nothing needs, and make immutable versions harder.

A REST-first API suits non-GraphQL callers, and duplicates the authentication and permission checks Saleor already does in GraphQL.

## Consequences

New business logic that needs code becomes a registered action, so it ships with a deploy and a review. Flows that only decide, calculate, and route need no deploy.

Flows are acyclic in the first release. Loops can come later with an explicit iteration cap.

Existing health-care definitions need a one-time conversion. The mapping is in the design document.

Flows belong to a site, resolved with `Site.objects.get_current()`, so one process can serve several sites without mixing their flows.

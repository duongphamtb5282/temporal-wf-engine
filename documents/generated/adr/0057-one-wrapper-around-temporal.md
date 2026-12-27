# ADR 0057: One wrapper around Temporal

**Tags:** runtime, temporal, dependencies, boundaries

Status: Accepted by the user on 2026-12-26. Date: 2026-12-26. Mode: Fast path. Trade-offs: TO-125. Extends ADR 0039 and ADR 0042.

## Context

ADR 0039 puts Temporal in its own package behind the runtime port, and AD-12 keeps users away from the cluster. Neither says what may cross the port, and nothing checks it. One direct `Client.connect` in a view, or one `except RPCError` in the service, would tie the engine to Temporal and skip the permission check, the saved row and the encryption that the wrapper adds.

## Decision

1. `temporalio` is imported only inside `rule_engine_temporal` and in tests. The engine, host projects, actions and the console never import it.
2. The engine reaches Temporal only through the port: `start`, `signal`, `cancel` and `describe`. The Postgres runner implements the same port.
3. Port methods take and return engine types. No `temporalio` type, workflow handle or task queue name appears in a signature, an API answer or an error message.
4. `client.py` is the only module that opens a connection. It applies TLS, the codec, the namespace and the 1 second limit. The sweeper and the worker command get their connection from it.
5. `client.py` turns every SDK error into an engine error: `RuntimeUnavailable` (try again), `RunClosed` (already ended) or `RuntimeMisconfigured` (a retry cannot help, such as a refused certificate or an unknown namespace). The sweeper keeps the row in all cases. For the last one it raises an alert at once.
6. Actions receive the engine's own context object, the same on both runtimes. An action that needs a Temporal feature is a request to change the engine, not a reason to import the SDK.
7. An import check in `scripts/check.sh` fails the build when a rule above is broken, also through another module. The core tests run in an environment without `temporalio`.

## Alternatives

- **Call the SDK directly where needed.** Less code at first. Every caller would then have to repeat the permission check, the saved row, the encryption and the error handling.
- **Wrap each SDK class one by one.** A second SDK to maintain, with no gain: `workflow.py` and `activities.py` have to be written against the real SDK, because its sandbox and replay depend on it.
- **Rely on review.** An import is easy to miss in a large change, and a check costs seconds.

## Consequences

- An SDK upgrade touches one package.
- Hosts that use only Postgres never install `temporalio`.
- The port can be tested with a fake runtime, without a cluster.
- A new Temporal feature takes longer to reach the engine, because the port has to grow first.
- The wrapper does not make Temporal free to replace. Open runs keep their history in the cluster and must finish there (AD-2). What stays portable is the flow format, the API, the actions and the meaning of a flow.

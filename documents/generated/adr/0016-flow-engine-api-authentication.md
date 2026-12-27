# Flow engine: authentication of API calls

**Tags:** flows, rule engine, security, api

ADR 0014 lets a flow call REST and GraphQL services from configuration, with host and credentials held by a connector. It did not say how credentials are chosen, stored, or sent, and ADR 0015 added triggers that start runs with no person present.

Every call out must carry the right credential. Every call in must prove who is calling. A credential must not be readable by the people who write flows.

## Decision

1. **Credentials belong to the connector, and the engine adds the header.** A connector has named auth profiles. A step picks one by name and cannot carry a credential or set the `Authorization` header. Doing without auth must be written out as an explicit `none` profile.
2. **A small fixed set of auth types.** None, bearer token, basic, API key in a named header, OAuth2 client credentials with a shared token cache, request signing with HMAC, and calls signed by Saleor itself. Credentials in query strings and forwarding the caller's own token to a third party are not supported.
3. **Secrets are write-only and encrypted.** A value can be set and replaced but never read back. It is encrypted with keys held outside the database, and it never appears in flow definitions, run records, logs, traces, or API responses. Creating connectors and secrets needs its own permission, separate from writing flows.
4. **No entry into the engine is anonymous, and runs act as someone.** Clients use Saleor's existing bearer tokens. Inbound webhooks use a secret token plus a signed timestamp. A run started by a trigger acts as a named app, whose permissions limit what the run can do. When a waiting run resumes, the engine checks that its requester still exists and still has the permissions needed.

## Alternatives

Letting a step set its own headers is simple for authors and puts credentials into definitions that are versioned, exported, and shown in manifests.

Forwarding the caller's token reuses existing identity and sends a credential to a third party and lets a flow act with authority its author never reviewed.

Keeping secrets only in deployment configuration is safe and needs a deploy to add a connector, which defeats configuration-driven calls.

Storing secrets in plain database columns is the simplest and exposes them to every backup and every reader of the table.

## Consequences

Operators need a connector administrator to add a service. Flow authors cannot see or change credentials.

The engine takes on key management. Losing the keys loses the secrets, and rotating keys is a supported operation.

OAuth2 tokens live in the shared cache, so the cache must be private.

Triggers cannot run as a person. A trigger needs an app, and enabling it fails if that app lacks a permission the flow requires.

A flow that waits for days stops if its requester is deactivated. That is intended.

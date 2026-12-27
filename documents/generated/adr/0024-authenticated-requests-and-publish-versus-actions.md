# Authenticated API calls and publish versus a method call

**Tags:** security, authoring, fire-and-forget

Status: Proposed. Mode: Fast path. Refines ADR 0014 (connectors) and ADR 0023 (publish outbox).

Most outbound APIs require authentication. A flow author must not paste a token into a step. A publish step must not name a Python method.

## Decision

1. **The connector owns credentials. The step only names a profile.** Profiles already exist: `bearer`, `basic`, `api_key_header`, `oauth2_client_credentials`, `hmac`, and `none`. The secret is a `token_ref` / `password_ref` / `client_secret_ref` resolved at send time. The definition, the UI, logs, and step rows never store the secret.

2. **Authentication is required unless the connector opts out.** Add `require_auth` on `FlowConnector`, default `true`. A request step whose connector requires auth must set `auth` to a profile name that exists and is not `none`. A connector that serves a public API sets `require_auth` to false. `[ASSUMPTION]` one profile named `default` is enough for Saleor; the step may omit `auth` and the engine uses `default` when that profile exists and is not `none`.

3. **The UI never has a token field.** Connector setup (admin, not the flow canvas) chooses the profile type and the secret name. The Call API block shows a select **Auth** filled from `catalog.connectors[].auth_profiles`. The select defaults to `default`. Saving a block against a connector with no usable profile is a validation error: `request "<name>": connector "<connector>" requires an auth profile`.

4. **Publish stays a broker message. A method call is an action step.**
   - **Publish** (`type: publish`): topic from `PUBLISH_TOPICS`, payload, key. The step writes `FlowOutbox`. The host `MESSAGE_PUBLISHER` delivers it (Kafka produce, or a host function). The flow does not name that function.
   - **Call a method** (`type: action`): `Class.method` from the allowlist, with arguments. Use this when the next thing is code in this process. `detach` starts a child run and does not wait; it is not a broker message.
   - Do not add `method` to the publish step. That would let a stored definition call arbitrary code, which the allowlist exists to prevent.

5. **Topic to method, when needed, is host config.** If one topic should end in a local method, the publisher hook switches on `message.topic` and calls an allowlisted function. That map is code or admin config, not a field on the block. Consumers still dedupe on `message-id`.

## Alternatives

Put `Authorization` on the step headers: authors can leak tokens into the definition and into step rows. Those header names are already forbidden.

Make publish call `Class.method` directly: one block for both cases; a crash after the call and before the step commit double-invokes the method, and the author can pick any registered method as "fire and forget" without the outbox.

Require a token in the designer: simplest screen; secrets land in `FlowVersion.layout`.

## Consequences

Existing connectors with an empty `auth_profiles` fail validation once `require_auth` defaults to true. The `saleor` connector needs a `default` bearer profile whose `token_ref` points at a `FlowSecret` before `load_order` can be published. `[ASSUMPTION]` that token is a Saleor app or staff token created outside the designer.

Anonymous connectors must set `require_auth` false on purpose. A missing flag is not anonymous.

The publisher hook is the only place that turns a topic into a method. The designer keeps two blocks: **Publish event** and **Class.method**.

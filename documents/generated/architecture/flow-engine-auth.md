# Flow engine — authentication of API calls

Status: Proposed. Mode: Fast path. Extends `flow-engine-requests-retry-parallel.md` (section 2.1 connectors) and `flow-engine-reference-review.md` (section 4 triggers). Decision: `docs/adr/0016-flow-engine-api-authentication.md`. Trade-offs: TO-25 to TO-28.

## 0. Purpose

Every call the engine makes must carry the right credentials, and every call into the engine must prove who is calling. The earlier design said only "auth from the connector" and forbade an `Authorization` header in steps. This document makes that concrete.

Two directions:

- **Outbound.** A `request` step calls a REST or GraphQL service. The engine adds the auth header.
- **Inbound.** A client, a webhook, or a signal sender calls the engine. The engine checks the caller.

## 1. Outbound: auth profiles on connectors

A connector holds one or more named **auth profiles**. A step picks a profile by name. A step never carries a credential and never sets `Authorization`.

```json
{
  "name": "crm",
  "base_url": "https://crm.example.com",
  "auth_profiles": {
    "default": {"type": "bearer", "secret": "crm-token"},
    "write": {
      "type": "oauth2_client_credentials",
      "token_url": "https://auth.crm.example.com/oauth/token",
      "client_id": "flows",
      "secret": "crm-client-secret",
      "scopes": ["customers:write"],
      "audience": "crm"
    }
  }
}
```

```json
"update_customer": {
  "type": "request", "connector": "crm", "auth": "write",
  "kind": "rest", "method": "PATCH", "path": "/customers/{id}",
  "path_params": {"id": "$.input.customer_id"},
  "body": {"tier": "$.vars.tier"},
  "next": "done"
}
```

- `auth` is optional and defaults to `default`.
- A connector with no profile named `default` makes `auth` required.
- An unauthenticated profile must be written out: `{"type": "none"}`. Silence never means "no auth".
- Publishing checks that the profile exists on the connector. The engine checks again on every call, because connectors can change after publish.
- Auth profiles apply to REST and GraphQL steps alike.

### 1.1 Profile types

| Type | What the engine sends | Fields |
| --- | --- | --- |
| `none` | Nothing | none |
| `bearer` | `Authorization: Bearer <secret>` | `secret` |
| `basic` | `Authorization: Basic base64(username:secret)` | `username`, `secret` |
| `api_key_header` | `<header_name>: <prefix><secret>` | `header_name`, `prefix` (optional), `secret` |
| `oauth2_client_credentials` | `Authorization: Bearer <access token>` fetched from the token endpoint | `token_url`, `client_id`, `secret`, `scopes`, `audience`, `allowed_token_hosts` |
| `hmac` | Timestamp and signature headers computed over the request | `secret`, `signature_header`, `timestamp_header` |
| `saleor_signed` | A short-lived token or signature made with Saleor's own key | `mode` (`jwt` or `jws`), `audience` |

`header_name` for `api_key_header` must match `^[A-Za-z0-9-]{1,64}$` and may not be `Host`, `Cookie`, `Content-Length`, `Transfer-Encoding`, `Proxy-Authorization`, or `Authorization` (use `bearer` or `basic` for that).

### 1.2 OAuth2 client credentials

- Tokens are fetched with `saleor.core.http_client.HTTPClient`, with a timeout and a response size cap, and are cached in the shared cache (Valkey or Redis). Key: `flow-oauth:<site>:<connector>:<profile>:<hash of scopes and audience>`. TTL: `expires_in` minus 60 seconds.
- The token endpoint must be on the connector's host or on `allowed_token_hosts`. Private-IP filtering applies. This stops a profile from pointing the engine at an internal address.
- **No stampede, no sleeping.** The first caller takes a short lock (`cache.add`). A caller that finds the lock held and no token treats the attempt as `UNAVAILABLE`, and the run parks and retries through the normal retry path.
- **401 handling.** A `401` from the upstream drops the cached token, fetches a new one, and repeats the call once in the same attempt. This refresh is not counted as a retry and happens at most once per attempt. A second `401` or any `403` is `FORBIDDEN`, which is terminal.
- The token is never written to the database, a log line, or a span. Only the shared cache holds it. [ASSUMPTION] the cache is not a public store.

### 1.3 HMAC

For partner APIs that verify a signature instead of a token.

- Signed string: `<timestamp>.<METHOD>.<path and query>.<hex SHA-256 of body>`.
- Headers: `timestamp_header` (default `X-Flow-Timestamp`) and `signature_header` (default `X-Flow-Signature`) with value `sha256=<hex HMAC-SHA256 of the signed string>`.
- The receiver rejects timestamps older than its window. SHA-256 is the only algorithm.

### 1.4 Saleor-signed calls

For services that already trust Saleor, such as apps and internal microservices.

- **`jwt`.** `Authorization: Bearer <JWT>` created with `JWTManager.encode`. Claims: `iss` (the Saleor issuer), `aud` (the profile's `audience`), `sub` (`flow:<site>:<flow slug>`), `run` (the run pk), `type` (`flow_service`), `iat`, `exp` (60 seconds). Receivers verify it against Saleor's JWKS.
- **`jws`.** The same detached signature Saleor uses for webhooks (`Saleor-Signature`, `Saleor-Domain`), so a receiver that already verifies Saleor webhooks verifies flow calls with the same code.
- A flow token must never be accepted as a Saleor access token. The `flow_service` type and the audience are there for that reason, and a test proves every authentication path in Saleor rejects it (section 6).

### 1.5 Headers a step may and may not set

- A step's `headers` may set only non-secret headers. Forbidden: `Authorization`, `Proxy-Authorization`, `Cookie`, `Host`, `Content-Length`, `Transfer-Encoding`, and the header names used by the selected profile.
- A connector's `default_headers` are non-secret and apply to every call.
- `Idempotency-Key` is added by the engine when the connector's `idempotency_header` is set.

### 1.6 Failure meanings

| Upstream result | Category | Retried |
| --- | --- | --- |
| `401` after one refresh (or any `401` for static types) | `FORBIDDEN`, code `upstream.unauthorized` | No |
| `403` | `FORBIDDEN`, code `upstream.forbidden` | No |
| Token endpoint 5xx, timeout, or lock held | `UNAVAILABLE` | Yes, by the step's retry policy |
| Token endpoint 4xx | `FORBIDDEN`, code `upstream.auth_misconfigured` | No |
| Secret missing or undecryptable | `INTERNAL`, code `flow.secret_unavailable` | No |

Auth failures are logged with the connector and profile names and counted in metrics. They are not persisted as extra rows. An operator sees them through the run's error code and through `flowConnectorTest`.

## 2. Secrets

### 2.1 Storage

A new `FlowSecret` model, per site.

| Field | Meaning |
| --- | --- |
| `site` FK, `name` | Unique `(site, name)` |
| `ciphertext`, `key_id` | Encrypted value and which key encrypted it |
| `created_at`, `rotated_at` | Dates only |

- Encryption uses `cryptography` (already a dependency through `jwt_manager`). Keys come from `FLOW_SECRET_KEYS`, a list supplied by the deployment's secret store. The first key encrypts and all keys decrypt, so keys rotate without downtime. Keys are never in the database.
- `flowSecretSet(name, value)` is write-only. No query or mutation returns a value, a prefix, or a length. A query returns `name`, `rotatedAt`, and which connectors use it.
- A secret in use by a connector profile cannot be deleted.
- A `SecretProvider` interface (`get(site, name) -> str`) has two backends: `db` (default) and `env` (infrastructure-managed, `{"provider": "env", "name": "CRM_TOKEN"}` in the profile, read from `FLOW_ENV_SECRETS`). External secret managers can be added behind the same interface later (X15).
- Plaintext lives only in memory for the duration of one call. There is no process-level cache of plaintext.

### 2.2 Where a secret must never appear

Flow definitions, versions, manifests, `FlowRun`, `FlowStepRun`, `FlowBranchRun`, GraphQL responses, logs, spans, error messages, and webhook event payloads. Request and response bodies are not stored at all (section 2.4 of the requests design). A test searches all of these for the secret after a run.

### 2.3 Separation of duties

| Permission | Allows |
| --- | --- |
| `MANAGE_FLOWS` (new) | Create and publish flows. Pick a profile by name |
| `MANAGE_FLOW_CONNECTORS` (new) | Create connectors and profiles, set secrets, run `flowConnectorTest` |
| Flow's `run_permission` | Execute a flow |

A flow author cannot read, set, or change a credential, and cannot add a host. Both new permissions go through `PermissionsField` and are given to no group by default.

## 3. Inbound: who may call the engine

| Entry | Authentication | Authorization |
| --- | --- | --- |
| `flowExecute`, `flowRun`, `flow` queries (GraphQL) | `Authorization: Bearer <user JWT or app token>` — Saleor's existing mechanism | Flow's `run_permission`; management needs `MANAGE_FLOWS` |
| `flowSignalSend` (GraphQL) | Same bearer token | The signal's `send_permission` |
| Inbound webhook trigger `POST /flows/hooks/<token>/` | Token in the path (32 random bytes, stored hashed) plus `X-Flow-Timestamp` and `X-Flow-Signature` | The trigger's `run_as_app` |
| Schedule and Saleor-event triggers | Internal | The trigger's `run_as_app` |

Client call:

```http
POST /graphql/ HTTP/1.1
Authorization: Bearer eyJhbGciOi...
Content-Type: application/json
```

Inbound webhook call:

```http
POST /flows/hooks/Qm9vbQ.../ HTTP/1.1
Content-Type: application/json
X-Flow-Timestamp: 1760690000
X-Flow-Signature: sha256=<hex HMAC-SHA256 of "<timestamp>.<raw body>" with the trigger's secret>
Idempotency-Key: order-1042-created
```

Rules:

- No flow entry is anonymous. A request with no valid credential is refused before anything is parsed beyond the headers.
- A webhook with a timestamp outside a 5-minute window, a bad signature, an unknown token, or a body over the size cap gets a `4xx` and starts nothing. The response never says which check failed.
- **Runs act as someone.** A GraphQL run records the requester (user or app pk). A trigger run must name a `run_as_app`, never a user. The app's permissions bound the run: the engine checks the flow's `run_permission` and each action's permission against that app. Enabling a trigger fails if the app lacks a permission the manifest requires.
- **Authority is rechecked on resume.** When an async run is claimed again after a wait, the engine checks that the requester still exists, is active, and still holds the permissions the next actions need. If not, the run fails with `FORBIDDEN`, undoes completed steps if declared, and stops. This is one check per claim, not per step.
- **Forwarding the caller's token to an upstream is not supported.** It would leak a token to a third party and let a flow act with more authority than its author reviewed.

## 4. Data model changes

| Model | Change |
| --- | --- |
| `FlowConnector` | `auth_profiles` JSONB, validated by a typed (pydantic) union per `type`. Contains secret names only. Replaces `auth_type` and `secret_ref` from the requests design |
| `FlowSecret` | New, section 2.1 |
| `FlowTrigger` | New field `run_as_app` FK (required), `signing_secret` name, `token_hash` |
| `FlowRun` | `requested_by_user` / `requested_by_app` as before. Trigger runs set `requested_by_app` |
| `FlowVersion.manifest` | Per request step: the auth profile name and type. Never a secret name's value |

New tables follow the anonymizer rule: a secret value is not personal data; user and app references are ids only, `on_delete=PROTECT`.

## 5. Security summary

| Boundary | Threat | Control |
| --- | --- | --- |
| Flow author | Reads or redirects credentials | Secrets write-only; authors can only name a profile; separate connector permission |
| Step headers | Overrides auth or smuggles requests | Forbidden header list, including the selected profile's headers |
| Token endpoint | SSRF, token theft | Host restriction, private-IP filter, no redirects, size cap, cache not DB |
| Stolen flow token | Replayed against Saleor | `type: flow_service`, audience, 60-second life, rejected by every Saleor auth path |
| Inbound webhook | Forgery, replay, flood | Hashed token, HMAC, 5-minute window, size and rate limits |
| Long-lived run | Authority outlives the user | Recheck on every claim |
| Logs and traces | Secret leakage | No bodies stored; header values never logged; test scans all sinks |

## 6. Tests

- Outbound headers, asserted exactly against a stub server on a `*.test` host: bearer, basic, api key (custom name and prefix), HMAC (fixed test vector), Saleor JWT claims (`iss`, `aud`, `sub`, `run`, `type`, `exp`), Saleor JWS verifies with the webhook verification code.
- A step cannot set `Authorization` or the profile's header; each is rejected at publish with the exact message.
- Missing profile at publish and at call time; connector with no `default` and a step with no `auth`.
- OAuth2: token cached and shared across two workers; refreshed once on `401`; second `401` is `FORBIDDEN`; token host outside the allowlist rejected; lock held parks the run and retries with no sleep; token never in the database, logs, or spans.
- Secrets: `flowSecretSet` then every query and mutation response, run row, step row, manifest, caplog, and span contains no value; rotation takes effect on the next attempt; key rotation (old key still decrypts); delete blocked while referenced.
- A `flow_service` JWT is rejected by every Saleor authentication path (GraphQL, webhook, dashboard).
- Authorization on each new query and mutation for the four client types: unauthenticated, non-staff, staff without the permission, staff with it. Each denial also asserts no secret, connector, or run row changed and no outbound call was made. `MANAGE_FLOWS` alone cannot set a secret.
- Inbound webhook: valid call; bad signature; old timestamp; replayed timestamp with a repeated delivery id; oversized body; unknown token; none of the failures reveals which check failed.
- Trigger `run_as_app`: enabling fails when the app lacks a manifest permission; a run uses only that app's permissions.
- Resume: a deactivated requester fails the run with `FORBIDDEN` and triggers compensation.

## 7. Decisions register (changes)

| ID | Decision | Status |
| --- | --- | --- |
| D13 | Auth from connector profiles; steps pick a profile, never carry credentials (ADR 0016 #1) | Proposed |
| D14 | Seven profile types; no query-parameter auth, no forwarding of caller tokens (ADR 0016 #2) | Proposed |
| D15 | Secrets write-only, encrypted, behind a provider interface; separate connector permission (ADR 0016 #3) | Proposed |
| D16 | No anonymous entry; runs act as a named app or user and are rechecked on resume (ADR 0016 #4) | Proposed |
| A9 | [ASSUMPTION] Upstreams use one of the seven types. mTLS client certificates are not needed yet | Open |
| A10 | [ASSUMPTION] The deployment supplies `FLOW_SECRET_KEYS` from its secret store, and the shared cache is private | Open |
| X14 | Deferred: mTLS client certificates. Revisit when an upstream requires them | Deferred |
| X15 | Deferred: external secret managers (Vault, cloud). The provider interface is ready; revisit when operators need them | Deferred |
| X16 | Declined: credentials in query strings (they land in logs and proxies) and in URLs | Declined |

## 8. Phasing (changes)

| Phase | Auth scope |
| --- | --- |
| 2a | Connectors with `none`, `bearer`, `basic`, `api_key_header`; `FlowSecret` with `db` and `env` providers; new permissions; run-as and recheck on resume |
| 2b | `oauth2_client_credentials`, `hmac`, `saleor_signed`; `flowConnectorTest`; signed inbound webhooks |

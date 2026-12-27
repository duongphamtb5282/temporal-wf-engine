# ADR 0042: Temporal security boundary

**Tags:** security, multi-tenancy, encryption, access

Status: Accepted by the user on 2026-12-26. Date: 2026-12-26. Mode: Fast path. Trade-offs: TO-78, TO-79.

## Context

Temporal stores every workflow input, result and error. Anyone who can reach its frontend can start, signal or stop workflows. Neither may weaken the engine's scope and permission checks.

## Decision

1. A payload codec compresses and then encrypts every payload with AES-256-GCM, with the key id in the payload metadata. Failure messages and stack traces are encrypted as well. Namespace and workflow id are bound as associated data where the SDK exposes them, so a payload copied from another run does not decrypt. A process without a key does not start.
2. The key ring is separate from the one for connector secrets. Keys belong to a cell. Rotation takes two releases: add the new key everywhere for decryption only, then make it active. Rotate at least every 3 months, because random AES-GCM nonces limit one key to about 4 billion encryptions, which 50 million runs a month would reach in about 6 months. A key is retired after the longest run plus Temporal retention.
3. Workflow ids and search attributes hold only the run id, scope id, flow slug and runtime name.
4. Connector secrets are read inside the activity. They never enter arguments, results, errors or logs.
5. Each activity loads the run by id and scope, binds the host's tenant context, and reloads the principal before any forward effect. A revoked user's run fails at its next step. Its compensation still runs, as it does today, with scope still checked.
6. The frontend is private, uses mTLS, and has an authorizer that grants access per namespace. There is one namespace per environment. Certificates are issued per service.
7. The Temporal UI is for operators, on the internal network, behind SSO, read-only. No codec server runs, so it shows encrypted payloads. Product users only use the engine API.
8. Workers reach external services only through the existing connector allowlist and address checks (ADR 0021).

## Alternatives

- **One key per organisation.** Allows erasure by destroying a key, but needs a key lookup in the codec for every payload. Flow data holds ids only and history expires in 3 days.
- **One namespace per organisation.** Strong separation, but too many pollers and namespaces at our tenant count.
- **A codec server.** Convenient for support, but it can decrypt every tenant's data.

## Consequences

- A lost codec key makes open runs unreadable. Keys need backup and a restore test.
- Compression must come before encryption, since ciphertext does not compress.
- Finding M-02 (reading a run checks scope but not permission) must be fixed before the run graph ships.

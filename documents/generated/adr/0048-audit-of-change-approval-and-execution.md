# ADR 0048: Audit of change, approval and execution

**Tags:** audit, compliance, retention

Status: Accepted by the user on 2026-12-26. Date: 2026-12-26. Mode: Fast path. Trade-offs: TO-99, TO-100. Extends ADR 0020 decision 2, ADR 0021 decision 1 and ADR 0041.

## Context

Operator actions on runs are recorded today. Who wrote, changed or published a flow is not. The sealed run trail of ADR 0020 is designed but not built. The user wants the path and the reasons, without business values.

## Decision

1. Three append-only records: `FlowChangeEvent` for flows, predefined steps, triggers, sources, connectors and secrets; `FlowControlEvent` for operator actions; `FlowAudit` for finished runs.
2. For one run an auditor can follow: what started it (API caller, trigger with topic position, or parent run), the version and its hash, who wrote, submitted and approved that version, each step with result and time, and each decision with the case chosen and which checks were true.
3. No business values are stored. The record says which check failed, not the number that failed it.
4. The application's database role can insert and read these tables, not change or delete them. A separate maintenance role drops expired partitions.
5. Hourly anchors (ADR 0020) cover all three, and are copied to write-once storage. Without that copy, a database administrator could rewrite both the records and the anchors.
6. Reading needs `rule_engine.audit`. Exports are themselves recorded.
7. Retention stays as in ADR 0020: 13 months online, then archived files for up to 7 years. `[ASSUMPTION]`
8. Audit records keep ids as plain values. `FlowControlEvent` is deleted together with its run today, so that link must go before runs are purged after 7 days.
9. When a tenant is deleted, its drafts, runs, triggers and secrets go. Audit records, the versions they name and the anchors stay until retention ends. `[ASSUMPTION]`: legal must confirm this per region.
10. Flow versions and predefined step versions are kept as long as an audit record names them. `FlowVersion` must stop being deleted together with its `Flow`.

### Note from building it (T28, waits for approval at the gate)

- One anchor covers the whole database, not one scope as ADR 0020 decision 2 says. The rows of all scopes are saved by the same transactions, and one chain is enough to prove them.
- Which rows belong to an anchor depends on Postgres transaction ids, not on times. After missed hours, one anchor covers them all.
- A changed row is reported by record, month and anchor hour, not by its id, because an anchor holds no hash for each row.

## Alternatives

- **Also keep decision values, encrypted.** Explains more, but needs deletion rules for personal data. The user chose not to.
- **Rely on application logs.** Not complete, not protected, and short-lived.
- **Rely on Temporal history.** Encrypted, kept 3 days, and missing for Postgres runs.

## Consequences

- An auditor can show that a refusal came from the credit limit check, but not the credit limit used. The source system has to provide that.
- Actor ids are personal references. They stay in the audit after a user is deleted, without name or email.

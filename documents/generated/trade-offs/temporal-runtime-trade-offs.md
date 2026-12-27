# Temporal runtime: trade-offs

Status: Accepted by the user on 2026-12-26. Date: 2026-12-26. Mode: Fast path. IDs continue from `flow-engine-trade-offs.md` (TO-69). Design: `../architecture/temporal-runtime.md`.

| ID | ADR | Choice | Rejected | We give up | We get | Revisit when |
| --- | --- | --- | --- | --- | --- | --- |
| TO-70 | 0039 | Temporal as a second runtime behind a port | Replace the Postgres runner; separate service; scale Postgres only | Two runtimes to keep equal | Small hosts need no cluster; existing flows, API and designer stay | One runtime carries under 5% of runs for 6 months (retire it) |
| TO-71 | 0039 | One interpreter workflow | Generate a workflow per flow | Interpreter changes need replay tests | Publishing a flow needs no deploy | Never expected |
| TO-72 | 0039 | Runtime fixed per run, named by cluster | Move runs between runtimes; automatic fallback | Old clusters must drain before removal, up to 30 days | No double execution; a wrongly sized cluster can be replaced | Never expected |
| TO-73 | 0040 | Postgres row first, then Temporal, with a sweeper | Start Temporal directly from the API | One extra write and a sweeper | Callers get 202 during a Temporal outage; no lost runs | Start rate makes the insert the limit |
| TO-74 | 0040 | Receipt per action and publish step | Require every action to be idempotent | One small write inside the action's own transaction | Exactly-once database effects, as authors have today | Every action is proven idempotent |
| TO-75 | 0040 | Unknown outcome fails the step for non-idempotent writes | Send again, as the Postgres runner does after a stale claim | Some runs fail that might have succeeded | No silent duplicate payment or order | Authors route the code the same way everywhere (add a default) |
| TO-76 | 0041 | Query for live state, one trail when closed | One row per step; read Temporal history from the UI | Live detail needs a running worker | Far less storage: ADR 0020 measured 249 bytes against about 2 KB per run (measure again with the added fields) | Product needs search across steps of open runs |
| TO-77 | 0041 | Keep `FlowRun` 7 days, trail for the audit period | Keep all run rows; partition `FlowRun` | Idempotency keys, input and variables are gone after 7 days | Hot table near 11.5M rows at 50M runs a month, no partitioning of a referenced table | Deletes fall behind, or callers retry after 7 days |
| TO-78 | 0042 | One codec key ring per cell | One key per organisation | No erasure by destroying a tenant key | Simple rotation; erasure through 3-day history expiry | Sensitive values enter flow state |
| TO-79 | 0042 | No codec server; operators use the console | Codec server for the Temporal UI | Operators see encrypted payloads in the Temporal UI | One less place that can decrypt everything | Support needs decrypted history more than weekly |
| TO-80 | 0043 | Poll every 2 s with an ETag | Server-sent events or websockets | Up to 2 s of delay | No long-lived connections on web pods | More than 500 people watch live runs at once |
| TO-81 | 0043 | Graph built from the published definition | Build it from the designer's saved layout | The picture can differ from the author's arrangement | Works for every flow, including those published by API | Authors ask for identical placement |
| TO-82 | 0039 | Self-hosted, separate Postgres for Temporal | Temporal Cloud; share the application database | We operate and upgrade a cluster | Residency per cell; no load on the application primary | Operating cost exceeds a Cloud quote, or no owner for on-call |
| TO-83 | 0039 | Postgres for Temporal persistence | Cassandra from the start | A write ceiling we have not measured | A database the team already runs | The load test misses its target at the 50M tier |
| TO-84 | 0041 | Postgres visibility | OpenSearch, which Temporal recommends for high volume | Slow operator search at volume | One less system | Visibility lag over 1 minute |
| TO-85 | 0040 | Cap worker-loss retries at 6, then settle the step with a void receipt | Retry forever; or give up without checking the receipt | One more activity and a rare extra write | A step that crashes its worker stops, and a committed effect is never misread as failed | `RUN_ABANDONED` appears for healthy steps |

TO-86 to TO-104, TO-109 to TO-111, TO-115, TO-116 and TO-120 to TO-124 are in `workflow-platform-trade-offs.md`.

| ID | ADR | Choice | Rejected | We give up | We get | Revisit when |
| --- | --- | --- | --- | --- | --- | --- |
| TO-105 | 0050 | Synchronous activities in threads, fixed slots | Async activities; resource-based slots | Fewer calls per process | Ordinary Django code is safe; connections stay bounded | Request steps use most of the worker cost |
| TO-106 | 0050 | One deployment per queue, two processes or more | One shared worker type | Six idle processes per cell | A slow service cannot delay other work | A cell stays under 1M runs a month (merge `effects` and `requests`) |
| TO-107 | 0050 | 60-second activity limit, no heartbeats | Long activities with heartbeats | Slow actions must be split | Lost workers found quickly; clean shutdown | Several actions need more than 50 seconds |
| TO-108 | 0050 | Version switching with replay checks | Worker Versioning | We manage old behaviour in code | No old workers kept for 30 days | See the spine's deferred list |
| TO-112 | 0052 | Undo steps that may have happened | Undo only confirmed steps, as today | Undo calls for things that never happened | No forgotten charge or order | Services often reject such undo calls (require `confirm`) |
| TO-113 | 0052 | Author marks a point of no return | Always undo everything | Later failures need a person | No refund for goods already shipped | Never expected |
| TO-114 | 0052 | Retry undo for 24 hours, then stop | 5 attempts; or skip and continue | A run can stay in undo for a day and hold its key | A short outage needs no operator | Undo failures come mostly from refusals |
| TO-117 | 0054 | Record every changing request before and after sending | One attempt, then unknown; or send again | Two small commits per changing request | Only a call cut off before its answer is saved stays uncertain | These commits exceed 20% of host database writes |
| TO-118 | 0054 | Check the database before a timeout is taken | Trust the timer | One activity per expired wait | A signal saved in time counts, whenever Temporal returns | Never expected |
| TO-119 | 0054 | Give runs back the outage time | Let deadlines expire; operators extend by hand | Runs can last up to 24 hours longer | No mass undo after an outage | A flow uses its deadline as a business limit |
| TO-125 | 0057 | One package may use the Temporal SDK, checked at build time | Call the SDK where it is needed; wrap every SDK class | New Temporal features reach the engine only after the port grows | One place for permission, saved row, encryption and errors; an SDK upgrade touches one package | The port needs more than about 8 methods |

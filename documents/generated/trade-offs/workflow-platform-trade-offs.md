# Workflow platform: trade-offs

Status: Accepted by the user on 2026-12-26. Date: 2026-12-26. Mode: Fast path. IDs continue from `temporal-runtime-trade-offs.md` (TO-85). Design: `../architecture/workflow-platform.md`.

| ID | ADR | Choice | Rejected | We give up | We get | Revisit when |
| --- | --- | --- | --- | --- | --- | --- |
| TO-86 | 0044 | One definition for all authors | A simple format for non-engineers; BPMN | The designer must hide complexity | One validator, one audit, one runtime input | Authors must exchange BPMN files with others |
| TO-87 | 0044 | Predefined steps expand at submission | Resolve at run time; copy and paste | A fix needs each flow approved again | What was approved is what runs | Upgrades take longer than fixes can wait |
| TO-88 | 0044 | A flow is managed in the console or in Git | Two-way sync | Engineers cannot adjust a Git flow in the designer | No merge conflicts between tools | Teams often move flows both ways |
| TO-89 | 0044 | Restricted formulas with named functions | Script steps; CEL or another language | Some logic needs an engineer's action | No author code on our workers; same result on replay | The same missing function is asked for three times |
| TO-90 | 0045 | Second person for every change | Risk-based approval; direct publishing | Speed on small changes | Clear separation of duties | Approval waits over 1 working day become normal |
| TO-91 | 0045 | Approval tied to a hash, enforced in the service | Check in the UI or a ticket | `publish/` changes for current hosts | The definition that runs is the one approved; connectors, triggers and templates are approved separately | Never expected |
| TO-92 | 0045 | Tests with mocks on the semantics core | Test runs against real services | Mocks can differ from the real service | Safe, fast tests that non-engineers can write | Failures after approval come from wrong mocks |
| TO-93 | 0046 | Our own consumer calling the service functions | Kafka Connect HTTP sink; direct Temporal start | A process to run and watch | One path for validation, permission, idempotency and audit | Consumer lag cannot be kept under target |
| TO-94 | 0046 | Do not store unmatched or full events | Event table first | Debugging needs Kafka itself | No copies of customer rows; no write per event | Topics are kept for less time than support needs |
| TO-95 | 0046 | No order between runs of one key by default (TO-115 adds the option) | One run at a time per key for all flows | Runs can overlap | Full parallelism, simple recovery | A flow must apply every change in order |
| TO-96 | 0046 | Skip events older than a limit below run retention | Accept any age | Long consumer outages need an operator to replay | An offset reset cannot repeat old work | Outages over 3 days are expected |
| TO-97 | 0047 | Child is a linked run that signals back | Temporal child workflow; inline copy | An extra row and handoff per child | Same behaviour on both runtimes; own graph and audit | Handoff delay matters (over 1 s per child) |
| TO-98 | 0047 | Undo of a finished child is declared on the step | Automatic undo by the parent | Authors must write it | No need to keep child values; no surprise undo | Most sub-workflow steps repeat the child's own undo |
| TO-99 | 0048 | Path and reasons, no values | Encrypted values; full inputs and outputs | Exact numbers behind a decision | Little personal data; small records | An auditor or regulator asks for values |
| TO-100 | 0048 | Anchors copied to write-once storage | Anchors in the same database; a ledger product | One more storage bucket | Changes by an administrator can be detected | Per-record proof is required |
| TO-101 | 0049 | Neutral hooks with an OpenTelemetry extra | Prometheus client in the core; Temporal metrics only | Hosts must enable it | Works with any backend; same data on both runtimes | Never expected |
| TO-102 | 0049 | Library first with neutral contracts | Standalone service now | Other languages wait | No second deployment or login system yet | A non-Django product commits to use it |
| TO-103 | 0046 | Record one tenant's excess events for replay | Pause the partition; keep retrying | An operator must replay them | One tenant cannot delay the others | Replays happen every week (raise the limit or split the topic) |
| TO-104 | 0045 | Connectors need approval too | Audit only | A changed address waits for a second person | Approved flows cannot be redirected by one person | Emergency address changes are blocked too often |
| TO-109 | 0051 | Start the run inside the host's transaction when data is in the same database | CDC for everything | Host code must call the engine | A truly atomic start, without Kafka delay | The engine gets its own database |
| TO-110 | 0051 | Outbox for facts that span rows | Join row events by transaction id | Source teams add and keep an outbox table | Complete events, permanent ids, repair of lost events | A source team cannot add one |
| TO-111 | 0051 | Read the current record; the event is only a notice | Trust the event's content | One read per run at the data's owner | Old and out-of-order events do no harm | The owner cannot take the read load |
| TO-115 | 0053 | Optional one run at a time per key, in the database | A Redis lock; Temporal workflow id; on for every flow | A lock and a queue to maintain; long waits hold the key | Same behaviour on both runtimes, no lock that can expire | Waiting for a key becomes the main delay |
| TO-116 | 0053 | Version check when writing | A lock held for the whole run | Authors must route conflicts | No long locks; also covers changes by people | Conflicts exceed 5% of writes on a flow |
| TO-120 | 0055 | Refuse to publish until every live worker has what the flow needs | Check only the publishing process; let steps wait for a worker | No publishing during a deploy; one small write per process every 20 seconds | No step fails because of a missing action | Deploys last so long that publishing is often blocked |
| TO-121 | 0055 | Replace open runs: undo, then start again | Move an open run to the new version | Effects are repeated and approvals given again | Audit stays correct; replay stays safe | Most fixes only touch steps not reached yet |
| TO-122 | 0055 | One operator confirms a batch after seeing its effects | A second approver; no bulk action | One person can undo many runs | A faulty rule is stopped quickly | A batch is ever started by mistake |
| TO-123 | 0056 | New name for a changed action | Worker Versioning; a version field on the step | Old and new code side by side for up to 30 days | Open runs keep their behaviour; no format change | Actions often have more than two live versions |
| TO-124 | 0056 | Build id per effect step in the audit | Flow version only | A few bytes per run | An auditor can tell which code ran | Never expected |

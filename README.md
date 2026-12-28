# temporal-wf-engine

A reusable Django app that runs configurable flows: typed input, allowlisted actions, REST and
GraphQL calls with retry, parallel fork/join, waits and signals, and saga-style compensation.
It has no dependency on any host project. Host behavior (auth, tenancy, events, workers) plugs
in through hooks.

Design: `documents/generated/architecture/flow-engine*.md` and ADRs 0013–0017 in the Saleor repo.

## Layout

The engine is several packages at the root of the repository, each named `flow_*` so that none of
them collides with a package of the host project.

| Package | What is in it |
| --- | --- |
| `flow_common/` | What every package uses: settings (`conf`), `clock`, errors, principals, hashing, tracing, lifecycle events. It imports no other package of the engine |
| `flow_core/` | The Django app (label `flow_core`, tables `flow_core_*`): `models.py`, one initial migration, the `flow_*` commands |
| `flow_core/domain/` | The meaning of a flow: `schema/` and the pure `semantics/` core |
| `flow_core/execution/` | Starting, signalling and ending runs: the runtime port, `service`, one attempt of a step, receipts, undo |
| `flow_core/authoring/` | From draft to live: lifecycle, the review diff, limited authors, usage, `actions.lock` |
| `flow_core/audit/` | The sealed trail (`seal`), its anchors and its monthly partitions |
| `flow_integrations/` | What reaches outside: `http/`, the action registry, secrets, the outbox |
| `flow_api/` | JSON endpoints, `urls` and the Django admin, which `flow_core` registers when the admin is installed |
| `flow_temporal/` | The Temporal runtime: client, codec, limits, messages and the nine activities. Only it imports the SDK, and no other package imports it (AD-39) |
| `flow_legacy/` | The Postgres runner, its sweeper and dispatchers. Removed in TMP-12 (ADR 0058) |

Two import rules are checked by tests: `flow_core/domain/semantics/` imports no Django, settings,
clock or I/O, because the Temporal workflow runs it; and `temporalio` is imported only in
`flow_temporal`. `flow_legacy` is used only by `flow_core/execution/runtime.py` (the `postgres`
runtime), `flow_core/execution/service.py` (inline runs and cancel), the command
`flow_process_due` and the default of `FLOW_DISPATCHER`; TMP-12 removes those uses
with it.

## Install




```sh
uv venv --python 3.12 && uv pip install -e ".[dev]"
```

```python
INSTALLED_APPS += ["flow_core"]
urlpatterns += [path("flows/", include("flow_api.urls"))]  # optional JSON API

FLOW_SECRET_KEYS = [os.environ["FLOW_FERNET_KEY"]]  # Fernet keys, newest first
FLOW_ACTION_MODULES = ["myproject.flow_actions"]
FLOW_AUTHENTICATOR = "myproject.flows.authenticate"  # request -> Principal | None
FLOW_SCOPE_RESOLVER = "myproject.flows.scope"  # (request, principal) -> str
```

Run `python manage.py migrate`. Then wake due work every few seconds, either with
`python manage.py flow_process_due` or with Celery (`FLOW_DISPATCHER =
"flow_legacy.celery_support.celery_dispatcher"` and beat-schedule `flow.sweep`). Also run
`python manage.py flow_audit_partitions` every day and
`python manage.py flow_audit_anchor` every hour; see "Audit partitions" and "Showing that the
audit is unchanged".

## Settings

All are `FLOW_<NAME>`. Defaults are in `flow_common/conf.py`.

| Group | Names |
|---|---|
| Limits | `MAX_ATTEMPTS`, `MAX_RETRY_DELAY_SECONDS`, `MAX_BRANCHES`, `MAX_ITEMS`, `MAX_CONCURRENCY`, `MAX_WAIT_SECONDS`, `MAX_STEPS`, `MAX_DEADLINE_SECONDS`, `MAX_WAITING_RUNS_PER_KEY` |
| Workers | `TASK_TIME_BUDGET_SECONDS`, `STALE_CLAIM_SECONDS`, `MAX_REQUEUES`, `DRAIN_POLL_SECONDS` |
| HTTP | `ALLOW_PRIVATE_NETWORKS`, `ALLOW_INSECURE_HTTP`, `HTTP_SENDER` |
| Secrets | `SECRET_KEYS`, `ENV_SECRETS` |
| Approval | `REQUIRE_APPROVAL`, `APPROVE_PERMISSION` |
| Audit | `AUDIT_PERMISSION`, `AUDIT_RETENTION_MONTHS`, `AUDIT_CLOCK_SKEW_SECONDS`, `BUILD_ID` |
| Runtimes | `RUNTIMES`, `ADMISSION`, `MAX_PENDING_RUNS_PER_SCOPE`, `RETRY_AFTER_SECONDS` |
| Hooks | `DISPATCHER`, `AUTHENTICATOR`, `SCOPE_RESOLVER`, `PRINCIPAL_LOADER`, `SCOPE_CONTEXT`, `EVENT_SINK`, `TRACE_ID_PROVIDER`, `ACTION_MODULES`, `AUDIT_ANCHOR_STORE` |

## Authentication

Two separate things need credentials: the caller of the flow API, and each outbound connector.

### Who may call the flow API

`FLOW_AUTHENTICATOR` is a dotted path to `(request) -> Principal | None`. `None` is unauthenticated and the JSON API returns 401. Permissions are opaque strings on `Principal`; the engine checks them, it does not invent them.

| Permission | What it allows |
|---|---|
| `flow.author` | Catalog, validate, save a draft, submit it, see what it changes, publish if approval is off, list runs, read any run in the scope with its steps and trace, list dead outbox rows, requeue |
| `flow.compose` | Submit a draft that has no raw steps (see "Submitting a draft"), and see what a draft changes |
| `flows.run` | Start a run, read the runs you started |
| `flow.operate` | Read any run in the scope by its id (not lists, steps or traces), cancel a run, release the key of a run, disable or enable a flow, restore an earlier version |
| `flow.approve` | Read a flow with its draft and see what the draft changes; approve or reject a submission that someone else wrote and submitted |
| `flow.audit` | Read the sealed trail of any finished run in the scope and the change history of its flows, and nothing else |

Sending a signal needs the `send_permission` of the step that waits for it. A step without one accepts the signal from everyone in the scope. A permitted sender who may not read the run still learns one thing about it: a signal that comes too late is refused with "The run has finished."

An idempotency key belongs to a flow. Repeating a start with the same key and input returns the first run only to a caller who may read it; anyone else gets 409 `IDEMPOTENCY_CONFLICT` and no run data.

The engine recognises the caller who started a run by the principal's `kind` and `id`, so give every principal a non-empty `id`. Setting `FLOW_AUTHOR_PERMISSION` or `FLOW_OPERATE_PERMISSION` to an empty value turns that check off, which lets everyone in the scope read every run. An empty operate setting also lets them cancel runs, and disable, enable and restore flows. An empty author setting also lets everyone submit every step, and an empty `FLOW_COMPOSE_PERMISSION` lets everyone in the scope submit drafts without raw steps and see what every draft changes. An empty `FLOW_APPROVE_PERMISSION` lets them read every flow, and approve or reject what others submitted. An empty `FLOW_AUDIT_PERMISSION` lets them read every trail.

```python
from flow_common.principal import Principal

STAFF = Principal(
    kind="user",
    id="1",
    permissions=frozenset({"flows.run", "flows.signal", "flow.author"}),
)

def authenticate(request):
    if request.headers.get("Authorization") == "Bearer staff":
        return STAFF
    return None
```

```python
FLOW_AUTHENTICATOR = "myproject.flows.authenticate"
FLOW_SCOPE_RESOLVER = "myproject.flows.scope"  # (request, principal) -> str
```

The scope string is the tenant key. Connectors, secrets, and flows are stored under it. A connector created in another scope is invisible (`connector not found`).

The bundled test server (`DJANGO_SETTINGS_MODULE=tests.settings`) accepts `Authorization: Bearer staff` (author), `Bearer operator` (operate), `Bearer auditor` (audit), `Bearer approver` (approve), `Bearer composer` (compose), and `Bearer viewer` (run only), and resolves every request to scope `acme`. The Angular designer sends `Bearer staff` only when `workflowApiToken` is set in the dev environment. Leave that empty in staging and production and send a real host token instead.

### Outbound calls (Saleor and other APIs)

A request step never holds a token. The connector owns named auth profiles; the step sets `auth` to a profile name, or omits it and the engine uses `default` when that profile exists. `require_auth` defaults to `true`. A profile of type `none`, or a missing profile, fails publish with `connector "<name>" requires an auth profile`. Set `require_auth=False` only for a public API.

Generate a Fernet key once and keep it. Rotating means prepending a new key; old ciphertext still decrypts.

```sh
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

```python
FLOW_SECRET_KEYS = [os.environ["FLOW_FERNET_KEY"]]  # newest first
```

```python
from flow_core.execution import service
from flow_integrations.secrets import set_secret

set_secret("acme", "saleor-token", "<saleor app or staff token>")
service.save_connector(
    "acme",
    "saleor",
    base_url="http://127.0.0.1:8000",
    allowed_methods=["POST"],
    allowed_path_prefixes=["/graphql/"],
    auth_profiles={"default": {"type": "bearer", "token_ref": "saleor-token"}},
    require_auth=True,
)
```

`token_ref` is the secret name, not the token. Built-in profile types are `bearer` (`token_ref`), `basic` (`username`, `password_ref`), `api_key_header` (`header`, `value_ref`), `oauth2_client_credentials` (`token_url`, `client_id`, `client_secret_ref`), `hmac` (`secret_ref`), and `none`. A ref may be `{"provider": "env", "name": "SALEOR_TOKEN"}` instead of a database secret; the value then comes from `FLOW_ENV_SECRETS`. Step headers cannot set `Authorization`, `X-Api-Key`, or `traceparent`.

In the designer, the Call API block's Auth select lists that connector's profile names. Leave it on `default`. There is no token field on the block.

## Using it

```python
from flow_core.authoring import lifecycle
from flow_integrations.registry import action
from flow_core.execution import service


@action("orders.reserve", input=ReserveIn, output=ReserveOut, errors=["OUT_OF_STOCK"])
def reserve(ctx, data): ...


service.save_connector(
    "acme",
    "shop",
    base_url="https://shop.example.com",
    allowed_methods=["GET", "POST"],
    allowed_path_prefixes=["/api/"],
    auth_profiles={"default": {"type": "bearer", "token_ref": "shop-token"}},
)
flow = service.create_flow("acme", "place-order", principal=author)
service.create_draft(flow, definition, principal=author)
submitted = lifecycle.submit(flow, principal=author)
lifecycle.approve(flow, submitted.definition_hash, principal=second_person)
run = service.start_run("acme", "place-order", {"sku": "a"}, principal=principal)
```

Pass `principal=` also to the functions that change a flow, so the change history names who did it.

Secrets are written with `flow_integrations.secrets.set_secret(scope, name, value)` and never read back.
A definition is a JSON document; see `tests/test_sync_flows.py`, `tests/test_requests.py`,
`tests/test_fanout.py` and `tests/test_waiting.py` for working examples of every step type.

### Saying how a step is undone

When a run fails, its steps are undone in reverse order. So every action, every request that can
change something, and every `publish` step must say how: `compensate`, `no_return`, or
`"undo": "none"` with an `undo_reason`. A `publish` step has no `compensate`, a step inside a
branch or loop cannot use `no_return`, and a detached step can use neither. A new version that
leaves it out cannot be published. The error names each such step. Versions that are already
published are not affected.

```json
{
  "input": {"fields": [{"name": "order_id", "type": "string", "required": true}]},
  "start": "charge",
  "steps": {
    "charge": {
      "type": "request", "connector": "shop", "kind": "rest",
      "method": "POST", "path": "/api/charges",
      "body": {"order": "$.input.order_id"},
      "save": {"charge_id": "$.response.body.id"},
      "confirm": {
        "path": "/api/charges/by-order/{order}",
        "path_params": {"order": "$.input.order_id"}
      },
      "compensate": {
        "type": "request", "connector": "shop", "kind": "rest",
        "method": "POST", "path": "/api/refunds", "body": {"charge": "$.vars.charge_id"}
      },
      "next": "ship"
    },
    "ship": {
      "type": "request", "connector": "shop", "kind": "rest",
      "method": "POST", "path": "/api/shipments",
      "body": {"order": "$.input.order_id"},
      "confirm": {
        "path": "/api/shipments/by-order/{order}",
        "path_params": {"order": "$.input.order_id"}
      },
      "no_return": true,
      "next": "receipt"
    },
    "receipt": {
      "type": "request", "connector": "shop", "kind": "rest",
      "method": "POST", "path": "/api/receipts", "idempotent": true,
      "body": {"order": "$.input.order_id"},
      "undo": "none", "undo_reason": "A receipt that was sent cannot be recalled.",
      "next": "done"
    },
    "done": {"type": "end", "outcome": "shipped"}
  }
}
```

Order the steps like this: checks first, then what can be undone, then the one step that cannot,
then what can be repeated until it works.

### Audit partitions

`python manage.py flow_audit_partitions` creates the partitions of this month and the next
three, and lists the months past `FLOW_AUDIT_RETENTION_MONTHS` (13). Run it every day. A
second copy at the same time does no harm. If it was not run in time, runs still end and their trails
wait in the default partition; the command then creates the missing months and moves the trails there.

It deletes nothing unless you add `--drop-expired`. That deletes the listed months with all their
trails **for good**: nothing exports them first, so copy what you must keep for longer. A month
expires when its last moment is past the retention. Only a partition that Postgres says is exactly
one month, with the name of that month, can be dropped. The default partition never is, and any
other partition is reported and left alone. If something depends on a partition, such as a view, it
stays and the command fails. A retention that is not a whole number of 1 or more is refused before
anything is done.

Creating or dropping a month takes an `ACCESS EXCLUSIVE` lock on the audit table. While it is held,
no run can end and no trail can be read; both wait and then go on. Each month has its own lock and
transaction. On a laptop that took about 10 ms to create an empty month and 20 ms to drop a month of
200,000 trails. Moving trails out of the default partition takes longer and has no time limit: 0.2
seconds for 10,000 and 3.3 seconds for 200,000. So do that at a quiet time if many are waiting there.

The command waits at most 2 seconds for each lock, because runs queue behind it. Then it gives up and
leaves that month as it was. A long report or a backup that has the table open therefore only delays
it to the next day. When there is nothing to create or drop, it does not lock the table. It exits
with 1 when it gave up or when a month could not be created or dropped. Run it with the role that
owns the table.

### Showing that the audit is unchanged

`python manage.py flow_audit_anchor` makes one anchor each hour. It covers every row that was
saved in the sealed trail (`FlowAudit`), the change history (`FlowChangeEvent`) and the operator
actions (`FlowControlEvent`) since the anchor before: how many there are, a hash of them, and the
root of the anchor before. An hour without rows gets one too. If an hour was missed, the next anchor
covers it as well. A transaction that is still open is covered by the next anchor. There is one
anchor for the whole database, not one for each scope.

Each anchor goes to your hook, which must store it where nobody can change it, such as a bucket with
an object lock. **Without those copies, whoever can change the rows can also replace the anchors.**

```python
FLOW_AUDIT_ANCHOR_STORE = "myproject.flows.store_anchor"

def store_anchor(anchor: dict) -> None:  # raise if it was not stored, and use a timeout
    place = {"Bucket": "audit", "Key": f"anchors/{anchor['number']:010}.json"}
    body = (json.dumps(anchor, sort_keys=True) + "\n").encode()
    try:
        s3.put_object(**place, Body=body, IfNoneMatch="*")  # never replaces a copy
    except ClientError as error:
        if error.response["Error"]["Code"] != "PreconditionFailed":
            raise
        if s3.get_object(**place)["Body"].read() != body:
            raise RuntimeError(f"Another anchor {anchor['number']} is stored already") from error
```

The hook gets the anchors in order. It may get one twice, so storing the same one again must be
fine. **A different anchor with a number that is stored already means that somebody made the anchors
anew.** Keep the first one and raise, as above. An object lock alone does not refuse the second one: S3
stores it as a new version. If your store does that, give all versions to `--copies`. If the hook
fails, the command exits with 1 and the next run passes on what was missed. The command names only the
class of the error, so let the hook log the rest. Raise an alert when no anchor arrives for 2 hours.

`python manage.py flow_audit_verify --copies anchors.jsonl` compares the rows with the
anchors, and the anchors with each other and with the copies (one JSON object on each line; `-`
reads the standard input). The newest copy alone vouches for everything before it: the anchors are
always followed up to there, also with `--until`. The command only reads. It exits with 1 and names each problem:

- Rows that were changed, deleted or added: the record, the month and the hour of the anchor. An
  anchor has no hash for each row, so it cannot say which one.
- A row with an old time that was saved later: its id. The time of a row must not be before the
  transaction that saved it began. `FLOW_AUDIT_CLOCK_SKEW_SECONDS` (300) is how far the clock
  of a process may be behind that of the database. Rows that no anchor covers yet are checked too.
- A row that does not say when its transaction began, or belongs to a transaction that the database
  has not begun yet. Only somebody who switched off the trigger can save one.
- An anchor that was changed or is missing, or that has two different copies.

Rows of a month that was dropped past the retention are not missed. If you make the retention longer
afterwards, they are: use `--since` for what is left. What was changed before its first anchor cannot
be found. Rows written before the first anchor belong to it.

What it costs: both commands read rows through an index on `transaction_id` (about 22 bytes a row)
and keep only 2,000 in memory. Hashing took about 50 microseconds of processor time a row on a
laptop, without the time to read the row. At 50 million runs a month (70,000 an hour) that is about 4
seconds for the hourly anchor, but some 45 minutes to check one month. So check a few days every day
with `--since`, and everything now and then. `--since` and `--until` are days in UTC, and choose
anchors by the hour in which they were made. A transaction in the same Postgres server that stays
open for a long time makes the hourly command read more of the index, but nothing is held up.

The first anchor covers every row written before it, so it takes as long as checking them: some 45
minutes for each month of that size. Make it by hand at a quiet time, before you schedule the command:
until it is done, other runs give up after 30 seconds, and Postgres cannot clean up the rows that are
deleted meanwhile. Checking everything reads those rows again each time; `--since` leaves them out.

A dump that is restored into another server starts to count transactions from a low number again. The
anchor command then refuses to go on, and new rows look as if somebody had added them to old anchors.
So raise the counter of the new server above the old one (`pg_resetwal -e` and `-x`) before you use
it. A physical copy and `pg_upgrade` keep the counter.

#### Database rights

Use two roles. The owner of the tables runs `migrate`, `flow_audit_partitions`, which creates
and drops the partitions, and `flow_audit_anchor`. The web processes and workers use another
role, here `flow_app`. It must not be a superuser, own the tables, or be a member of the owner.
It needs its usual rights on the other tables. Then run this as the owner, once after each `migrate`:

```sql
-- Rights on the audit: the application may add and read rows, never change or delete them.
DO $$
DECLARE
    audit_table regclass;
BEGIN
    FOR audit_table IN
        SELECT unnest(ARRAY['flow_core_flowaudit', 'flow_core_flowchangeevent',
                            'flow_core_flowcontrolevent', 'flow_core_auditanchor']::regclass[])
        UNION ALL
        SELECT inhrelid::regclass FROM pg_inherits
        WHERE inhparent = 'flow_core_flowaudit'::regclass
    LOOP
        EXECUTE format('REVOKE ALL ON %s FROM PUBLIC, flow_app', audit_table);
    END LOOP;
END $$;
GRANT SELECT, INSERT ON flow_core_flowaudit, flow_core_flowchangeevent,
    flow_core_flowcontrolevent TO flow_app;
GRANT SELECT ON flow_core_auditanchor TO flow_app;
```

The application needs no rights on the partitions themselves. Partitions that the command creates
later stay closed too, also if your database gives rights on new tables by itself (`ALTER DEFAULT
PRIVILEGES`): the command takes back `UPDATE`, `DELETE`, `TRUNCATE` and `TRIGGER` from everyone but
the owner.

### One run at a time for one record

Two runs that work on the same order can overwrite each other's changes. `concurrency` prevents
that for the runs of one flow, for example `"concurrency": "refuse"`. `correlation` names the
record, and must be an input field, for example `"correlation": "$.input.order_id"`.

| Value | A second start for the same record |
|---|---|
| `allow` (default) | Runs at the same time |
| `refuse` | Is refused with 409 `KEY_BUSY`. Repeating the first request still returns its run |
| `queue` | Waits its turn, in the order the starts were saved |
| `latest` | Waits, and replaces the run that waited until now, which ends `FAILED` with `SUPERSEDED`. Use it for "the record changed, look again" |

A run holds its record until it has ended, including its undo steps and the time it waits for a
signal. `key_state` of a run shows it. A start without a value for the record is refused with 400.
The setting counts for runs that start after it was published. Other flows and detached steps can
still work on the same record, so an action that changes it should also compare its version.

A run that waits its turn has the status `QUEUED` and `key_state` `WAITING`. No worker gets it, it
does not count towards `FLOW_MAX_PENDING_RUNS_PER_SCOPE`, and its time limit begins when the
run before it has ended. At most 100 wait for one record (`FLOW_MAX_WAITING_RUNS_PER_KEY`);
one more is refused with 409 `KEY_QUEUE_FULL`. Cancelling such a run ends it at once, and a signal
to it is kept until it runs. A flow with `queue` or `latest` cannot run synchronously. Code
that starts several runs of such flows in one transaction must start them in the order of their
records, or Postgres may stop one of two such transactions as a deadlock.

A run that ends with `needs_attention` keeps its record, because the record may be half done. Until
it is released, later starts are refused or wait as if the run still worked. Look at the record, put
it right, and then call `POST runs/<id>/release-key/` with an optional `reason`. It needs
`flow.operate`, writes one `FlowControlEvent` with the action `RELEASE`, and starts the next
run. `needs_attention` stays set, and the sealed trail does not show the release, because it was
written when the run ended. Releasing again answers 200 and changes nothing. A run that has not
finished is refused with 409 `KEY_NOT_RELEASABLE`; cancel it instead. Deleting such a run also frees
the record, but leaves no event.

### Choosing where runs are executed

`postgres`, the runner of this package, is always there. Other runtimes are named by cluster:

```python
FLOW_RUNTIMES = {"temporal:eu-1": {"CLASS": "myproject.runtimes.Runtime", "NAMESPACE": "flows"}}
```

Each process calls the class once, when it first needs it, with the name and a dict of the other
entries. The class implements `RemoteRuntime` from `flow_core/execution/runtime.py`. A name that is not
`temporal:<cluster>`, with only `a-z`, `0-9` and `-` in the cluster, stops the process at the start.

Set the runtime of a flow in the admin or with `service.save_settings(flow, runtime="temporal:eu-1")`.
It is refused if there is no such runtime, or with every reason why it cannot run the live version.
A version is checked again when it goes live. The change is in the change history.

- The runtime counts for new asynchronous runs. A run stays where it started, and a detached step
  runs where its parent does. Synchronous runs always use `postgres`.
- A start, a signal and a cancel are saved first. After the commit the runtime is told once. If it
  does not answer, the caller still gets the normal answer and the row stays without
  `runtime_ack_at` (for a cancel `cancel_ack_at`), so that it can be told again.
- A signal to a run that waits for its record is kept back until the run has started.

`FLOW_ADMISSION` takes the place of `FLOW_MAX_PENDING_RUNS_PER_SCOPE`. It is a
`callable(scope)` that returns `None` to let an asynchronous start in, or the seconds after which to
try again. The caller then gets 429 with `Retry-After`.

### Submitting a draft

`POST flows/<slug>/submit/`, or `flow_core.authoring.lifecycle.submit(flow, principal=principal)`, checks the
newest draft and freezes it. The version is then `SUBMITTED` and has the hash of its definition, who
submitted it and when. An invalid draft is refused with 400 `INVALID_DEFINITION` and stays a draft, and a
second submission with 409 `ALREADY_SUBMITTED`. Any edit, also of the layout only, makes it a draft
again. Saving exactly what `GET flows/<slug>/` returns changes nothing; it has all defaults written out.

Someone with `flow.compose` but not `flow.author` may submit only `decision`, `compute`,
`delay`, `parallel`, `for_each`, `end`, and the `branch_end` that every branch needs. A draft with any
other step, whoever wrote it, is refused with 403 `STEP_NOT_ALLOWED`. The message names those steps,
and the draft stays as it was. A step type that a later release adds is refused too, until it is
listed in `flow_core/authoring/limited_authors.py`. `lifecycle.submit` applies the same limit to every
principal without the author permission, so code that submits other steps must pass a principal that
has it. Saving a draft over the JSON API still needs `flow.author`.

Everyone who edits a version is remembered in `FlowDraftEditor`, because an editor must not approve
their own work. Nothing removes them: not a later edit by someone else, not a cancelled submission.
A definition can also be copied from one draft to another, so `lifecycle.editors(version)` includes the
editors of all unpublished versions of the flow. **An old draft that nobody finishes keeps everyone who
edited it from approving anything in that flow until it is published.** The engine also takes the editors
that the change history names.

An edit without a `principal` is remembered as the kind `system`. Nobody can tell which person caused it,
so nobody can approve that version, nor any other of the flow while it is unpublished. Pass a
principal with an id in every call that edits, also for a script or a deployment, for example
`Principal(kind="app", id="deploy")`. If it has happened, the way out is to publish that version once
with `REQUIRE_APPROVAL` off, which is recorded. A submission needs a principal with an id, who answers
for the whole draft. The engine does not know who wrote a draft before the change history existed,
or that a definition was copied from another flow.

### Approving a submission

A version goes live when a second person approves it. That person needs `flow.approve` and no
other permission, and neither submitted the version nor edited it. A principal is its `kind` and `id`
together, so give one person the same two wherever they sign in.

1. `GET flows/<slug>/diff/` shows what changes, and `GET flows/<slug>/` the whole draft.
2. `POST flows/<slug>/approve/` with `{"definition_hash": "..."}`, the hash that `diff/` returned for the
   draft, publishes exactly that. If the change breaks the contract of the live version, the answer is
   409 `BREAKING_CHANGE` with the list, and the approver sends `"acknowledge_breaking": true` as well.
3. Or `POST flows/<slug>/reject/` with `{"reason": "..."}`. The version becomes a draft again. The reason is
   in the change history. Rejecting is open to everyone with the permission, also to an editor.

| Answer | Why |
|---|---|
| 403 `SELF_APPROVAL` | You submitted or edited it, or another draft of the flow, or somebody edited one without a name |
| 409 `VERSION_CHANGED` | The hash is not that of the submission |
| 409 `NOT_SUBMITTED` | It was edited, approved or rejected meanwhile, or there is a newer draft |
| 422 `PUBLISH_INVALID` | It was valid when it was submitted and is not any more, for example without its connector |

A refusal changes nothing. In Python use `lifecycle.approve` and `lifecycle.reject`, which apply the same
rules. Each scope needs at least two people who can approve, or work stops when one is away.

`publish/` and `publish_version` refuse a draft and a submission with 409 `APPROVAL_REQUIRED`. With
`FLOW_REQUIRE_APPROVAL = False` they publish at once, without a second person, and the approval
record and the change history say that approval was off. If somebody edits the version in the moment
before, it is refused with 409 `VERSION_CHANGED`. With either setting `publish_version` can make a version
live again that was live before, if its approval counts as described in the next section.

### Disabling, enabling and restoring a flow

One person with `flow.operate` can do this without a second one. Each needs a `reason`, and
writes one event with it and with who did it to the change history. Without a reason, or with one
that is not a text, the answer is 400. Up to 500 characters of it are kept.

| Endpoint | Body | What it does |
|---|---|---|
| `POST flows/<slug>/disable/` | `reason` | New runs are refused with 409 `INACTIVE` |
| `POST flows/<slug>/enable/` | `reason` | New runs start again |
| `POST flows/<slug>/restore/` | `version` (its number), `reason` | New runs use that version. The flow stays disabled if it was |

Open runs go on with the version they started with, also those that wait for their turn on a record.
Cancel them if they must stop. In Python use `lifecycle.restore` and `service.set_enabled`; the latter
asks for no permission and no reason, because host code and the admin use it too.

A version can be restored if it was live before and its approval record is for the hash it has.
`APPROVED` and `BEFORE_APPROVAL` always count. `APPROVAL_OFF` means that nobody approved it, so it counts
only while `REQUIRE_APPROVAL` is off. `publish_version` follows the same rule.

| Answer | Why |
|---|---|
| 404 `NOT_FOUND` | The flow has no version with this number |
| 409 `NOT_RESTORABLE` | The version is a draft, is submitted, or was rejected |
| 409 `APPROVAL_REQUIRED` | It has no approval that counts. Save its definition as a new draft and submit it |
| 409 `BREAKING_CHANGE` | It breaks the contract of the live version. Send `"acknowledge_breaking": true` as well |
| 422 `PUBLISH_INVALID` | It is not valid any more, for example without its connector |

A refusal changes nothing. A restored version has the `contract_major` that it had before. So callers that
send this number work again, and those that already send the newer one are refused with a contract
mismatch until the newer contract is live again. A number is never used for a second contract: the next
version that breaks the contract gets one above all that the flow had.

Asking for what is the case already (disabling a disabled flow, enabling an enabled one, restoring the
live version) answers 200, changes nothing and writes no event, so the reason of the second request is
not kept.

### Approval records

Every version that is or was live has one `FlowApproval`: the hash it was published with, and why it
may be live: `APPROVED`, with the kind and id of who approved and when, `APPROVAL_OFF`, or
`BEFORE_APPROVAL`. The last one means that it went live without passing the engine, for example through
a SQL statement, and nobody approved it. The engine writes the record right before a version goes live. A database trigger writes a
`BEFORE_APPROVAL` record for a version that goes live without one, for example through a SQL statement
that sets the active version.

A version without a hash cannot get a record. To check at any time that every live version has a
record for its hash:

```sh
python manage.py flow_check_approvals   # names those without one, and exits with 1
```

### Seeing what a draft changes

`GET flows/<slug>/diff/` compares the newest draft or submission with the live version. It needs
`flow.compose`, `flow.author` or `flow.approve`. The answer has a summary of both
versions (`live` is null for the first version, and then everything is added) and `changes`. Each
change has a `path`, the values `before` and `after`, a `change` (`ADDED`, `REMOVED`, `CHANGED`,
`REORDERED`) and an `area`:

| Area | What it is |
|---|---|
| `STEP` | Anything in a step that is in no other area, also in its `compensate`, `confirm` or branches |
| `CONTRACT` | Input fields, output, and the outcome, signal name or signal payload of a step |
| `CONNECTOR` | The connector or its auth profile, of a step or of its `compensate` |
| `PERMISSION` | `send_permission`, and the permission of an action, with a path that ends in `action`, `permission` |
| `UNDO` | `undo: "none"` and the reason given for it |
| `FLOW` | The first step, limits, correlation, concurrency, and whatever else there is |

Every difference between the two definitions is shown. A part that is new, gone or replaced is shown
as a whole; the connector, permission, contract and undo in it follow once more by themselves. Fields
that only have their default written out are no change. The layout, the settings of the flow (such as
`run_permission`) and changes to a connector itself are not part of a definition, so they are not shown.
A draft that is not a definition yet, for example without `start`, is refused with 400
`INVALID_DEFINITION`. The answer has the values of the definition as they are: do not log it.

### Changing an action

Open runs call the action code that is deployed now, not the code from when they started. So an
action whose meaning, input model or output model changes gets a new name, such as
`pricing.quote.v2`, and flows move to it by publishing a new version. Only a fix that keeps the
meaning may change an action in place.

Commit a list of your actions, and check it in CI:

```sh
python manage.py flow_actions_lock           # writes actions.lock; or give another path
python manage.py flow_actions_lock --check   # fails if the code does not match the file
```

The file has a hash of the input model, the output model and the source of each action. If only
the source changed, the author updates the file and the reviewer confirms that the meaning is the
same. The source is compared as text, so a new comment or other formatting counts too. If a model
changed, the file is not updated under the same name. For an action that no published version ever
used, remove its entry from the file and write it again.

The model hashes cover all that pydantic validates and dumps with: fields, types, defaults,
aliases, `strict` and the other settings in `model_config`, also of nested models. Titles,
descriptions, the names of nested classes and the order of fields do not count.

The check does not see everything. The reviewer has to look at:

- The functions that an action calls.
- The code of validators, serializers, computed fields and default factories. The check sees that
  one was added or removed, not what it does. This includes types that consist of such code:
  `Base64Str` and `Base64UrlStr` look the same.
- Defaults that pydantic cannot write as JSON. The check sees only the name of their class.
- The permission, errors, timeout and `idempotent` that `register_methods` gets.

A decorator on an action must use `functools.wraps`, otherwise only the source of the decorator is
compared. An upgrade of pydantic can change how it describes models, and with that their hashes.
If nothing but pydantic changed, delete the file and write it again.

Keep an old action until nothing needs it. This lists the active versions and the open runs that
do, also if they use it only in `compensate`:

```sh
python manage.py flow_action_usage pricing.quote
```

### Renamed and moved

Nothing of the rule engine that this project was copied from is left in its names (ADR 0058).
No installation existed, so there is no data migration: a new database starts from one initial
migration. A database made with the old migrations cannot be upgraded; create a new one.

| Before | Now |
| --- | --- |
| Packages `rule_engine`, `rule_engine_temporal` | `flow_common`, `flow_core`, `flow_integrations`, `flow_api`, `flow_temporal`, `flow_legacy` (see Layout) |
| `INSTALLED_APPS += ["rule_engine"]`, label `rule_engine` | `INSTALLED_APPS += ["flow_core"]`, label `flow_core` |
| Tables, triggers and functions `rule_engine_*` | `flow_core_*` |
| 29 migrations | `flow_core/migrations/0001_initial.py` |
| Settings `RULE_ENGINE_*`, `RULE_ENGINE_TEMPORAL_*` | `FLOW_*`, `FLOW_TEMPORAL_*` |
| Commands `rule_engine_*` | `flow_*`, for example `flow_actions_lock` |
| Permissions `rule_engine.author`, `.compose`, `.approve`, `.operate`, `.audit` | `flow.author`, `flow.compose`, `flow.approve`, `flow.operate`, `flow.audit` |
| URL namespace `rule_engine`, `include("rule_engine.urls")` | `flow`, `include("flow_api.urls")` |
| Celery task names `rule_engine.*` | `flow.*` |
| Distribution `temporal-rule-engine` | `temporal-wf-engine` |

The schema is the same as the old migrations left it, column defaults included. Only the names
that Postgres and Django generate for foreign keys and for indexes on audit partitions differ, and
columns that were added later now stand in their table's order.

Modules, before and now. Package `__init__` files export nothing, so import the module itself:
`read_trail` is in `flow_core.audit.seal`. `rule_engine.conditions`, `rule_engine.expressions` and
`rule_engine.paths` are gone; use `flow_core.domain.semantics.*`.

| Before | Now |
| --- | --- |
| `rule_engine.actions_lock` | `flow_core.authoring.actions_lock` |
| `rule_engine.admin` | `flow_api.admin` |
| `rule_engine.anchors` | `flow_core.audit.anchors` |
| `rule_engine.apps` | `flow_core.apps` |
| `rule_engine.audit` | `flow_core.audit.seal` |
| `rule_engine.authoring` | `flow_api.authoring` |
| `rule_engine.celery_support` | `flow_legacy.celery_support` |
| `rule_engine.clock` | `flow_common.clock` |
| `rule_engine.conf` | `flow_common.conf` |
| `rule_engine.diff` | `flow_core.authoring.diff` |
| `rule_engine.dispatch` | `flow_legacy.dispatch` |
| `rule_engine.engine.attempts` | `flow_core.execution.attempts` |
| `rule_engine.engine.concurrency` | `flow_core.execution.concurrency` |
| `rule_engine.engine.confirm` | `flow_core.execution.confirm` |
| `rule_engine.engine.delivery` | `flow_core.execution.delivery` |
| `rule_engine.engine.fanout` | `flow_legacy.fanout` |
| `rule_engine.engine.finalize` | `flow_core.execution.finalize` |
| `rule_engine.engine.no_return` | `flow_core.execution.no_return` |
| `rule_engine.engine.receipts` | `flow_core.execution.receipts` |
| `rule_engine.engine.runner` | `flow_legacy.runner` |
| `rule_engine.engine.scheduler` | `flow_legacy.scheduler` |
| `rule_engine.engine.service` | `flow_core.execution.service` |
| `rule_engine.engine.transactions` | `flow_core.execution.transactions` |
| `rule_engine.engine.undo` | `flow_core.execution.undo` |
| `rule_engine.errors` | `flow_common.errors` |
| `rule_engine.events` | `flow_common.events` |
| `rule_engine.hashing` | `flow_common.hashing` |
| `rule_engine.http.auth` | `flow_integrations.http.auth` |
| `rule_engine.http.request_step` | `flow_integrations.http.request_step` |
| `rule_engine.http.retry` | `flow_integrations.http.retry` |
| `rule_engine.http.sender` | `flow_integrations.http.sender` |
| `rule_engine.lifecycle` | `flow_core.authoring.lifecycle` |
| `rule_engine.limited_authors` | `flow_core.authoring.limited_authors` |
| `rule_engine.model_shape` | `flow_integrations.model_shape` |
| `rule_engine.models` | `flow_core.models` |
| `rule_engine.outbox` | `flow_integrations.outbox` |
| `rule_engine.partitions` | `flow_core.audit.partitions` |
| `rule_engine.principal` | `flow_common.principal` |
| `rule_engine.registry` | `flow_integrations.registry` |
| `rule_engine.runtime` | `flow_core.execution.runtime` |
| `rule_engine.schema.definition` | `flow_core.domain.schema.definition` |
| `rule_engine.schema.inputs` | `flow_core.domain.schema.inputs` |
| `rule_engine.schema.manifest` | `flow_core.domain.schema.manifest` |
| `rule_engine.schema.validate` | `flow_core.domain.schema.validate` |
| `rule_engine.secrets` | `flow_integrations.secrets` |
| `rule_engine.semantics.conditions` | `flow_core.domain.semantics.conditions` |
| `rule_engine.semantics.effects` | `flow_core.domain.semantics.effects` |
| `rule_engine.semantics.expressions` | `flow_core.domain.semantics.expressions` |
| `rule_engine.semantics.forks` | `flow_core.domain.semantics.forks` |
| `rule_engine.semantics.joins` | `flow_core.domain.semantics.joins` |
| `rule_engine.semantics.paths` | `flow_core.domain.semantics.paths` |
| `rule_engine.semantics.retry` | `flow_core.domain.semantics.retry` |
| `rule_engine.semantics.steps` | `flow_core.domain.semantics.steps` |
| `rule_engine.semantics.trail` | `flow_core.domain.semantics.trail` |
| `rule_engine.semantics.versions` | `flow_core.domain.semantics.versions` |
| `rule_engine.tracing` | `flow_common.tracing` |
| `rule_engine.urls` | `flow_api.urls` |
| `rule_engine.usage` | `flow_core.authoring.usage` |
| `rule_engine.views` | `flow_api.views` |
| `rule_engine_temporal.client` | `flow_temporal.client` |
| `rule_engine_temporal.codec` | `flow_temporal.codec` |
| `rule_engine_temporal.conf` | `flow_temporal.conf` |
| `rule_engine_temporal.limits` | `flow_temporal.limits` |
| `rule_engine_temporal.messages` | `flow_temporal.messages` |

### Rolling deploys

Runs keep the behaviour of the version they were started from. A release can add behaviour that
only newly published versions get (`flow_core/domain/semantics/versions.py` lists what). Workers of the
older release do not know it, so submit and publish nothing until every web process and worker
runs the new release. Flows that are already published keep running throughout. Once something was
published on the new release, do not go back to the older one: it would run that flow with the
old behaviour, without an error.

## Temporal runtime

`flow_temporal` runs flows on a Temporal cluster. It is optional: install it with
`pip install "temporal-wf-engine[temporal]"`. Without it, the engine never needs the SDK. This release
has the connection, the encryption, the limits, the nine activities (`flow_temporal/activities.py`)
and the workflow (`flow_temporal/workflow.py`); the worker command follows.

```python
FLOW_TEMPORAL_CODEC_KEYS = [os.environ["FLOW_CODEC_KEY"]]  # the first encrypts
FLOW_TEMPORAL_TLS = {"CERT": "/tls/tls.crt", "KEY": "/tls/tls.key", "CA": "/tls/ca.crt"}
```

A runtime is `flow_temporal.client.TemporalRuntime(name, options)` with the options `ADDRESS`
(`host:port`) and `NAMESPACE`, both required. `TLS` and `TASK_QUEUE_PREFIX` replace the setting of the
same name for one cluster. `TLS` can also have a `SERVER_NAME`. `TLS: False` connects without
encryption and is for development only. Two environments that share a namespace need different
values of `FLOW_TEMPORAL_TASK_QUEUE_PREFIX`, or they take each other's work.

Codec keys: make one with `openssl rand -base64 32`. Do not reuse a key of `FLOW_SECRET_KEYS`.
Without a key nothing connects. To rotate, first deploy the new key as the last one everywhere, and
then as the first one. Remove an old key only after the longest run plus the retention of the
namespace. If you lose a key, open runs cannot be read any more, so back the keys up. Temporal
sees run ids, names of queues and activities, types of errors, times and sizes, but no value.

A call waits at most 1 second (2 seconds for the state of a run) and is not repeated, because the
row of the run is saved before. A flow is refused if a fork can run more than 1,000 activities,
counting retries, or if an action or request may take more than 50 seconds.

`FlowRunWorkflow` runs a published flow with the same rules as the Postgres runner. It has no
settings. Its worker and those of its activities listen to queues that differ only in the last word:
`flow`, `effects` and `requests`, each after the same prefix. Beyond the limits of the flow itself, a
step fails with `PAYLOAD_TOO_LARGE` if its input or its result has more than 256 KB as JSON, if the
variables of the run have more than 1 MB, or if the branches of one fork exchange more than 20 MB.
`on_error` can handle that, and a step that did take effect is undone. A step whose worker is lost six
times fails with `RUN_ABANDONED` unless the database knows its result, or with `REQUEST_OUTCOME_UNKNOWN`
if a request may have been sent. An undo that is lost six times
leaves the run as `COMPENSATION_FAILED`, unless the database shows that an action did it. While the
database is away, a run waits and uses up no attempts. A change to the order of what the workflow
does, or to these sizes, needs `workflow.patched`, or runs in progress stop with an error.

### The sweeper

Add `flow_temporal` to `INSTALLED_APPS` and run at least one sweeper, better two on different
hosts. Without it, a start, signal or cancel that did not reach its runtime is never sent again.

```bash
python manage.py flow_temporal_sweeper         # until SIGTERM
python manage.py flow_temporal_sweeper --once  # one round, for cron
```

- **It tells a runtime again what it has not acknowledged**, the oldest first within a scope and in
  turn between scopes. A row that fails comes back after a minute, behind the others. A row younger
  than `FLOW_TEMPORAL_RESEND_AFTER_SECONDS` (5) is left to the process that wrote it. At most
  `FLOW_TEMPORAL_RESENDS_PER_SECOND` (200) go to one runtime, from all sweepers together.
- **It probes each runtime every 10 seconds** and writes down outages in `RuntimeOutage`. An outage
  begins at the last good probe, or at the first bad one if the sweeper was away before. It ends at
  the next good probe. A runtime that refuses us, for example because a certificate has run out,
  is out too. An error in our own settings is no outage. Both are errors in the log at once.
- **It ends lost runs.** An open run is looked up every `FLOW_TEMPORAL_CHECK_AFTER_SECONDS`
  (300), at most `FLOW_TEMPORAL_CHECKS_PER_SECOND` (50) a second. If its runtime does not know
  it any more, or has closed it, the run ends `FAILED` with the code `RUNTIME_LOST` and
  `needs_attention`, or `COMPENSATION_FAILED` if it was being undone. Its trail has the steps of which
  there is a receipt. Look at them before you start a new run.

No run is ended during an outage or in the 300 seconds after it. If three or more runs are missing
and they are more than a fifth of those looked up (up to 50), none of them is ended and an error is
logged: a cluster that was restored without its data would otherwise end every run. Clear
`runtime_ack_at` and `runtime_run_id` of the runs to start them again, or set
`FLOW_TEMPORAL_MAX_LOST_SHARE` (0.2) to 1 until they are ended. Keep a runtime in
`FLOW_RUNTIMES` until its last run has ended, or nobody looks after its runs.

### The worker

```bash
python manage.py flow_temporal_worker --queues flow,effects,requests --threads 20
python manage.py flow_temporal_worker --verify   # before a rollout
```

`flow` runs the workflow, `effects` the actions, the outbox and the end of a run, `requests` the
outbound HTTP. A connector that needs a rate limit or isolation is named in
`FLOW_TEMPORAL_CONNECTOR_QUEUES`; its requests go to `requests.<connector>`, which needs workers of
its own. Run each queue as its own deployment with at least two processes. `--threads` counts for each
activity queue, and all of them together must fit the connection budget of the database. On SIGTERM
a worker takes no more work and lets what runs finish, for at most 75 seconds: give the pod 105.

A worker does not start without a codec key, nor without `FLOW_SCOPE_CONTEXT` if the host has a
`FLOW_SCOPE_RESOLVER` of its own. `--verify` replays the histories of the latest runs with the new
code, takes no work, and fails if one would be decided differently. Run it inside the cell, where
the key is, and stop the rollout if it fails.

Tests of this package need Temporal's test server. Set `TEMPORAL_TEST_SERVER` to its path; without
it they are skipped.

### Temporal on a developer's machine

```bash
export FLOW_CODEC_KEY=$(openssl rand -base64 32)   # or put it in .env, and keep it
docker compose --profile temporal up -d --build
```

This starts the test database, a Temporal server with its own database and schema, the namespace
`default`, the read-only UI on http://localhost:8080, and a migration, a worker and a sweeper of the
engine from `docker/host/settings.py`. The frontend listens on `localhost:7233`. It has no TLS and
default passwords, so do not use it for anything else. A new `FLOW_CODEC_KEY` cannot read the runs
of the old one.

## What is implemented

Step types `action`, `request` (REST and GraphQL), `decision`, `compute`, `delay`,
`await_signal`, `parallel`, `for_each`, `branch_end`, `end`. Versioned immutable definitions,
publish-time validation, manifest and breaking-change diff. Retry with categories, `Retry-After`,
polling, jitter, caps and a stable idempotency key. Auth profiles: `none`, `bearer`, `basic`,
`api_key_header`, `oauth2_client_credentials`, `hmac`, plus `register_auth_type`. Encrypted
write-only secrets. Joins `all`, `any`, `quorum`, `all_settled` with timeout. Compensation with
drain. Buffered, deduplicated signals. Run deadline, claim fencing, stale-claim recovery.
Idempotent start. JSON endpoints.
Request receipts: a request that can change something (all but GET, HEAD and OPTIONS) is written
down before it is sent and again when it is answered. If a worker dies in between, a request that
is safe to repeat (`"idempotent": true`, PUT, DELETE) is sent again with the same key, and any
other fails with `REQUEST_OUTCOME_UNKNOWN`. Requests in `compensate` have no receipt: they can be
sent more than once, so the service must accept a repeat.
Late signals: a signal counts for a wait if it was saved before the `timeout_seconds` of the wait were
over, even if a worker sees it only later, for example after an outage. One that was saved at or after
that moment does not count, and the wait times out. A later wait for the same signal can still use it.
Flows published with `semantics_version` 1 accept a late signal if it is there when a worker looks.
Uncertain requests: a request that may have taken effect (no answer, a 5xx or 408, a lost worker, an
answer without the field to save) is undone like one that succeeded. `confirm` on a request step
(`{"path": "/charges/{order}", "path_params": {"order": "$.input.order"}}`) is a GET that finds out.
It must answer like the request itself, so that `save` works, and 404 or 410 if there is no such
result. It is asked when the step would fail, and again before the step is undone. It is required
when `compensate` uses a value that the same step saves; that undo is skipped if there is no result.
An undo that fails because the service is unavailable is repeated for 24 hours, after the attempts of
its own `retry` about every 5 minutes (`FLOW_UNDO_RETRY_SECONDS`,
`FLOW_UNDO_MAX_RETRY_DELAY_SECONDS`). The question of `confirm` before it has 24 hours of its
own. Unavailable means no answer, 408, 425, 429, any 5xx but 501, a connector that is switched off,
a token service that gives no answer, 429 or any 5xx, and an action that crashed or raised an
`UNAVAILABLE` error. Anything else is a refusal, also rejected credentials and GraphQL errors. A
refusal is repeated only if a `retry` of the undo asks for it. An accepted REST answer that is too
long to read means that the undo has worked, unless `retry_when` has to look at it. If it is refused,
or the time is over, the run ends `COMPENSATION_FAILED` with `needs_attention`, and the steps before
it are left as they are.
Point of no return: `"no_return": true` marks a step after which undoing would be wrong, such as
shipping. From the moment its request leaves, a cancel is refused with 409 `NOT_CANCELLABLE`. If the
step succeeds or stays uncertain, a later failure undoes nothing: the run ends `FAILED` with
`needs_attention`, once its branches have stopped (until then it is `COMPENSATING`). If it is
refused, everything before it is undone as usual. It is allowed on the main path only, a request
needs `confirm`, and later requests must be safe to repeat.
Sealed trail: the transaction that ends a run also writes one `FlowAudit` row, and if that fails, the
run does not end. It holds what started the run, the version and its hash, each attempt with its code
and times, the case of each decision and what each check gave (`1` true, `0` false, `-` not needed, `!`
could not be evaluated), branches, the arrival of signals, and what operators did, with their reason. It
holds no input, variable, payload, answer or error text. An error code that is not one word is
stored as `NOT_A_CODE`, but one word is kept, so never put a value in a code. The reason of an operator is kept as typed, so do not put personal data in it.
Rows have no foreign keys and stay when the run or the flow is deleted. The table has one partition
for each month (UTC). The migration creates this month and the next three; a run that ends in any
other month goes to the default partition. See "Audit partitions" for the command that adds months.
Read a trail with `GET audit/runs/<id>/`, which needs `flow.audit`, or in Python with
`flow_core.audit.seal.read_trail`. The answer has what started the run, the version and its hash, and
each step, branch, signal and operator action, with times in milliseconds since `started_at`. A step
with `checks` is a decision: `case` counts from 0, and `null` is the default. A run that is still
open, unknown or in another scope is 404.
Build ids: set `FLOW_BUILD_ID` of every process to its image digest or commit. Each attempt of
an action, of a request that can change something and of a publish step, and each attempt to undo a
step, records the build that ran it, in `FlowStepRun.build_id` and in the trail. If a worker sent a
request and died, that is the build that sent it last. If the run ends before that step is recorded,
the trail still lists the request: `SUCCEEDED` if its answer was written down, else `UNKNOWN`. Without the setting, or if it is empty, the record
says `unknown`. An empty build means that the step has no effect of its own (also a detached step,
which its own run records, and the question of `confirm`). The id has at most 200 visible ASCII
characters. With any other value the process does not start.
Change history: every change to a flow writes one `FlowChangeEvent` in the same transaction: the
action (`CREATE`, `EDIT`, `SUBMIT`, `REJECT`, `PUBLISH`, `RESTORE`, `ENABLE`, `DISABLE`, `SETTINGS`), who, when, an optional reason, and
a hash before and after. An event with a version number has the hashes of the definition of that
version; `EDIT` with two equal hashes means that only the layout changed. An `EDIT` after a `SUBMIT` cancels it. An approval is a `PUBLISH` by the person who approved; its reason says so, or that approval was off. Any other event has the
hashes of the settings (name, description, enabled, run permission, and the runtime if it is not `postgres`). A change that fails or changes
nothing writes no event. Definitions and settings themselves are never stored in it. A reason is kept
as typed, so do not put personal data in it.
List the events with `GET audit/changes/?flow=<slug>`, which needs `flow.audit`. It returns the
newest first, 50 at a time. Pass `next_before` as `before` to get the next page. Without `flow` it
lists all flows of the scope.
Change flows only with `create_flow`, `save_draft`, `create_draft`, `edit_draft`, `publish_version`,
`set_enabled` and `save_settings` in `flow_core.execution.service`, `submit`, `approve`, `reject` and `restore` in `flow_core.authoring.lifecycle`, the JSON API or the Django admin.
Writing to the models directly is not recorded. Without `principal` the actor kind is `system`. The Django admin records
kind `user` and the primary key of the user. It can write drafts and settings, but it cannot set the
active version, change a published version, rename a flow or delete a flow or version.
A flow that has a version cannot be deleted: `flow.delete()` raises `ProtectedError`. Use
`set_enabled(flow, False)` instead. Do not delete versions yourself, because the audit names them.
What operators did (`FlowControlEvent`) stays when the run is deleted. It has a plain `run_id`, so
use `FlowControlEvent.objects.filter(run_id=run.pk)`; `run.control_events` no longer exists.
Detached steps (`"detach": true` on `action` and `request`): start an independent child run
(`parent_run`), the parent continues, child failure never fails the parent. Default join timeout
(`FLOW_DEFAULT_JOIN_TIMEOUT_SECONDS`). Action timeouts: an action that runs longer than
declared is rolled back and fails with `ACTION_TIMEOUT` (it cannot be killed mid-call, and
non-database side effects stay). `register_methods(obj, "prefix", {...})` exposes class methods.

## Not implemented yet

Sub-flows, approval sugar, inbound webhook and scheduled triggers, a GraphQL layer, a
`saleor_signed` auth type, replay from a step, nested fork inside a branch, `await_signal`
inside a branch, run cancellation (cancelling a parent does not cancel detached children), and an authoring UI. Open design points (trade-offs
TO-1..TO-28) use the defaults documented in the design.

## Local environment

Copy `.env.example` to `.env` and export it before `runserver`. Unset variables use the defaults below. The engine database is `postgres` on port `5434`, user and password `postgres`. The Saleor database on the same Postgres is a different database and stays empty of flow rows.

| Variable | Default when unset | Used by |
|---|---|---|
| `FLOW_TEST_DB_HOST` | `localhost` | `tests.settings` |
| `FLOW_TEST_DB_PORT` | `5434` | `tests.settings` |
| `FLOW_TEST_DB_NAME` | `postgres` | `tests.settings` |
| `FLOW_TEST_DB_USER` | `postgres` | `tests.settings` |
| `FLOW_TEST_DB_PASSWORD` | `postgres` | `tests.settings` |
| `FLOW_FERNET_KEY` | a new key every process | `tests.settings` `SECRET_KEYS`. Set this or secrets written by `set_secret` cannot be decrypted after a restart |
| `FLOW_HTTP_SENDER` | `tests.fakes.FakeSender` | Set `flow_integrations.http.sender.RequestsSender` to call Saleor for real |
| `SALEOR_TOKEN` | empty | Loaded into `FLOW_ENV_SECRETS` as `SALEOR_TOKEN` for a profile ref `{"provider": "env", "name": "SALEOR_TOKEN"}` |

`FLOW_AUTHENTICATOR`, `FLOW_SCOPE_RESOLVER`, `FLOW_PUBLISH_TOPICS`, and `FLOW_MESSAGE_PUBLISHER` are Django settings in `tests/settings.py`, not environment variables. The dev server is:

```sh
set -a && source .env && set +a
DJANGO_SETTINGS_MODULE=tests.settings .venv/bin/python -m django runserver 127.0.0.1:8001
```

The Angular app (`xiot-nx-front`, `apps/nexecur-web`) does not read a `.env` file. `ng serve` reads two process variables in `proxy.conf.js`. The bearer token is `workflowApiToken` in `src/environments/environment.ts` (`staff` in dev, empty in staging and production).

| Variable | Default when unset | Effect |
|---|---|---|
| `WORKFLOW_API_TARGET` | mock server `http://127.0.0.1:4010` | Where `/workflow-api` is proxied. The engine is `http://127.0.0.1:8001` |
| `WORKFLOW_API_PREFIX` | empty | Rewrites `/workflow-api` to this prefix. The test urls mount the engine at `/flows` |

```sh
WORKFLOW_API_TARGET=http://127.0.0.1:8001 WORKFLOW_API_PREFIX=/flows npx ng serve nexecur-web
```

Saleor itself stays on port `8000`. Pointing `WORKFLOW_API_TARGET` at `8000` returns 404 for `/flows/*`, because Saleor does not mount `flow_api.urls`.

## Tests

Tests need PostgreSQL; SQLite is not supported (the engine relies on row locks and
conditional updates). One command runs lint, a check for missing migrations, a check of
`tests/actions.lock` and all tests:

```sh
scripts/check.sh
```

It starts the bundled database (postgres:16 on localhost:5434) if it is not reachable, and leaves
it running. With another `FLOW_TEST_DB_HOST` or `_PORT`, start that database yourself. The
script exits with 1 if any part fails, and names the parts. Set `PYTHON` if the environment is not
in `.venv`. To run one test file, start the database yourself:

```sh
docker compose up -d --wait
.venv/bin/python -m pytest tests/test_publish.py
```

Override the connection with `FLOW_TEST_DB_HOST`, `_PORT`, `_NAME`, `_USER`,
`_PASSWORD`. `tests/test_postgres_concurrency.py` runs threads against real locks: one claim
wins, and eight branches finishing together close the join once.

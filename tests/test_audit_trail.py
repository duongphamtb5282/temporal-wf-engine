"""Every finished run leaves one sealed trail: the path and the reasons, never a value (AD-7, AD-27)."""

import uuid
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import UTC, timedelta

import pytest
from django.db import IntegrityError, connection, connections
from django.test.utils import CaptureQueriesContext
from pydantic import BaseModel

from flow_common import clock, conf
from flow_common.errors import ActionError
from flow_core.audit import seal as audit
from flow_core.domain.semantics import trail
from flow_core.domain.semantics.trail import Branch, Control, Signal, Step, Trail
from flow_core.execution import finalize, service
from flow_core.models import FlowAudit, FlowBranchRun, FlowRun, RunStatus
from flow_integrations.registry import action
from flow_legacy import runner

from . import hooks
from .conftest import PRINCIPAL
from .fakes import FakeSender, json_response
from .test_finalize import FLOW, every_ending

SIMPLE = {"start": "e", "steps": {"e": {"type": "end", "outcome": "ok"}}}
END = SIMPLE["steps"]["e"]
OK = json_response(200, {})

# ------------------------------------------------------------------------------- the codec


def _steps(count):
    return tuple(
        Step(
            step=f"step_{number}",
            status="SUCCEEDED",
            at_ms=number * 40,
            duration_ms=number,
            http_status=200 if number % 2 else None,
            next_step=f"step_{number + 1}",
        )
        for number in range(count)
    )


FOR_EACH = Trail(
    steps=tuple(
        Step(step=step, status="SUCCEEDED", branch=f"each:{item}", at_ms=item)
        for item in range(100)
        for step in ("fetch", "leave")
    ),
    branches=tuple(
        Branch(fork="each", name=str(item), status="SUCCEEDED", ended_ms=item + 5)
        for item in range(100)
    ),
)
EVERY_FIELD = Trail(
    steps=(
        Step(
            step="décision",
            status="A_LATER_STATUS",
            branch="fork:a",
            kind="CONFIRM",
            attempt=300,
            at_ms=-5,
            duration_ms=2**40,
            error_category="CONFLICT",
            error_code="HTTP_409",
            http_status=409,
            retry_delay_ms=0,
            next_step="b",
            case=0,
            checks="10-!",
            build="sha256:a1",
        ),
    ),
    branches=(Branch(fork="fork", name="a", status="RUNNING"),),
    signals=(Signal(name="go", received_ms=1), Signal(name="go", received_ms=2, consumed_ms=3)),
    controls=(
        Control(
            action="CANCEL",
            at_ms=9,
            actor_kind="user",
            actor_id="3",
            reason="by phone",
            status_before="WAITING",
        ),
    ),
)


@pytest.mark.parametrize(
    ("_case", "original"),
    [
        ("no_steps", Trail()),
        ("one_step", Trail(steps=_steps(1))),
        ("200_steps", Trail(steps=_steps(200))),
        ("for_each_with_100_items", FOR_EACH),
        ("every_field", EVERY_FIELD),
    ],
)
def test_decoding_gives_back_what_was_encoded(_case, original):
    assert trail.decode(trail.encode(original)) == original


def test_first_byte_is_the_format_number():
    assert trail.encode(Trail())[0] == trail.FORMAT == 2


# ``EVERY_FIELD`` in format 1, which had no builds. It fails if a field is moved or removed.
FORMAT_1 = (
    b"\x01\x10\td\xc3\xa9cision\x0eA_LATER_STATUS\x06fork:a\x08CONFLICT\x08HTTP_409\x01b"
    b"\x0410-!\x04fork\x01a\x07RUNNING\x02go\x06CANCEL\x04user\x013\x08by phone\x07WAITING"
    b"\x01\xff\x7f\x0c\r\x0e\x08\xd8\x04\t\x80\x80\x80\x80\x80@\x0f\x10\xb2\x06\x00\x11"
    b"\x00\x12\x01\x07\x13\x14\x15\x02\x03\x16\x02\x07\x16\x04\x06\x01?\x17\x12\x18\x19"
    b"\x1a\x1b"
)


def test_fields_of_format_1_keep_their_place():
    (step,) = EVERY_FIELD.steps

    assert trail.decode(FORMAT_1) == replace(EVERY_FIELD, steps=(replace(step, build=""),))


@pytest.mark.parametrize(
    ("_case", "damage", "message"),
    [
        ("empty", lambda data: b"", "The trail is damaged."),
        ("cut_off", lambda data: data[:-1], "The trail is damaged."),
        ("too_long", lambda data: data + b"\0", "The trail is damaged."),
        ("newer", lambda data: b"\x03" + data[1:], "Unknown trail format: 3"),
    ],
)
def test_refuses_what_it_cannot_read(_case, damage, message):
    with pytest.raises(trail.TrailError) as error:
        trail.decode(damage(trail.encode(EVERY_FIELD)))

    assert str(error.value) == message


# ------------------------------------------------------------------------------- one a run


def _partition_of(run):
    with connection.cursor() as cursor:
        cursor.execute(
            "SELECT tableoid::regclass::text FROM rule_engine_flowaudit WHERE run_id = %s", [run.pk]
        )
        ((name,),) = cursor.fetchall()
    return name


def _month_partition(at):
    return f"rule_engine_flowaudit_{at.astimezone(UTC):%Y_%m}"


def _trail_of(run):
    return audit.read_trail(FlowAudit.objects.get(run_id=run.pk))


@every_ending
def test_each_ending_is_sealed_once(
    connector, make_flow, start, settle, answers, status, event, error
):
    FakeSender.queue.extend(answers)
    run = start(make_flow(FLOW))
    settle()
    settle()

    run.refresh_from_db()
    record = FlowAudit.objects.get()
    assert (record.run_id, record.status, record.error_code) == (run.pk, status, error)
    assert record.finished_at == run.finished_at
    assert record.needs_attention is (status == RunStatus.COMPENSATION_FAILED)
    assert _partition_of(run) == _month_partition(run.finished_at)


def test_row_is_in_the_month_of_the_end_not_of_the_start(make_flow, start, settle, all_clocks):
    now = clock.now().astimezone(UTC)
    month = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    next_month = month.replace(year=month.year + month.month // 12, month=month.month % 12 + 1)
    all_clocks((next_month - now).total_seconds() - 30)
    delay = {"type": "delay", "seconds": 60, "next": "e"}
    run = start(make_flow({"start": "d", "steps": {"d": delay, **SIMPLE["steps"]}}))
    settle()
    assert FlowAudit.objects.exists() is False

    all_clocks(60)
    settle()

    assert _partition_of(run) == _month_partition(next_month) != _month_partition(run.created_at)


def test_run_ends_in_a_month_without_partition(make_flow, start, all_clocks):
    all_clocks(400 * 24 * 3600)

    run = start(make_flow(SIMPLE))

    assert run.status == RunStatus.SUCCEEDED
    assert _partition_of(run) == "rule_engine_flowaudit_default"


@pytest.mark.django_db(transaction=True)
def test_run_does_not_end_without_its_trail(connector, make_flow, start, settle, time_travel):
    flow = make_flow(FLOW)
    run = start(flow)
    refuse = "ALTER TABLE rule_engine_flowaudit ADD CONSTRAINT refuse CHECK (false)"
    with connection.cursor() as cursor:
        cursor.execute(refuse)
        try:
            with pytest.raises(IntegrityError, match="refuse"):
                settle()
        finally:
            cursor.execute("ALTER TABLE rule_engine_flowaudit DROP CONSTRAINT refuse")

    run.refresh_from_db()
    assert (run.status, run.finished_at, run.outcome) == (RunStatus.RUNNING, None, "")
    assert FlowAudit.objects.exists() is False

    time_travel(conf.get("STALE_CLAIM_SECONDS") + 1)
    settle()

    run.refresh_from_db()
    assert (run.status, run.outcome) == (RunStatus.SUCCEEDED, "ok")
    assert [step.step for step in _trail_of(run).steps] == ["first", "second", "done"]
    assert len(FakeSender.calls) == 2


@pytest.mark.django_db(transaction=True)
def test_runs_that_end_together_have_one_row_each(make_flow, start):
    flow = make_flow(SIMPLE)
    runs = {start(flow, mode="async").pk for _ in range(50)}

    def work(pk):
        try:
            return runner.advance_run(pk)
        finally:
            connections.close_all()

    with ThreadPoolExecutor(max_workers=10) as pool:
        assert list(pool.map(work, runs)) == [True] * 50

    rows = list(FlowAudit.objects.values_list("run_id", flat=True))
    assert len(rows) == 50
    assert set(rows) == runs


# ------------------------------------------------------------------------------- content


def _call(path, next_step, **extra):
    return {
        "type": "request",
        "connector": "shop",
        "kind": "rest",
        "method": "GET",
        "path": path,
        "next": next_step,
        **extra,
    }


def _check(name, value):
    return {"ref": f"$.input.{name}", "op": "eq", "value": value}


def _wait_for(signal, next_step):
    return {"type": "await_signal", "signal": signal, "send_permission": "", "next": next_step}


FULL = {
    "input": {"fields": [{"name": "n", "type": "integer", "required": True}]},
    "start": "load",
    "steps": {
        "load": _call(
            "/api/load",
            "decide",
            retry={"max_attempts": 2, "initial_delay_seconds": 10, "jitter": 0},
        ),
        "decide": {
            "type": "decision",
            "cases": [
                {"when": {"all": [_check("n", 1), _check("n", 2)]}, "goto": "done"},
                {"when": {"not": _check("n", 3)}, "goto": "fork"},
            ],
            "default": "done",
        },
        "fork": {
            "type": "parallel",
            "branches": {"a": {"start": "set_a"}, "b": {"start": "set_b"}},
            "next": "wait",
        },
        "set_a": {"type": "compute", "set": {"x": "1"}, "next": "end_a"},
        "set_b": {"type": "compute", "set": {"x": "2"}, "next": "end_b"},
        "end_a": {"type": "branch_end"},
        "end_b": {"type": "branch_end"},
        "wait": _wait_for("go", "again"),
        "again": _wait_for("more", "done"),
        "done": END,
    },
}


def test_trail_tells_the_whole_way(connector, make_flow, start, settle, all_clocks):
    FakeSender.queue.extend([json_response(503, {}), OK])
    run = start(make_flow(FULL), {"n": 1})
    settle()
    all_clocks(10)
    settle()
    all_clocks(5)
    service.send_signal(run.scope, run.pk, "go", {}, principal=PRINCIPAL)
    all_clocks(1)
    settle()
    all_clocks(4)
    service.cancel_run(run.scope, run.pk, principal=hooks.OPERATOR, reason="by phone")
    settle()

    found = _trail_of(run)
    durations = [step.duration_ms for step in found.steps]
    down = {"error_category": "UNAVAILABLE", "error_code": "HTTP_503", "http_status": 503}
    done = "SUCCEEDED"
    later = {"at_ms": 10_000}
    assert found == Trail(
        steps=(
            Step("load", "RETRYING", duration_ms=durations[0], retry_delay_ms=10_000, **down),
            Step(
                "load",
                done,
                attempt=2,
                duration_ms=durations[1],
                http_status=200,
                next_step="decide",
                **later,
            ),
            Step("decide", done, next_step="fork", case=1, checks="100", **later),
            Step("fork", "FORKED", attempt=0, **later),
            Step("set_a", done, branch="fork:a", next_step="end_a", **later),
            Step("end_a", done, branch="fork:a", **later),
            Step("set_b", done, branch="fork:b", next_step="end_b", **later),
            Step("end_b", done, branch="fork:b", **later),
            Step("fork", done, next_step="wait", **later),
            Step("wait", done, at_ms=16_000, next_step="again"),
        ),
        branches=(
            Branch("fork", "a", done, ended_ms=10_000),
            Branch("fork", "b", done, ended_ms=10_000),
        ),
        signals=(Signal("go", received_ms=15_000, consumed_ms=16_000),),
        controls=(
            Control(
                "CANCEL",
                at_ms=20_000,
                actor_kind=hooks.OPERATOR.kind,
                actor_id=hooks.OPERATOR.id,
                reason="by phone",
                status_before="WAITING",
            ),
        ),
    )
    record = FlowAudit.objects.get()
    assert (record.status, record.error_code) == (RunStatus.FAILED, "RUN_CANCELLED")


CHARGE = _call(
    "/api/charge",
    "done",
    method="POST",
    save={"id": "$.response.body.id"},
    confirm={"path": "/api/find"},
    compensate={
        "type": "request",
        "connector": "shop",
        "kind": "rest",
        "method": "POST",
        "path": "/api/refund",
        "body": {"id": "$.vars.id"},
        "retry": {"max_attempts": 2, "initial_delay_seconds": 10, "jitter": 0},
    },
)
DOWN, ABSENT, FOUND = (json_response(code, {"id": 7}) for code in (503, 404, 200))


@pytest.mark.parametrize(
    ("_case", "answers", "undo"),
    [
        (
            "nothing_to_undo",
            {"find": [ABSENT, ABSENT]},
            [("COMPENSATION", 1, "SKIPPED", 404)],
        ),
        (
            "undone_at_the_second_attempt",
            {"find": [DOWN, FOUND], "refund": [DOWN, FOUND]},
            [
                ("CONFIRM", 1, "SUCCEEDED", 200),
                ("COMPENSATION", 1, "RETRYING", 503),
                ("COMPENSATION", 2, "SUCCEEDED", 200),
            ],
        ),
    ],
)
def test_trail_tells_what_was_undone(
    connector, make_flow, start, settle, time_travel, _case, answers, undo
):
    FakeSender.routes = {f"/api/{name}": deque(queue) for name, queue in answers.items()}
    FakeSender.routes["/api/charge"] = deque([DOWN])
    run = start(make_flow({"start": "charge", "steps": {"charge": CHARGE, "done": END}}))
    settle()
    time_travel(11)
    settle()

    steps = [
        (step.kind, step.attempt, step.status, step.http_status) for step in _trail_of(run).steps
    ]
    assert steps == [("FORWARD", 1, "FAILED", 503), *undo]


@pytest.mark.parametrize(
    ("_case", "n", "case", "checks"),
    [("first", 1, 0, "1-"), ("second", 2, 1, "01"), ("default", 3, None, "00")],
)
def test_trail_tells_the_case_also_when_two_go_to_the_same_step(
    make_flow, start, _case, n, case, checks
):
    cases = [{"when": _check("n", value), "goto": "done"} for value in (1, 2)]
    decide = {"type": "decision", "cases": cases, "default": "done"}
    flow = make_flow({"input": FULL["input"], "start": "d", "steps": {"d": decide, "done": END}})

    run = start(flow, {"n": n})

    decision = _trail_of(run).steps[0]
    assert (decision.next_step, decision.case, decision.checks) == ("done", case, checks)


def test_trail_tells_which_check_could_not_be_evaluated(make_flow, start):
    checks = [_check("n", 1), {"var": "absent", "op": "eq", "value": 1}, _check("n", 1)]
    decide = {
        "type": "decision",
        "cases": [{"when": {"all": checks}, "goto": "done"}],
        "default": "done",
    }
    flow = make_flow({"input": FULL["input"], "start": "d", "steps": {"d": decide, "done": END}})

    run = start(flow, {"n": 1})

    (decision,) = _trail_of(run).steps
    assert (decision.status, decision.error_code) == ("FAILED", "CONDITION_ERROR")
    assert (decision.case, decision.checks) == (None, "1!-")


def test_record_names_what_started_the_run_and_its_rules(make_flow, start, settle):
    flow = make_flow(
        {
            "start": "aside",
            "steps": {
                "aside": {"type": "action", "action": "test.unwrite", "detach": True, "next": "e"},
                **SIMPLE["steps"],
            },
        }
    )
    run = start(flow)
    settle()

    version = flow.active_version
    child = FlowRun.objects.get(parent_run=run)
    records = {record.run_id: record for record in FlowAudit.objects.all()}
    assert set(records) == {run.pk, child.pk}
    for record in records.values():
        assert (record.flow_id, record.flow_slug, record.scope) == (flow.pk, flow.slug, run.scope)
        assert (record.version_id, record.version_number) == (version.pk, version.number)
        assert bytes(record.version_hash).hex() == version.definition_hash
        assert record.trace_id == uuid.UUID(run.trace_id)
        assert (record.requested_by_kind, record.requested_by_id) == (PRINCIPAL.kind, PRINCIPAL.id)
    assert (records[run.pk].trigger_kind, records[run.pk].parent_run_id) == ("API", None)
    assert (records[child.pk].trigger_kind, records[child.pk].parent_run_id) == ("DETACHED", run.pk)


@pytest.mark.parametrize("semantics_version", [1, 2])
def test_record_tells_how_the_run_ended(make_flow, start, settle, all_clocks, semantics_version):
    refuse = {"type": "action", "action": "trail.refuse", "next": "done"}
    pause = {"type": "delay", "seconds": 60, "next": "last"}
    flows = [
        make_flow(
            {"start": "pause", "steps": {"pause": pause, **steps}},
            semantics_version=semantics_version,
        )
        for steps in (
            {"last": {"type": "end", "outcome": "shipped"}},
            {"last": refuse, "done": END},
        )
    ]
    original, failed = (start(flow) for flow in flows)
    FlowRun.objects.filter(pk=failed.pk).update(replay_of=original)
    settle()
    all_clocks(60)
    settle()

    def kept(run):
        run.refresh_from_db()
        record = FlowAudit.objects.get(run_id=run.pk)
        assert record.started_at == run.created_at
        assert record.finished_at - record.started_at >= timedelta(seconds=60)
        assert record.semantics_version == semantics_version
        return record.outcome, record.failed_step, record.replay_of_id

    assert kept(original) == ("shipped", "", None)
    assert kept(failed) == ("", "last", original.pk)


def test_trail_tells_why_each_branch_went_its_way(make_flow, start, settle):
    """More than nine branches, so an order by name would differ."""
    definition = _fails(in_branch=True)
    items = list(range(11))
    definition["input"]["fields"][0]["default"] = items
    definition["steps"]["each"] |= {"max_items": 11}
    definition["steps"]["fail"] = {
        "type": "decision",
        "cases": [{"when": {"var": "item", "op": "gte", "value": 10}, "goto": "end"}],
        "default": "end",
    }

    run = start(make_flow(definition))
    settle()

    found = _trail_of(run)
    assert [(b.fork, b.name, b.status) for b in found.branches] == [
        ("each", str(item), "SUCCEEDED") for item in items
    ]
    decisions = {step.branch: step for step in found.steps if step.step == "fail"}
    assert {name: (step.case, step.checks) for name, step in decisions.items()} == {
        f"each:{item}": (0, "1") if item >= 10 else (None, "0") for item in items
    }


def test_trail_shows_a_branch_that_was_still_working(connector, make_flow, start):
    """Its worker may record one more step after the end, which the trail cannot have."""
    run = start(make_flow(FULL), {"n": 1}, mode="async")
    claimed = runner._claim_run(run.pk)
    branch = FlowBranchRun.objects.create(
        run=run, step_key="fork", branch_key="a", status="RUNNING", current_step="set_a"
    )

    finalize.end_run(claimed, claimed.claim_epoch, RunStatus.FAILED)

    assert _trail_of(run).branches == (Branch("fork", branch.branch_key, "RUNNING"),)


def test_trail_outlives_the_run_and_its_flow(make_flow, start):
    flow = make_flow(SIMPLE)
    run = start(flow)
    before = _trail_of(run)
    pk = run.pk

    run.delete()
    flow.versions.all().delete()  # they protect the flow
    flow.delete()

    record = FlowAudit.objects.get(run_id=pk)
    assert record.flow_slug == flow.slug
    assert audit.read_trail(record) == before
    assert [step.step for step in before.steps] == ["e"]


def test_worker_of_the_previous_release_can_still_record_steps(make_flow, start):
    """It does not know the columns for decisions."""
    run = start(make_flow(SIMPLE))
    columns = "run_id, branch_key, step_key, kind, attempt, status, error_category, error_code,"
    columns += " duration_ms, next_step_key, claimed_by, created_at"
    with connection.cursor() as cursor:
        cursor.execute(
            f"INSERT INTO rule_engine_flowsteprun ({columns})"
            " VALUES (%s, '', 'old', 'FORWARD', 1, 'SUCCEEDED', '', '', 0, '', '', now())",
            [run.pk],
        )

    assert run.steps.filter(step_key="old").values_list("case", "checks").get() == (None, "")


# ------------------------------------------------------------------------------- no values


class Quote(BaseModel):
    quote: str


@action("trail.quote", output=Quote)
def quote(ctx, data):
    return Quote(quote="marker-result")


@action("trail.refuse")
def refuse(ctx, data):
    raise ActionError("no stock for marker-code")


@action("trail.crash")
def crash(ctx, data):
    raise RuntimeError("marker-crash")


VALUES = {
    "input": {"fields": [{"name": "who", "type": "string", "required": True}]},
    "output": {"who": "$.input.who"},
    "correlation": "$.input.who",
    "start": "quote",
    "steps": {
        "quote": {
            "type": "action",
            "action": "trail.quote",
            "save": {"q": "$.response.quote"},
            "next": "decide",
        },
        "decide": {
            "type": "decision",
            "cases": [{"when": _check("who", "marker-input"), "goto": "refuse"}],
            "default": "done",
        },
        "refuse": {"type": "action", "action": "trail.refuse", "on_error": "crash", "next": "done"},
        "crash": {"type": "action", "action": "trail.crash", "on_error": "send", "next": "done"},
        "send": _call(
            "/api/send",
            "ask",
            method="POST",
            body={"text": "marker-request", "q": "$.vars.q"},
            save={"a": "$.response.body.a"},
        ),
        "ask": {
            "type": "request",
            "connector": "shop",
            "kind": "graphql",
            "path": "/api/graphql",
            "document": "query { a }",
            "on_error": "wait",
            "next": "wait",
        },
        "wait": {
            **_wait_for("go", "done"),
            "payload": {"fields": [{"name": "note", "type": "string"}]},
            "save": {"note": "$.response.note"},
        },
        "done": END,
    },
}
MARKERS = ("input", "key", "result", "request", "answer", "error", "code", "crash", "signal")


def test_no_value_is_in_the_record(connector, make_flow, start, settle):
    error = {"message": "marker-error", "extensions": {"code": "refused: marker-code"}}
    FakeSender.queue.extend(
        [json_response(200, {"a": "marker-answer"}), json_response(200, {"errors": [error]})]
    )
    run = start(make_flow(VALUES), {"who": "marker-input"}, idempotency_key="marker-key")
    settle()
    service.send_signal(run.scope, run.pk, "go", {"note": "marker-signal"}, principal=PRINCIPAL)
    settle()

    run.refresh_from_db()
    assert run.status == RunStatus.SUCCEEDED
    assert run.output == {"who": "marker-input"}
    assert run.vars == {"q": "marker-result", "a": "marker-answer", "note": "marker-signal"}
    record = FlowAudit.objects.values().get()
    decoded = audit.read_trail(FlowAudit.objects.get())
    codes = {step.step: step.error_code for step in decoded.steps if step.error_code}
    assert codes == {"refuse": "NOT_A_CODE", "crash": "ACTION_CRASHED", "ask": "NOT_A_CODE"}
    raw = b"\n".join(
        value if isinstance(value, bytes) else str(value).encode()
        for value in (bytes(v) if isinstance(v, memoryview) else v for v in record.values())
    )
    assert b"quote" in raw
    for name in MARKERS:
        assert f"marker-{name}".encode() not in raw
        assert f"marker-{name}" not in repr(decoded)


@action("trail.fail_with")
def fail_with(ctx, data):
    raise ActionError(FAILS_WITH["code"])


FAILS_WITH = {}


def _fails(*, in_branch):
    fail = {"type": "action", "action": "trail.fail_with", "next": "end" if in_branch else "done"}
    if not in_branch:
        return {"start": "fail", "steps": {"fail": fail, "done": END}}
    return {
        "input": {"fields": [{"name": "items", "type": "list", "default": ["x"]}]},
        "start": "each",
        "steps": {
            "each": {
                "type": "for_each",
                "items": "$.input.items",
                "item_var": "item",
                "max_items": 5,
                "concurrency": 5,
                "body": {"start": "fail"},
                "next": "done",
            },
            "fail": fail,
            "end": {"type": "branch_end"},
            "done": END,
        },
    }


@pytest.mark.parametrize("in_branch", [False, True], ids=["run", "branch"])
@pytest.mark.parametrize(
    ("code", "kept"),
    [
        ("OUT_OF_STOCK", "OUT_OF_STOCK"),
        ("shop.v2:not-found/1", "shop.v2:not-found/1"),
        ("no stock for marker-code", "NOT_A_CODE"),
        ("marker-code!", "NOT_A_CODE"),
        ("marker-c\u00f6de", "NOT_A_CODE"),
        (404, "404"),
        ("X" * 200, "X" * 100),
    ],
    ids=["code", "dotted", "sentence", "sign", "letter", "number", "long"],
)
def test_run_ends_whatever_code_its_action_gives(
    make_flow, start, settle, monkeypatch, in_branch, code, kept
):
    """The code is stored for the step, for the branch and for the run."""
    monkeypatch.setitem(FAILS_WITH, "code", code)
    run = start(make_flow(_fails(in_branch=in_branch)))
    settle()

    run.refresh_from_db()
    assert run.status == RunStatus.FAILED
    record = FlowAudit.objects.get()
    found = audit.read_trail(record)
    failed = [step.error_code for step in found.steps if step.step == "fail"]
    assert failed == [kept]
    if in_branch:
        assert [branch.error_code for branch in found.branches] == [kept]
    else:
        assert record.error_code == kept
    assert b"marker" not in bytes(record.trail)
    assert "marker" not in record.error_code


# ------------------------------------------------------------------------------- cost


def test_simple_run_needs_three_more_queries(make_flow, start, monkeypatch):
    flow = make_flow(SIMPLE)
    start(flow)

    def count():
        with CaptureQueriesContext(connection) as queries:
            start(flow)
        return len(queries)

    sealed = count()
    monkeypatch.setattr(audit, "seal", lambda run: None)

    assert sealed - count() == 3


# Bytes of the row for the 8-step flow of ``audit-storage-spike.sql``. See ADR 0041.
REFERENCE_BYTES = 358


def reference_flow():
    steps = {
        f"step_number_{number}": _call("/api/x", f"step_number_{number + 1}")
        if number % 2
        else {"type": "compute", "set": {"v": "1"}, "next": f"step_number_{number + 1}"}
        for number in range(1, 8)
    }
    return {"start": "step_number_1", "steps": {**steps, "step_number_8": END}}


def test_row_of_the_reference_flow_stays_small(
    connector, make_flow, start, settle, all_clocks, monkeypatch
):
    real = FakeSender.send

    def send(self, request):
        all_clocks(0.15)
        return real(self, request)

    monkeypatch.setattr(FakeSender, "send", send)
    run = start(make_flow(reference_flow()))
    settle()

    assert len(_trail_of(run).steps) == 8
    with connection.cursor() as cursor:
        cursor.execute(
            "SELECT pg_column_size(a.*), octet_length(trail) FROM rule_engine_flowaudit a"
        )
        size, trail_size = cursor.fetchone()
    assert size <= REFERENCE_BYTES * 1.2, f"{size} bytes, of which {trail_size} for the trail"

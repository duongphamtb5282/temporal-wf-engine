from concurrent.futures import ThreadPoolExecutor

import pytest
from django.db import connection, connections

from rule_engine.engine.runner import _claim_run, advance_branch
from rule_engine.engine.scheduler import process_due, run_until_idle
from rule_engine.models import BranchStatus, FlowBranchRun, FlowRun, RunStatus

from .fakes import FakeSender, json_response

pytestmark = pytest.mark.django_db(transaction=True)


def _in_threads(function, items, workers):
    def call(item):
        try:
            return function(item)
        finally:
            connections.close_all()

    with ThreadPoolExecutor(max_workers=workers) as pool:
        return list(pool.map(call, items))


def test_tests_run_on_postgres():
    assert connection.vendor == "postgresql"


def test_only_one_worker_claims_a_due_run(make_flow, start):
    flow = make_flow({"start": "e", "steps": {"e": {"type": "end", "outcome": "ok"}}})
    run = start(flow, {}, mode="async")

    claims = _in_threads(lambda _: _claim_run(run.pk), range(8), workers=8)

    assert [claim.claim_epoch for claim in claims if claim is not None] == [1]
    assert FlowRun.objects.get(pk=run.pk).claim_epoch == 1


def test_many_branches_finishing_together_close_the_join_once(connector, make_flow, start):
    count = 8
    definition = {
        "input": {"fields": [{"name": "ids", "type": "list", "required": True}]},
        "output": {"results": "$.vars.each"},
        "start": "each",
        "steps": {
            "each": {
                "type": "for_each",
                "items": "$.input.ids",
                "item_var": "item",
                "max_items": count,
                "concurrency": count,
                "body": {"start": "fetch"},
                "next": "done",
            },
            "fetch": {
                "type": "request",
                "connector": "shop",
                "kind": "rest",
                "method": "GET",
                "path": "/api/items/{id}",
                "path_params": {"id": "$.vars.item"},
                "next": "leave",
            },
            "leave": {"type": "branch_end"},
            "done": {"type": "end", "outcome": "ok"},
        },
    }
    flow = make_flow(definition)
    FakeSender.default = json_response(200, {})
    run = start(flow, {"ids": list(range(count))})
    process_due()
    branch_pks = list(FlowBranchRun.objects.filter(run=run).values_list("pk", flat=True))

    claimed = _in_threads(advance_branch, branch_pks, workers=count)
    run_until_idle()
    run.refresh_from_db()

    assert claimed == [True] * count
    assert run.status == RunStatus.SUCCEEDED
    assert [entry["index"] for entry in run.output["results"]] == list(range(count))
    assert FlowBranchRun.objects.filter(run=run, status=BranchStatus.SUCCEEDED).count() == count

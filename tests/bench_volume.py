"""Query plans at volume: `pytest tests/bench_volume.py -s`. Prints EXPLAIN ANALYZE output."""

import uuid
from datetime import timedelta

import pytest
from django.db import connection

from rule_engine import clock
from rule_engine.engine.runner import run_due_q
from rule_engine.models import FlowRun, RunStatus

TOTAL = 200_000
WAITING = 2_000


@pytest.mark.django_db(transaction=True)
def test_plans_at_volume(make_flow):
    flow = make_flow(
        {
            "input": {"fields": []},
            "output": {},
            "start": "d",
            "steps": {"d": {"type": "end", "outcome": "ok"}},
        }
    )
    now = clock.now()
    rows = []
    for i in range(TOTAL):
        waiting = i < WAITING
        rows.append(
            FlowRun(
                id=uuid.uuid4(),
                flow=flow,
                version=flow.active_version,
                scope="acme" if i % 10 else "other",
                status=RunStatus.WAITING if waiting else RunStatus.SUCCEEDED,
                current_step="d",
                resume_at=now + timedelta(days=3) if waiting else None,
                deadline_at=now + timedelta(days=30),
                input={"k": "v" * 200},
                vars={"a": 1},
                idempotency_key=f"k{i}",
                input_hash="h",
                correlation_key="",
                finished_at=None if waiting else now,
            )
        )
    FlowRun.objects.bulk_create(rows, batch_size=5000)
    with connection.cursor() as cur:
        cur.execute("ANALYZE rule_engine_flowrun")
        cur.execute(
            "select pg_size_pretty(pg_total_relation_size('rule_engine_flowrun')), pg_size_pretty(pg_relation_size('rule_engine_flowrun'))"
        )
        print("\nVOL size total/heap", cur.fetchone())
        cur.execute(
            "select indexrelname, pg_size_pretty(pg_relation_size(indexrelid)) from pg_stat_user_indexes where relname='rule_engine_flowrun' order by pg_relation_size(indexrelid) desc"
        )
        print("VOL indexes", cur.fetchall())
    due = FlowRun.objects.filter(run_due_q(now)).values_list("pk", flat=True)[:100]
    print("\nVOL due query\n" + due.explain(analyze=True, buffers=True))
    listing = (
        FlowRun.objects.filter(scope="acme")
        .select_related("flow", "version")
        .order_by("-created_at")[:50]
    )
    print("\nVOL run list\n" + listing.explain(analyze=True, buffers=True))
    filtered = FlowRun.objects.filter(scope="acme", flow__slug=flow.slug).order_by("-created_at")[
        :50
    ]
    print("\nVOL run list by flow\n" + filtered.explain(analyze=True, buffers=True))

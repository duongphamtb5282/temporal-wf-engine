"""Benchmarks, not tests: run with `pytest tests/bench_engine.py -s`.

They print numbers for the performance review (documents/generated/architecture/
rule-engine-scalability-traceability-and-db-performance.md). The file name keeps them out of the
default test run."""

import statistics
import threading
import time

import pytest
from django.db import connection
from django.test.utils import CaptureQueriesContext

from flow_core.audit import seal as audit
from flow_core.domain.schema.definition import parse_definition
from flow_core.models import FlowRun, FlowStepRun
from flow_legacy.scheduler import process_due

from .test_audit_trail import reference_flow


def _chain(length):
    steps = {}
    for i in range(length):
        nxt = f"s{i + 1}" if i + 1 < length else "done"
        steps[f"s{i}"] = {"type": "compute", "set": {"v": f"{i} + 1"}, "next": nxt}
    steps["done"] = {"type": "end", "outcome": "ok"}
    return {"input": {"fields": []}, "output": {"v": "$.vars.v"}, "start": "s0", "steps": steps}


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize("length", [8, 50])
def test_bench_sync_chain(make_flow, start, length):
    flow = make_flow(_chain(length))
    start(flow, {})
    with CaptureQueriesContext(connection) as queries:
        began = time.perf_counter()
        run = start(flow, {})
        elapsed = time.perf_counter() - began
    run.refresh_from_db()
    rows = FlowStepRun.objects.filter(run=run).count()
    kinds = {}
    for entry in queries.captured_queries:
        kind = entry["sql"].split()[0]
        kinds[kind] = kinds.get(kind, 0) + 1
    print(
        f"\nBENCH sync chain steps={length} ms={elapsed * 1000:.1f} queries={len(queries)} "
        f"step_rows={rows} kinds={kinds}"
    )


@pytest.mark.django_db(transaction=True)
def test_bench_sync_throughput(make_flow, start):
    flow = make_flow(_chain(8))
    samples = []
    began = time.perf_counter()
    for _ in range(200):
        t0 = time.perf_counter()
        start(flow, {})
        samples.append((time.perf_counter() - t0) * 1000)
    total = time.perf_counter() - began
    samples.sort()
    print(
        f"\nBENCH sync throughput runs=200 per_sec={200 / total:.1f} "
        f"p50={statistics.median(samples):.1f}ms p95={samples[189]:.1f}ms"
    )


@pytest.mark.parametrize("length", [8])
def test_bench_parse_definition(db, make_flow, length):
    flow = make_flow(_chain(length))
    definition = flow.active_version.definition
    began = time.perf_counter()
    for _ in range(200):
        parse_definition(definition)
    print(
        f"\nBENCH parse_definition steps={length} "
        f"ms_each={(time.perf_counter() - began) * 1000 / 200:.2f}"
    )


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize("workers", [1, 4])
def test_bench_async_sweep(make_flow, start, workers):
    flow = make_flow(_chain(8))
    for _ in range(300):
        start(flow, {}, mode="async")
    claimed = [0] * workers
    errors = []

    def work(index):
        try:
            idle_rounds = 0
            while idle_rounds < 2:
                got = process_due(limit=100)
                claimed[index] += got
                idle_rounds = idle_rounds + 1 if got == 0 else 0
        except Exception as exc:  # noqa: BLE001 - benchmark must report, not crash
            errors.append(repr(exc))
        finally:
            connection.close()

    began = time.perf_counter()
    threads = [threading.Thread(target=work, args=(i,)) for i in range(workers)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    elapsed = time.perf_counter() - began
    done = FlowRun.objects.filter(status="SUCCEEDED").count()
    print(
        f"\nBENCH async sweep workers={workers} runs_done={done}/300 "
        f"sec={elapsed:.1f} runs_per_sec={done / elapsed:.1f} claimed={claimed} errors={errors[:2]}"
    )


@pytest.mark.django_db(transaction=True)
def test_bench_cpu_vs_wall(make_flow, start):
    flow = make_flow(_chain(8))
    start(flow, {})
    wall0, cpu0 = time.perf_counter(), time.process_time()
    for _ in range(50):
        start(flow, {})
    wall = time.perf_counter() - wall0
    cpu = time.process_time() - cpu0
    print(f"\nBENCH cpu_vs_wall runs=50 wall_ms_each={wall * 20:.1f} cpu_ms_each={cpu * 20:.1f}")


def test_bench_parse_100(db, make_flow):
    flow = make_flow(_chain(98))
    definition = flow.active_version.definition
    began = time.perf_counter()
    for _ in range(100):
        parse_definition(definition)
    print(f"\nBENCH parse_definition steps=99 ms_each={(time.perf_counter() - began) * 10:.2f}")


@pytest.mark.django_db(transaction=True)
@pytest.mark.parametrize("semantics_version", [1, 2])
def test_bench_requests(connector, make_flow, start, semantics_version):
    """What the receipts of version 2 add to each request that can change something."""
    count, runs = 5, 40
    steps = {
        f"s{i}": {
            "type": "request",
            "connector": "shop",
            "kind": "rest",
            "method": "POST",
            "path": "/api/x",
            "next": f"s{i + 1}" if i + 1 < count else "done",
        }
        for i in range(count)
    }
    steps["done"] = {"type": "end", "outcome": "ok"}
    flow = make_flow({"start": "s0", "steps": steps}, semantics_version=semantics_version)
    start(flow)
    process_due()
    started = start(flow)
    with CaptureQueriesContext(connection) as queries:
        process_due()
    started.refresh_from_db()
    assert started.status == "SUCCEEDED"
    for _ in range(runs):
        start(flow)
    began = time.perf_counter()
    process_due()
    elapsed = time.perf_counter() - began
    print(
        f"\nBENCH requests version={semantics_version} queries_per_run={len(queries)} "
        f"ms_per_request={elapsed * 1000 / runs / count:.2f}"
    )


@pytest.mark.django_db(transaction=True)
def test_bench_audit(connector, make_flow, start, monkeypatch):
    """What the sealed trail adds to a run, and what a row takes on disk with its index. These
    are the numbers in ADR 0041."""
    flow = make_flow(reference_flow())
    start(flow, {})
    process_due()
    real = audit.seal
    samples = {"with": [], "without": []}
    for _ in range(200):  # in turns, so both have the same load on the machine
        for name, seal in (("with", real), ("without", lambda run: None)):
            monkeypatch.setattr(audit, "seal", seal)
            began = time.perf_counter()
            start(flow, {})
            process_due()
            samples[name].append((time.perf_counter() - began) * 1000)
    with connection.cursor() as cursor:
        cursor.execute("SELECT count(*) FROM rule_engine_flowaudit")
        kept = cursor.fetchone()[0]
        columns = "finished_at, started_at, flow_id, version_id, parent_run_id, replay_of_id,"
        columns += " trace_id, version_number, semantics_version, needs_attention, scope,"
        columns += " flow_slug, version_hash, status, outcome, error_code, failed_step,"
        columns += " trigger_kind, requested_by_kind, requested_by_id, trail"
        cursor.execute(
            f"INSERT INTO rule_engine_flowaudit (run_id, {columns})"
            f" SELECT gen_random_uuid(), {columns} FROM rule_engine_flowaudit,"
            " generate_series(1, %s)",
            [100_000 // kept],
        )
        cursor.execute(
            "SELECT sum(pg_table_size(relid)), sum(pg_indexes_size(relid)),"
            " (SELECT count(*) FROM rule_engine_flowaudit)"
            " FROM pg_partition_tree('rule_engine_flowaudit') WHERE isleaf"
        )
        table, indexes, rows = cursor.fetchone()
    medians = {name: statistics.median(values) for name, values in samples.items()}
    print(
        f"\nBENCH audit p50_with={medians['with']:.2f}ms p50_without={medians['without']:.2f}ms "
        f"added={medians['with'] - medians['without']:.2f}ms rows={rows} "
        f"table_bytes_per_row={table / rows:.0f} index_bytes_per_row={indexes / rows:.0f}"
    )

"""The worker of the Temporal runtime (AD-15, AD-16, AD-31): which queue runs what, how it stops,
and the replay of recent histories before a rollout (AD-13).

Each activity queue has as many slots as threads, so no activity waits for a thread while its time
limit runs. On a stop it takes no more work and lets what runs finish."""

import asyncio
import logging
import re
from collections.abc import Iterable, Sequence
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta

from temporalio.client import Client
from temporalio.service import RPCError, RPCStatusCode
from temporalio.worker import Worker

from flow_common import conf as engine_conf
from flow_core.execution import runtime as runtimes
from flow_core.execution.runtime import RuntimeMisconfigured

from . import activities, calls, messages
from .client import TemporalRuntime
from .workflow import FlowRunWorkflow

logger = logging.getLogger(__name__)

# Longer than the longest activity, shorter than the grace period of the pod.
GRACEFUL_SECONDS = 75
_CONNECTOR_QUEUE = re.compile(rf"{calls.REQUESTS}\.[A-Za-z0-9_-]+")
_REQUEST_ACTIVITIES = (activities.send_request, activities.run_compensation)


def parse_queues(text: str) -> tuple[str, ...]:
    names = tuple(dict.fromkeys(name.strip() for name in text.split(",") if name.strip()))
    known = (messages.FLOW_QUEUE, calls.EFFECTS, calls.REQUESTS)
    unknown = [name for name in names if name not in known and not _CONNECTOR_QUEUE.fullmatch(name)]
    if not names or unknown:
        raise RuntimeMisconfigured(
            f"Unknown queues: {', '.join(unknown) or 'none given'}. Known are {', '.join(known)}"
            f" and {calls.REQUESTS}.<connector>."
        )
    return names


def ready_runtime(name: str = "") -> TemporalRuntime:
    """The runtime that the worker serves. Raises ``RuntimeMisconfigured`` if a worker must not
    start: without a key, or if the host has scopes of its own and no way to bind them."""
    configured = engine_conf.runtimes()
    if not name:
        if len(configured) != 1:
            raise RuntimeMisconfigured("Name the runtime, FLOW_RUNTIMES does not have exactly one.")
        [name] = configured
    remote = runtimes.get_remote(name)  # reads the keys of the codec
    if not isinstance(remote, TemporalRuntime):
        raise RuntimeMisconfigured(f"{name} is not a Temporal runtime.")
    own_scopes = engine_conf.get("SCOPE_RESOLVER") != engine_conf.DEFAULTS["SCOPE_RESOLVER"]
    if own_scopes and engine_conf.get("SCOPE_CONTEXT") is None:
        raise RuntimeMisconfigured(
            "FLOW_SCOPE_CONTEXT is not set, but FLOW_SCOPE_RESOLVER is the host's own. Activities"
            " would run outside the tenant of their run."
        )
    return remote


def build_workers(
    client: Client, remote: TemporalRuntime, queues: Sequence[str], *, threads: int
) -> list[Worker]:
    workers = []
    for queue in queues:
        task_queue = remote.task_queue(queue)
        if queue == messages.FLOW_QUEUE:
            workers.append(Worker(client, task_queue=task_queue, workflows=[FlowRunWorkflow]))
            continue
        if queue == calls.EFFECTS:
            served = [each for each in activities.ALL if each is not activities.send_request]
        else:
            served = list(_REQUEST_ACTIVITIES)
        workers.append(
            Worker(
                client,
                task_queue=task_queue,
                activities=served,
                activity_executor=ThreadPoolExecutor(threads, thread_name_prefix=queue),
                max_concurrent_activities=threads,
                graceful_shutdown_timeout=timedelta(seconds=GRACEFUL_SECONDS),
            )
        )
    return workers


async def serve(
    remote: TemporalRuntime, queues: Sequence[str], *, threads: int, stop: asyncio.Event
) -> None:
    """Until ``stop`` is set. Raises the error of a worker that ends by itself."""
    client = await remote.connection()
    workers = build_workers(client, remote, queues, threads=threads)
    running = [asyncio.create_task(worker.run()) for worker in workers]
    stopped = asyncio.create_task(stop.wait())
    try:
        done, _ = await asyncio.wait([stopped, *running], return_when=asyncio.FIRST_COMPLETED)
    finally:
        await asyncio.gather(*(worker.shutdown() for worker in workers))
        stopped.cancel()
    for task in done:
        if task is not stopped:
            task.result()
    await asyncio.gather(*running)


async def verify(remote: TemporalRuntime, run_ids: Iterable[str]) -> tuple[int, list[str]]:
    """Replay the history of each run. Return how many were replayed, and the runs that this code
    would not have decided in the same way. Takes no work."""
    client = await remote.connection()
    replayer = remote.replayer([FlowRunWorkflow])
    replayed = 0
    failed = []
    for run_id in run_ids:
        try:
            history = await client.get_workflow_handle(
                messages.workflow_id(run_id)
            ).fetch_history()
        except RPCError as error:
            if error.status is RPCStatusCode.NOT_FOUND:
                continue  # older than the retention of the namespace
            raise
        replayed += 1
        try:
            await replayer.replay_workflow(history)
        except Exception as error:  # noqa: BLE001 - its text may hold values of the run
            logger.error("Run %s does not replay: %s", run_id, type(error).__name__)
            failed.append(run_id)
    return replayed, failed

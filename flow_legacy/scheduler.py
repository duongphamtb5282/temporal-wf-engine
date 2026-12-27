"""The sweeper: find due work and run it. Safe to run on many workers at once."""

from flow_common import conf
from flow_core.execution import concurrency
from flow_integrations import outbox

from .runner import branch_claimed, claim_due_branches, claim_due_runs, run_claimed


def process_due(limit: int = 100) -> int:
    """Start runs that wait for nobody, advance due branches and runs, then deliver due outbox messages.
    Return how many items were handled.

    Work is claimed in small batches with ``FOR UPDATE SKIP LOCKED``, oldest due first, so
    workers never list or fight over the same rows. The batch is small because a claimed run
    waits for the ones before it, and a claim goes stale after ``STALE_CLAIM_SECONDS``."""
    batch = max(conf.get("CLAIM_BATCH_SIZE"), 1)
    concurrency.start_forgotten_runs()
    claimed = 0
    while claimed < limit:
        branches = claim_due_branches(min(batch, limit - claimed))
        for branch in branches:
            branch_claimed(branch)
        claimed += len(branches)
        if len(branches) < min(batch, limit - claimed + len(branches)):
            break
    while claimed < limit:
        runs = claim_due_runs(min(batch, limit - claimed))
        for run in runs:
            run_claimed(run)
        claimed += len(runs)
        if len(runs) < batch:
            break
    return claimed + outbox.deliver_due()


def run_until_idle(max_rounds: int = 100) -> int:
    """Keep sweeping until nothing is due. For tests and single-process deployments."""
    total = 0
    for _ in range(max_rounds):
        claimed = process_due()
        if claimed == 0:
            return total
        total += claimed
    return total

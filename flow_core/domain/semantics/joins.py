"""When a fork is decided. Depends only on the policy and on how many branches ended how."""

from dataclasses import dataclass

from ..schema.definition import Join


@dataclass(frozen=True)
class JoinCounts:
    total: int
    succeeded: int
    failed: int
    cancelled: int

    @property
    def active(self) -> int:
        return self.total - self.succeeded - self.failed - self.cancelled


def evaluate_join(join: Join, counts: JoinCounts) -> str:
    """Return ``ok``, ``fail`` or ``open``. Deterministic, so it can be recomputed later."""
    if join.policy == "all":
        if counts.failed:
            return "fail"
        return "ok" if counts.succeeded == counts.total else "open"
    if join.policy == "any":
        if counts.succeeded:
            return "ok"
        return "open" if counts.active else "fail"
    if join.policy == "quorum":
        needed = join.min_success or 1
        if counts.succeeded >= needed:
            return "ok"
        return "fail" if counts.total - counts.failed - counts.cancelled < needed else "open"
    return "open" if counts.active else "ok"

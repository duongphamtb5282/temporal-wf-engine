"""Which flow versions are still needed, and by what."""

from collections.abc import Iterator
from dataclasses import dataclass

from django.db.models import Count
from pydantic import ValidationError

from ..domain.schema.definition import parse_definition, required_actions
from ..models import TERMINAL_RUN_STATUSES, Flow, FlowRun, FlowVersion

# How many definitions are in memory at once.
CHUNK_SIZE = 50


@dataclass(frozen=True)
class VersionInUse:
    version: FlowVersion
    active: bool
    open_runs: int
    # The actions it needs, or None if its definition cannot be read.
    actions: frozenset[str] | None


def versions_in_use() -> Iterator[VersionInUse]:
    """Every version that new runs start with, or that an open run was started from.

    The active versions are read first. A run starts only from an active version, so one that
    is archived in the meantime is not missed."""
    active = set(
        Flow.objects.filter(active_version__isnull=False).values_list(
            "active_version_id", flat=True
        )
    )
    open_runs = dict(
        FlowRun.objects.exclude(status__in=TERMINAL_RUN_STATUSES)
        .values("version_id")
        .annotate(total=Count("pk"))
        .values_list("version_id", "total")
    )
    versions = (
        FlowVersion.objects.filter(pk__in=active | open_runs.keys())
        .select_related("flow")
        .only("number", "definition", "flow__scope", "flow__slug")
        .order_by("flow__scope", "flow__slug", "number")
    )
    for version in versions.iterator(chunk_size=CHUNK_SIZE):
        yield VersionInUse(
            version,
            active=version.pk in active,
            open_runs=open_runs.get(version.pk, 0),
            actions=_actions(version),
        )


def _actions(version: FlowVersion) -> frozenset[str] | None:
    try:
        return frozenset(required_actions(parse_definition(version.definition)))
    except ValidationError:
        return None


def find_action_usage(name: str) -> Iterator[VersionInUse]:
    """The versions that need the action, and those of which it cannot be known."""
    for used in versions_in_use():
        if used.actions is None or name in used.actions:
            yield used

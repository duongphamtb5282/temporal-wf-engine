"""The published steps of a flow with the state of one run on them (ADR 0043,
``temporal-runtime.md`` section 4).

Pure: it reads a definition, the finished attempts and what is under way. It gives ids, names from
the flow, codes and times, and never an input, a variable or an answer."""

from collections.abc import Iterable
from enum import StrEnum
from typing import Any

from ..domain.schema.definition import (
    AwaitSignalStep,
    DecisionStep,
    FlowDefinition,
    ForEachStep,
    ParallelStep,
)
from ..domain.semantics.trail import Branch, Step, Trail
from .runtime import OpenStep


class NodeStatus(StrEnum):
    NOT_STARTED = "NOT_STARTED"
    RUNNING = "RUNNING"
    WAITING = "WAITING"
    RETRYING = "RETRYING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"
    SKIPPED = "SKIPPED"


# A step inside a fork has one state for each branch that reached it. The first of these wins.
_WORST_FIRST = (
    NodeStatus.FAILED,
    NodeStatus.RUNNING,
    NodeStatus.RETRYING,
    NodeStatus.WAITING,
    NodeStatus.CANCELLED,
    NodeStatus.SUCCEEDED,
)
FORWARD, COMPENSATION = "FORWARD", "COMPENSATION"
# The statuses of attempts that leave a step unfinished.
_UNFINISHED = ("RETRYING", "FORKED")

# (branch, step), where the branch is ``fork:name`` or empty on the main path.
Key = tuple[str, str]


def build(
    definition: FlowDefinition,
    way: Trail,
    open_steps: tuple[OpenStep, ...],
    *,
    terminal: bool,
    interrupted: bool,
) -> dict[str, Any]:
    """``interrupted``: a cancel or the deadline ended the run, so the step it stood at is
    cancelled. A node has ``at_ms``, when its latest attempt began, since the run was created."""
    latest: dict[Key, Step] = {}
    for record in way.steps:
        if record.kind == FORWARD:
            latest[(record.branch, record.step)] = record
    under_way = {(each.branch, each.step): each for each in open_steps}
    stopped = _cancelled(definition, way, latest, interrupted) if terminal else set()
    order = _in_flow_order(definition)
    nodes = [
        _node(key, definition.steps[key], way, latest, under_way, stopped, terminal)
        for key in order
    ]
    return {"nodes": nodes, "edges": _edges(definition, order, way, under_way)}


def _in_flow_order(definition: FlowDefinition) -> list[str]:
    """Breadth first from the start. The database does not keep the order of the keys of a stored
    definition, so this is what makes the answer read like the flow."""
    order = [definition.start]
    for key in order:  # grows while it is read
        for _, target, _, _ in _routes(definition.steps[key]):
            if target not in order:
                order.append(target)
    return order + sorted(set(definition.steps) - set(order))


def items(way: Trail, fork: str) -> list[Branch]:
    """The items of a ``for_each``, or the branches of a ``parallel``, in their order."""
    found = [branch for branch in way.branches if branch.fork == fork]
    return sorted(found, key=lambda each: (not each.name.isdigit(), len(each.name), each.name))


def _node(
    key: str,
    step: Any,
    way: Trail,
    latest: dict[Key, Step],
    under_way: dict[Key, OpenStep],
    stopped: set[Key],
    terminal: bool,
) -> dict[str, Any]:
    branches = {branch for branch, name in (*latest, *under_way, *stopped) if name == key}
    states = []
    for branch in branches:
        record, now = latest.get((branch, key)), under_way.get((branch, key))
        if now is not None:
            states.append((NodeStatus(now.status), None, now))
        elif (branch, key) in stopped:
            states.append((NodeStatus.CANCELLED, record, None))
        elif record is not None:
            states.append((_recorded(record, terminal), record, None))
    node: dict[str, Any] = {
        "id": key,
        "type": step.type,
        "status": NodeStatus.SKIPPED if terminal else NodeStatus.NOT_STARTED,
        "attempts": 0,
        "at_ms": None,
        "duration_ms": None,
        "error": None,
        "compensation": _compensation(way, key),
        "items": _counts(way, key) if isinstance(step, ForEachStep) else None,
    }
    if not states:
        return node
    status, record, now = min(states, key=lambda each: _WORST_FIRST.index(each[0]))
    node["status"] = status
    if now is not None:
        node["attempts"] = now.attempt
        node["at_ms"] = now.since_ms if now.since_ms >= 0 else None
    elif record is not None:
        node["attempts"] = record.attempt
        node["at_ms"] = record.at_ms
        node["duration_ms"] = record.duration_ms
        if record.error_code and status != NodeStatus.SUCCEEDED:
            node["error"] = {"code": record.error_code, "category": record.error_category}
    return node


def _recorded(record: Step, terminal: bool) -> NodeStatus:
    if record.status == "TIMED_OUT":
        return NodeStatus.SUCCEEDED if record.next_step else NodeStatus.FAILED
    if record.status == "FORKED":
        return NodeStatus.CANCELLED if terminal else NodeStatus.RUNNING
    if record.status == "RETRYING" and terminal:
        return NodeStatus.CANCELLED
    return NodeStatus(record.status)


def _cancelled(
    definition: FlowDefinition, way: Trail, latest: dict[Key, Step], interrupted: bool
) -> set[Key]:
    """Where the run and its cancelled branches stood. Nothing was recorded for a wait or a delay
    that was cut short, so this follows the recorded way to its end."""
    starts = [("", definition.start)] if interrupted else []
    for branch in way.branches:
        fork = definition.steps.get(branch.fork)
        if branch.status != "CANCELLED":
            continue
        if isinstance(fork, ForEachStep):
            starts.append((f"{branch.fork}:{branch.name}", fork.body.start))
        elif isinstance(fork, ParallelStep) and branch.name in fork.branches:
            starts.append((f"{branch.fork}:{branch.name}", fork.branches[branch.name].start))
    found = set()
    for branch, step in starts:
        seen: set[str] = set()
        while step and step not in seen:
            seen.add(step)
            record = latest.get((branch, step))
            if record is None or record.status in _UNFINISHED:
                found.add((branch, step))
                break
            step = record.next_step
    return found


def _compensation(way: Trail, key: str) -> str | None:
    """Of the latest undo in each branch: failed if one failed."""
    undone = {
        record.branch: record.status
        for record in way.steps
        if record.kind == COMPENSATION and record.step == key
    }
    for status in (NodeStatus.FAILED, NodeStatus.SUCCEEDED):
        if status.value in undone.values():
            return status.value
    return None


def _counts(way: Trail, fork: str) -> dict[str, int]:
    found = [branch.status for branch in way.branches if branch.fork == fork]
    return {
        "total": len(found),
        "succeeded": found.count("SUCCEEDED"),
        "failed": found.count("FAILED"),
        "running": sum(found.count(each) for each in ("PENDING", "RUNNING", "WAITING")),
        "held": found.count("HELD"),
        "cancelled": found.count("CANCELLED"),
    }


def _edges(
    definition: FlowDefinition, order: list[str], way: Trail, under_way: dict[Key, OpenStep]
) -> list[dict[str, Any]]:
    forward = [record for record in way.steps if record.kind == FORWARD]
    reached = {(branch, step) for branch, step in under_way}
    reached |= {(record.branch, record.step) for record in forward}
    found = []
    for key in order:
        step = definition.steps[key]
        own = [record for record in forward if record.step == key]
        for kind, target, label, case in _routes(step):
            if kind == "branch":
                prefix = f"{key}:"
                taken = any(
                    branch.fork == key and branch.status != "HELD" and label in (branch.name, None)
                    for branch in way.branches
                ) or any(name == target and branch.startswith(prefix) for branch, name in reached)
            else:
                taken = any(_went(record, kind, target, case) for record in own)
            found.append({"from": key, "to": target, "kind": kind, "label": label, "taken": taken})
    return found


def _routes(step: Any) -> Iterable[tuple[str, str, str | None, int | None]]:
    """``(kind, target, label, case)``. Unlike ``step_edges``, it keeps the kinds apart."""
    if isinstance(step, DecisionStep):
        for index, case in enumerate(step.cases):
            yield "case", case.goto, f"case {index + 1}", index
        yield "default", step.default, None, None
    else:
        if isinstance(step, ParallelStep):
            for name, ref in step.branches.items():
                yield "branch", ref.start, name, None
        elif isinstance(step, ForEachStep):
            yield "branch", step.body.start, None, None
        following = getattr(step, "next", None)
        if following:
            yield "next", following, None, None
    on_error = getattr(step, "on_error", None)
    if isinstance(on_error, str):
        yield "on_error", on_error, None, None
    elif on_error:
        for when, target in on_error.items():
            yield "on_error", target, when, None
    if isinstance(step, AwaitSignalStep) and step.on_timeout:
        yield "on_timeout", step.on_timeout, None, None


def _went(record: Step, kind: str, target: str, case: int | None) -> bool:
    if record.next_step != target:
        return False
    if kind == "on_error":
        return record.status == "FAILED"
    if kind == "on_timeout":
        return record.status == "TIMED_OUT"
    if record.status != "SUCCEEDED":
        return False
    if kind == "case":
        return record.case == case
    return kind != "default" or record.case is None

"""``actions.lock``: what every registered action looked like when it was last reviewed (AD-38).

Open runs call the action code that is deployed now. So its models may not change under the same
name, and a change of its source has to be confirmed by updating the file.
"""

import hashlib
import inspect
import json

from pydantic import BaseModel, ConfigDict, TypeAdapter, ValidationError
from pydantic.errors import PydanticUndefinedAnnotation, PydanticUserError

from flow_integrations.model_shape import model_shape
from flow_integrations.registry import ActionSpec, all_actions


class ActionsLockError(ValueError):
    """The file or an action cannot be read."""


class LockedAction(BaseModel):
    """The hashes of one action."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    input: str
    output: str
    source: str


Lock = dict[str, LockedAction]
_LOCK = TypeAdapter(Lock)


def registered_actions() -> Lock:
    return {name: _hashes(spec) for name, spec in all_actions().items()}


def render(lock: Lock) -> str:
    """One hash per line, sorted, so that a diff shows which action changed and how."""
    data = {name: lock[name].model_dump() for name in sorted(lock)}
    return json.dumps(data, indent=2) + "\n"


def parse(text: str) -> Lock:
    try:
        return _LOCK.validate_json(text)
    except ValidationError as exc:
        raise ActionsLockError("not a valid actions file") from exc


def removed_actions(locked: Lock, current: Lock) -> list[str]:
    return sorted(locked.keys() - current.keys())


def usage_command(name: str) -> str:
    return f"manage.py rule_engine_action_usage {name}"


def changed_models(locked: Lock, current: Lock) -> list[str]:
    """The changes that may not be locked under the same name."""
    return [
        message
        for name in sorted(locked.keys() & current.keys())
        if (message := _model_change(name, locked[name], current[name]))
    ]


def differences(locked: Lock, current: Lock) -> list[str]:
    """What changed, and what to do about it, sorted by action. Empty means that all is locked."""
    messages = (
        _difference(name, locked.get(name), current.get(name))
        for name in sorted(locked.keys() | current.keys())
    )
    return [message for message in messages if message]


def _difference(name: str, old: LockedAction | None, new: LockedAction | None) -> str | None:
    if old is None:
        return f"{name}: is not in the file."
    if new is None:
        return (
            f"{name}: is in the file, but is no longer registered. Before you update the file, "
            f"check that nothing needs it: {usage_command(name)}"
        )
    if message := _model_change(name, old, new):
        return message
    if old.source != new.source:
        return (
            f"{name}: only its source changed. If it still means the same, update the file. "
            "If not, keep the old action and register the changed one under a new name."
        )
    return None


def _model_change(name: str, old: LockedAction, new: LockedAction) -> str | None:
    changed = [
        label
        for label, before, after in (
            ("input model", old.input, new.input),
            ("output model", old.output, new.output),
        )
        if before != after
    ]
    if not changed:
        return None
    return (
        f"{name}: its {' and '.join(changed)} changed. Open runs would get the changed action. "
        "Keep the old one, and register the changed one under a new name, such as one that ends "
        "in .v2."
    )


# ----------------------------------------------------------------------------- hashes


def _hashes(spec: ActionSpec) -> LockedAction:
    return LockedAction(
        input=_model_hash(spec.name, spec.input),
        output=_model_hash(spec.name, spec.output),
        source=_hash(_source(spec)),
    )


def _hash(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def _source(spec: ActionSpec) -> str:
    try:
        return inspect.getsource(spec.func)
    except (OSError, TypeError) as exc:
        raise ActionsLockError(f"The source of action {spec.name} cannot be read: {exc}") from exc


def _model_hash(name: str, model: type[BaseModel]) -> str:
    try:
        shape = model_shape(model)
    except (PydanticUserError, PydanticUndefinedAnnotation) as exc:
        raise ActionsLockError(f"A model of action {name} cannot be read: {exc.message}") from exc
    return _hash(json.dumps(shape, sort_keys=True))

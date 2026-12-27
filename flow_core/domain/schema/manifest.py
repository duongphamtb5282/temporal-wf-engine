"""The contract a flow exposes to its callers, and the diff that decides ``contract_major``."""

from typing import Any

from .definition import AwaitSignalStep, EndStep, FieldSpec, FlowDefinition
from .inputs import compile_input_model, json_schema


def _field(spec: FieldSpec) -> dict[str, Any]:
    return {
        "type": spec.type,
        "required": spec.required,
        "choices": sorted(map(str, spec.choices)) if spec.choices else None,
        "item_type": spec.item_type,
    }


def build_manifest(definition: FlowDefinition) -> dict[str, Any]:
    signals = {
        step.signal: {field.name: _field(field) for field in step.payload.fields}
        for step in definition.steps.values()
        if isinstance(step, AwaitSignalStep)
    }
    outcomes = sorted(
        {step.outcome for step in definition.steps.values() if isinstance(step, EndStep)}
    )
    return {
        "input": {field.name: _field(field) for field in definition.input.fields},
        "input_schema": json_schema(compile_input_model(definition.input.fields)),
        "output": sorted(definition.output),
        "outcomes": outcomes,
        "signals": signals,
    }


def _diff_fields(label: str, old: dict[str, Any], new: dict[str, Any]) -> list[str]:
    changes: list[str] = []
    for name, spec in old.items():
        if name not in new:
            changes.append(f"{label} field removed: {name}")
            continue
        if new[name]["type"] != spec["type"]:
            changes.append(f"{label} field type changed: {name}")
        if new[name]["required"] and not spec["required"]:
            changes.append(f"{label} field became required: {name}")
        if spec["choices"] and new[name]["choices"] is not None:
            removed = set(spec["choices"]) - set(new[name]["choices"])
            if removed:
                changes.append(f"{label} field choices removed: {name}")
    for name, spec in new.items():
        if name not in old and spec["required"]:
            changes.append(f"{label} required field added: {name}")
    return changes


def diff_manifests(old: dict[str, Any], new: dict[str, Any]) -> list[str]:
    """Return the breaking changes from ``old`` to ``new``. Empty means compatible."""
    changes = _diff_fields("input", old.get("input", {}), new.get("input", {}))
    changes += [
        f"output key removed: {key}"
        for key in set(old.get("output", [])) - set(new.get("output", []))
    ]
    changes += [
        f"outcome removed: {key}"
        for key in set(old.get("outcomes", [])) - set(new.get("outcomes", []))
    ]
    new_signals = new.get("signals", {})
    for name, payload in old.get("signals", {}).items():
        if name not in new_signals:
            changes.append(f"signal removed: {name}")
        else:
            changes += _diff_fields(f"signal {name}", payload, new_signals[name])
    return sorted(changes)

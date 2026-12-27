"""Kept so that existing imports work. The code is in ``rule_engine.semantics.paths``."""

from .semantics.paths import (
    MISSING,
    ROOTS,
    MissingType,
    PathError,
    ReferenceMissing,
    is_ref,
    iter_refs,
    parse_path,
    resolve_path,
    resolve_structure,
    validate_ref,
)

__all__ = [
    "MISSING",
    "ROOTS",
    "MissingType",
    "PathError",
    "ReferenceMissing",
    "is_ref",
    "iter_refs",
    "parse_path",
    "resolve_path",
    "resolve_structure",
    "validate_ref",
]

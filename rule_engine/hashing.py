import hashlib
import json
from typing import Any


def canonical_hash(value: Any) -> str:
    """The same for equal JSON values, in whatever order their keys are."""
    return hashlib.sha256(json.dumps(value, sort_keys=True, default=str).encode()).hexdigest()

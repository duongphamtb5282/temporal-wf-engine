"""The identity a run acts as."""

from dataclasses import dataclass, field
from typing import Any

from . import conf


@dataclass(frozen=True)
class Principal:
    """A user or app. ``permissions`` are opaque strings owned by the host project."""

    kind: str
    id: str
    permissions: frozenset[str] = field(default_factory=frozenset)

    def has(self, permission: str | None) -> bool:
        return not permission or permission in self.permissions


# Who changed a flow when code of the host does it and names nobody.
SYSTEM = Principal(kind="system", id="")


def of_run(run: Any) -> Principal | None:
    """Who a run acts as, as the host knows them now. None if they have been revoked."""
    loader = conf.get_hook("PRINCIPAL_LOADER")
    if loader is not None and run.requested_by_kind:
        return loader(run.requested_by_kind, run.requested_by_id)
    return Principal(
        kind=run.requested_by_kind,
        id=run.requested_by_id,
        permissions=frozenset(run.principal_permissions),
    )

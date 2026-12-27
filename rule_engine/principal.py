"""The identity a run acts as."""

from dataclasses import dataclass, field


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

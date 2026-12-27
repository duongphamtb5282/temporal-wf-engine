"""What someone may submit who only composes flows and is not an author (AD-21)."""

from flow_common import conf
from flow_common.errors import StepNotAllowed
from flow_common.principal import Principal

from ..domain.schema.definition import FlowDefinition

# The only steps that nobody has to be an author for. A step type that is added later is refused
# until it is listed here. ``branch_end`` does nothing, but every branch must end with it.
OPEN_STEP_TYPES = frozenset(
    {"decision", "compute", "delay", "parallel", "for_each", "branch_end", "end"}
)


def check_steps(definition: FlowDefinition, principal: Principal) -> None:
    """Refuse a definition with a step that ``principal`` may not use.

    Branches and loop bodies refer to steps of the same list, so this covers them too. ``compensate``
    and ``confirm`` exist only on step types that are refused as a whole."""
    permission = conf.get("AUTHOR_PERMISSION")
    if principal.has(permission):
        return
    refused = [
        f"{key} ({step.type})"
        for key, step in definition.steps.items()
        if step.type not in OPEN_STEP_TYPES
    ]
    if refused:
        raise StepNotAllowed(f"These steps need the permission {permission}: {', '.join(refused)}.")

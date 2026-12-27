"""Publishing as people do it: an author writes and submits, and a second person approves."""

from rule_engine import lifecycle
from rule_engine.engine import service
from rule_engine.errors import InvalidDefinition, PublishError

from . import hooks


def publish(flow, definition, *, acknowledge_breaking=False):
    """Returns the version that is live now. An invalid definition is a ``PublishError``, as in
    ``service.publish_version``: the tests ask what is wrong with it, not at which step that
    shows."""
    service.create_draft(flow, definition, principal=hooks.STAFF)
    return publish_draft(flow, acknowledge_breaking=acknowledge_breaking)


def publish_draft(flow, *, acknowledge_breaking=False):
    try:
        submitted = lifecycle.submit(flow, principal=hooks.STAFF)
    except InvalidDefinition as exc:
        raise PublishError(exc.errors) from exc
    return lifecycle.approve(
        flow,
        submitted.definition_hash,
        principal=hooks.APPROVER,
        acknowledge_breaking=acknowledge_breaking,
    )

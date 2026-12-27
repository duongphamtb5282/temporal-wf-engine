from rule_engine.principal import Principal

STAFF = Principal(
    kind="user", id="1", permissions=frozenset({"flows.run", "flows.signal", "rule_engine.author"})
)

OPERATOR = Principal(
    kind="user", id="3", permissions=frozenset({"flows.run", "rule_engine.operate"})
)

VIEWER = Principal(kind="user", id="2", permissions=frozenset({"flows.run"}))

AUDITOR = Principal(kind="user", id="5", permissions=frozenset({"rule_engine.audit"}))

APPROVER = Principal(
    kind="user", id="4", permissions=frozenset({"flows.run", "rule_engine.approve"})
)

COMPOSER = Principal(
    kind="user", id="7", permissions=frozenset({"flows.run", "rule_engine.compose"})
)

SECOND_AUTHOR = Principal(
    kind="user", id="6", permissions=frozenset({"flows.run", "rule_engine.author"})
)

AUTHOR_AND_APPROVER = Principal(
    kind="user",
    id="8",
    permissions=frozenset({"flows.run", "rule_engine.author", "rule_engine.approve"}),
)

TOKENS = {
    "staff": STAFF,
    "viewer": VIEWER,
    "operator": OPERATOR,
    "approver": APPROVER,
    "auditor": AUDITOR,
    "composer": COMPOSER,
    "second-author": SECOND_AUTHOR,
    "author-and-approver": AUTHOR_AND_APPROVER,
}


def authenticator(request):
    return TOKENS.get(request.headers.get("Authorization", "").removeprefix("Bearer "))


def other_scope(request, principal):
    return "other"


def acme_scope(request, principal):
    return "acme"


SENT_MESSAGES: list = []
FAILURES: list = []


def message_publisher(message):
    """Records messages; fails with the queued errors first, in order."""
    from rule_engine.errors import DeliveryError

    if FAILURES:
        retryable = FAILURES.pop(0)
        raise DeliveryError("broker unavailable", retryable=retryable)
    SENT_MESSAGES.append(message)

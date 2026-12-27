"""Time source. Tests replace ``now`` to move time without sleeping."""

from datetime import datetime

from django.utils import timezone


def now() -> datetime:
    return timezone.now()

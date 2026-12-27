import json
from collections import deque
from urllib.parse import urlsplit

from flow_integrations.http.sender import HttpNetworkError, HttpResponse, HttpTimeout


class FakeSender:
    """Scripted HTTP. Queue responses or exceptions; calls are recorded on the class.

    ``routes`` holds one queue per URL path and wins over ``queue``. Use it when the order of
    the calls is not part of the test."""

    queue: deque = deque()
    routes: dict[str, deque] = {}
    calls: list = []
    default: HttpResponse | None = None

    @classmethod
    def reset(cls):
        cls.queue = deque()
        cls.routes = {}
        cls.calls = []
        cls.default = None

    @classmethod
    def push(cls, item):
        cls.queue.append(item)

    def send(self, request):
        type(self).calls.append(request)
        queue = type(self).routes.get(urlsplit(request.url).path, type(self).queue)
        item = queue.popleft() if queue else type(self).default
        if item is None:
            return json_response(200, {})
        if isinstance(item, Exception):
            raise item
        return item


def json_response(status, body, headers=None):
    return HttpResponse(
        status=status,
        headers={"content-type": "application/json", **(headers or {})},
        body=json.dumps(body).encode(),
    )


__all__ = ["FakeSender", "json_response", "HttpNetworkError", "HttpTimeout"]

"""Temporal's test server, and a door in front of it that tests can lock or slow down."""

import os
import socket
import ssl
import subprocess
import threading
import time
from contextlib import contextmanager
from pathlib import Path

import pytest

TEST_SERVER = Path(
    os.environ.get(
        "TEMPORAL_TEST_SERVER",
        "/private/tmp/claude-501/s/772853520558/scratchpad/temporal-server/"
        "temporal-test-server-sdk-python-1.38.0",
    )
)


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


@contextmanager
def running_server():
    """Gives the address. The server is a process of its own, so no event loop is needed."""
    if not TEST_SERVER.exists():
        pytest.skip(f"Temporal's test server is not at {TEST_SERVER}. Set TEMPORAL_TEST_SERVER.")
    port = free_port()
    process = subprocess.Popen(
        [TEST_SERVER, str(port)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
    )
    try:
        _wait_for(port, process)
        yield f"127.0.0.1:{port}"
    finally:
        process.kill()
        process.wait()


def _wait_for(port: int, process: subprocess.Popen) -> None:
    for _ in range(300):
        assert process.poll() is None, "Temporal's test server has stopped."
        try:
            socket.create_connection(("127.0.0.1", port), timeout=1).close()
            return
        except OSError:
            time.sleep(0.1)
    raise AssertionError("Temporal's test server does not answer.")


class Door:
    """Listens, and passes each connection on to ``target`` after ``delay`` seconds. Without a
    target it takes connections and stays silent."""

    def __init__(self, target: str = "", *, delay: float = 0, tls: ssl.SSLContext | None = None):
        self.target = target
        self.delay = delay
        self.tls = tls
        self.accepted = 0
        self.closed_by_client = threading.Semaphore(0)
        self._sockets: list[socket.socket] = []
        self._listener = socket.create_server(("127.0.0.1", 0))
        self.address = f"127.0.0.1:{self._listener.getsockname()[1]}"
        threading.Thread(target=self._accept, daemon=True).start()

    def close(self) -> None:
        self._listener.close()
        self.cut()

    def cut(self) -> None:
        """Every open connection breaks."""
        for each in self._sockets:
            try:
                each.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def _accept(self) -> None:
        while True:
            try:
                client, _ = self._listener.accept()
            except OSError:
                return
            self.accepted += 1
            self._sockets.append(client)
            threading.Thread(target=self._serve, args=(client,), daemon=True).start()

    def _serve(self, client: socket.socket) -> None:
        if not self.target:
            while client.recv(65536):
                pass
            self.closed_by_client.release()
            return
        try:
            if self.tls:
                client = self.tls.wrap_socket(client, server_side=True)
            time.sleep(self.delay)
            host, port = self.target.split(":")
            server = socket.create_connection((host, int(port)))
        except OSError:  # also a failed handshake
            client.close()
            return
        self._sockets.append(server)
        threading.Thread(target=_copy, args=(server, client), daemon=True).start()
        _copy(client, server)


def _copy(source: socket.socket, target: socket.socket) -> None:
    try:
        while data := source.recv(65536):
            target.sendall(data)
    except OSError:
        pass
    for each in (source, target):
        try:
            each.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass

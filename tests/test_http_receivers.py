"""Exercise real loopback HTTP request paths with disposable stores."""
from http.client import HTTPConnection, HTTPException
from http.server import HTTPServer
import json
from pathlib import Path
import sys
from threading import Thread

import pytest

sys.path.insert(0, str(Path(__file__).parents[1]))
from datacore.runtime import load_optional_module
relay = load_optional_module("agent_stream_relay", owner_module="dev")
assert relay is not None, "receiver integration tests require the dev module"
from http_utils import BoundedHTTPServer


@pytest.fixture
def receiver(tmp_path, monkeypatch):
    servers = []
    monkeypatch.setattr(relay, "EVENT_LOG_DIR", tmp_path / "events")
    monkeypatch.setattr(relay, "TOKEN_FILE", tmp_path / "token")

    def start(secret="test-secret"):
        monkeypatch.setattr(relay.RelayHandler, "token", secret)
        server = HTTPServer(("127.0.0.1", 0), relay.RelayHandler)
        server.timeout = 1
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
        thread.start()
        servers.append((server, thread))
        return server.server_address[1]

    yield start
    for server, thread in servers:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


def request(port, path, body=b"{}", headers=None):
    connection = HTTPConnection("127.0.0.1", port, timeout=2)
    try:
        connection.request("POST", path, body, headers=headers or {})
        response = connection.getresponse()
        return response.status, response.read()
    finally:
        connection.close()


def test_empty_secret_denies_mutation(receiver):
    status, _ = request(receiver(secret=""), "/events", b'{"type":"test","agent":"test","summary":"test"}')
    assert status == 503


def test_relay_rejects_entire_malformed_batch(receiver, tmp_path):
    body = json.dumps([{"id": "one", "type": "test", "agent": "test", "summary": "saved?"}, 7]).encode()
    status, _ = request(receiver(), "/events", body, {"Authorization": "Bearer test-secret"})
    assert status == 400
    assert not list(tmp_path.rglob("*.jsonl"))


def test_relay_retry_does_not_duplicate_events(receiver, tmp_path):
    port = receiver()
    body = b'{"id":"stable","type":"test","agent":"test","summary":"once"}'
    for _ in range(2):
        assert request(port, "/events", body, {"Authorization": "Bearer test-secret"})[0] == 200
    assert len(next(tmp_path.rglob("*.jsonl")).read_text().splitlines()) == 1


@pytest.mark.parametrize("field,value", [("severity", {}), ("id", []), ("ts", 42), ("agent", None)])
def test_relay_malformed_field_returns_400(receiver, field, value):
    body = {"type": "test", "agent": "test", "summary": "test", field: value}
    assert request(receiver(), "/events", json.dumps(body).encode(), {"Authorization": "Bearer test-secret"})[0] == 400


def test_existing_empty_token_fails_closed(receiver, tmp_path):
    (tmp_path / "token").write_text("\n")
    with pytest.raises(ValueError, match="empty"):
        relay._ensure_token()


def test_bounded_server_limits_wait_and_workers():
    server = BoundedHTTPServer(("127.0.0.1", 0), relay.RelayHandler, max_workers=1)
    try:
        assert 0 < server.request_timeout <= 10
        assert server._slots.acquire(blocking=False)
        assert not server._slots.acquire(blocking=False)
        server._slots.release()
    finally:
        server.server_close()


def test_slow_client_deadline_releases_worker():
    import socket
    import time
    server = BoundedHTTPServer(('127.0.0.1', 0), relay.RelayHandler, max_workers=1)
    server.request_timeout = 0.2
    thread = Thread(target=server.serve_forever, kwargs={'poll_interval': 0.01}, daemon=True)
    thread.start()
    connection = socket.create_connection(server.server_address, timeout=1)
    try:
        connection.sendall(b'GET /health HTTP/1.0\r\nX-Slow: ')
        started = time.monotonic()
        closed = False
        while time.monotonic() - started < 1:
            try:
                connection.sendall(b'x')
                connection.settimeout(0.05)
                if connection.recv(1) == b'':
                    closed = True
                    break
            except socket.timeout:
                continue
            except OSError:
                closed = True
                break
        assert closed, 'trickling bytes kept a worker occupied indefinitely'
        # A subsequent request can acquire the same sole worker.
        available = False
        until = time.monotonic() + 1
        while time.monotonic() < until:
            health = HTTPConnection(*server.server_address, timeout=0.2)
            try:
                health.request('GET', '/health')
                available = health.getresponse().status == 200
                if available:
                    break
            except (OSError, HTTPException):
                time.sleep(0.01)
            finally:
                health.close()
        assert available, 'worker did not recover after disconnect'
    finally:
        connection.close()
        server.shutdown()
        server.server_close()
        thread.join(timeout=1)


def test_conflicting_retry_rejects_whole_batch(receiver, tmp_path):
    port = receiver()
    headers = {'Authorization': 'Bearer test-secret'}
    row = {'id': 'one', 'type': 'test', 'agent': 'test', 'summary': 'original'}
    assert request(port, '/events', json.dumps(row).encode(), headers)[0] == 200
    path = next(tmp_path.rglob('*.jsonl'))
    before = path.read_bytes()
    batch = [dict(row, id='new'), dict(row, summary='replacement')]
    assert request(port, '/events', json.dumps(batch).encode(), headers)[0] == 409
    assert path.read_bytes() == before

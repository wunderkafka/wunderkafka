import base64
import logging
import threading
from typing import Any
from http.server import HTTPServer, BaseHTTPRequestHandler
from collections.abc import Iterator

import pytest

from wunderkafka.config.schema_registry import SRConfig
from wunderkafka.schema_registry.transport import KerberizableHTTPClient


class FakeRegistry(HTTPServer):
    def __init__(self) -> None:
        super().__init__(("127.0.0.1", 0), _RegistryHandler)
        self.status = 200
        self.authorizations: list[str | None] = []


class _RegistryHandler(BaseHTTPRequestHandler):
    server: FakeRegistry

    def do_GET(self) -> None:
        self.server.authorizations.append(self.headers.get("Authorization"))
        self.send_response(self.server.status)
        self.end_headers()
        self.wfile.write(b"{}")

    def log_message(self, *_: Any) -> None:
        pass


@pytest.fixture
def registry(monkeypatch: pytest.MonkeyPatch) -> Iterator[FakeRegistry]:
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    with FakeRegistry() as server:
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        thread.start()
        yield server
        server.shutdown()
        thread.join()


def test_password_from_url_is_not_leaked_when_registry_is_unavailable(
    registry: FakeRegistry, caplog: pytest.LogCaptureFixture
) -> None:
    # given
    caplog.set_level(logging.DEBUG)
    registry.status = 503
    client = KerberizableHTTPClient(SRConfig(url=f"http://user:secret@127.0.0.1:{registry.server_port}"))

    # when
    with pytest.raises(Exception, match=f"503.*http://127.0.0.1:{registry.server_port}/subjects") as exc_info:
        client.make_request("subjects")

    # then
    assert "secret" not in str(exc_info.value)
    assert "/subjects" in caplog.text
    assert "secret" not in caplog.text


@pytest.mark.parametrize(
    ("url_credentials", "expected"),
    [
        pytest.param("user:secret", "user:secret", id="plain"),
        pytest.param("user:p%40ss%3Aword", "user:p@ss:word", id="percent-encoded"),
        pytest.param("user:a@b:c", "user:a@b:c", id="raw-at-and-colon"),
        pytest.param("user:a[b]c", "user:a[b]c", id="raw-brackets"),
        pytest.param("user", "user:", id="username-only"),
    ],
)
def test_credentials_from_url_are_sent_as_basic_auth(
    registry: FakeRegistry, url_credentials: str, expected: str
) -> None:
    # given
    client = KerberizableHTTPClient(SRConfig(url=f"http://{url_credentials}@127.0.0.1:{registry.server_port}"))

    # when
    client.make_request("subjects")

    # then
    assert registry.authorizations == [f"Basic {base64.b64encode(expected.encode()).decode()}"]


def test_no_auth_is_sent_without_credentials_in_url(registry: FakeRegistry) -> None:
    # given
    client = KerberizableHTTPClient(SRConfig(url=f"http://127.0.0.1:{registry.server_port}"))

    # when
    client.make_request("subjects")

    # then
    assert registry.authorizations == [None]


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        pytest.param("https://user:a@b@registry:8081/api", "https://registry:8081/api", id="credentials"),
        pytest.param("https://registry:8081/api", "https://registry:8081/api", id="no-credentials"),
        pytest.param("https://registry/a:b@c", "https://registry/a:b@c", id="at-in-path"),
    ],
)
def test_base_url_has_no_credentials(url: str, expected: str) -> None:
    # when
    client = KerberizableHTTPClient(SRConfig(url=url))

    # then
    assert client.base_url == expected

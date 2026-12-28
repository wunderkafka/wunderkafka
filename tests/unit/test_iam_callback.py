import gc
import os
import base64
import datetime
import threading
from typing import Any
from pathlib import Path
from http.server import HTTPServer, BaseHTTPRequestHandler
from urllib.parse import parse_qs, urlparse
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor

import pytest
from botocore.session import Session
from botocore.exceptions import ClientError

from wunderkafka.callbacks.auth.iam import OAuthCallback

STS_RESPONSE = (
    "<{action}Response><{action}Result><Credentials>"
    "<AccessKeyId>ASIAKEY{n}</AccessKeyId><SecretAccessKey>secret{n}</SecretAccessKey>"
    "<SessionToken>token{n}</SessionToken><Expiration>{expiration}</Expiration>"
    "</Credentials></{action}Result></{action}Response>"
)
STS_ERROR = "<ErrorResponse><Error><Code>AccessDenied</Code><Message>denied</Message></Error></ErrorResponse>"


class FakeSts(HTTPServer):
    def __init__(self) -> None:
        super().__init__(("127.0.0.1", 0), _StsHandler)
        self.role_session_names: list[str] = []
        self.authorizations: list[str] = []
        self.credentials_ttl = datetime.timedelta(hours=1)
        self.is_failing = False


class _StsHandler(BaseHTTPRequestHandler):
    server: FakeSts

    def do_POST(self) -> None:
        request = parse_qs(self.rfile.read(int(self.headers["Content-Length"])).decode())
        self.server.role_session_names.append(request["RoleSessionName"][0])
        self.server.authorizations.append(self.headers.get("Authorization", ""))
        body = STS_RESPONSE.format(
            action=request["Action"][0],
            n=len(self.server.role_session_names),
            expiration=(datetime.datetime.now(tz=datetime.timezone.utc) + self.server.credentials_ttl).isoformat(),
        )
        self.send_response(403 if self.server.is_failing else 200)
        self.end_headers()
        self.wfile.write((STS_ERROR if self.server.is_failing else body).encode())

    def log_message(self, *_: Any) -> None:
        pass


def _keys(access_key: str) -> str:
    return f"[default]\naws_access_key_id = {access_key}\naws_secret_access_key = secret\n"


@pytest.fixture(autouse=True)
def aws_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    for key in list(os.environ):
        if key.startswith("AWS_"):
            monkeypatch.delenv(key)
    monkeypatch.setenv("AWS_REGION", "ap-southeast-1")
    monkeypatch.setenv("AWS_CONFIG_FILE", str(tmp_path / "config"))
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(tmp_path / "credentials"))
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")


@pytest.fixture
def static_keys(tmp_path: Path) -> Path:
    path = tmp_path / "credentials"
    path.write_text(_keys("AKIAOLD"))
    return path


@pytest.fixture
def sts(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Iterator[FakeSts]:
    token_path = tmp_path / "web-identity-token"
    token_path.write_text("web-identity-token")
    with FakeSts() as server:
        monkeypatch.setenv("AWS_ROLE_ARN", "arn:aws:iam::123456789012:role/test")
        monkeypatch.setenv("AWS_WEB_IDENTITY_TOKEN_FILE", str(token_path))
        monkeypatch.setenv("AWS_ENDPOINT_URL_STS", f"http://127.0.0.1:{server.server_port}")
        monkeypatch.setenv("NO_PROXY", "127.0.0.1")
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        thread.start()
        yield server
        server.shutdown()
        thread.join()


@pytest.fixture
def role_profile(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, static_keys: Path, sts: FakeSts) -> FakeSts:
    monkeypatch.setenv("AWS_PROFILE", "role")
    (tmp_path / "config").write_text(
        "[profile role]\nregion = ap-southeast-1\nrole_arn = arn:aws:iam::123456789012:role/test\n"
        "source_profile = default\n"
    )
    return sts


@pytest.fixture
def paused_gc() -> Iterator[None]:
    gc.collect()
    gc.disable()
    yield
    gc.enable()


def _count_sessions() -> int:
    return sum(type(obj) is Session for obj in gc.get_objects())


def _signed_query(token: str) -> dict[str, list[str]]:
    url = base64.urlsafe_b64decode(token + "=" * (-len(token) % 4)).decode()
    return parse_qs(urlparse(url).query)


def _access_key(token: str) -> str:
    return _signed_query(token)["X-Amz-Credential"][0].split("/")[0]


@pytest.mark.usefixtures("paused_gc")
@pytest.mark.parametrize("credentials_source", ["static_keys", "sts", "role_profile"])
def test_tokens_share_one_botocore_session(request: pytest.FixtureRequest, credentials_source: str) -> None:
    # given
    request.getfixturevalue(credentials_source)
    callback = OAuthCallback()
    sessions_before = _count_sessions()

    # when
    for _ in range(3):
        callback(None)

    # then
    assert _count_sessions() - sessions_before == 1


@pytest.mark.parametrize(
    ("session_name", "expected"),
    [
        pytest.param("named", "named", id="own-name-wins"),
        pytest.param(None, "from-env", id="unnamed-keeps-env"),
    ],
)
def test_role_is_assumed_once_under_session_name(
    monkeypatch: pytest.MonkeyPatch, sts: FakeSts, session_name: str | None, expected: str
) -> None:
    # given
    monkeypatch.setenv("AWS_ROLE_SESSION_NAME", "from-env")
    callback = OAuthCallback(session_name)

    # when
    callback(None)
    callback(None)

    # then
    assert sts.role_session_names == [expected]


def test_threads_sharing_callback_assume_role_once(role_profile: FakeSts) -> None:
    # given
    callback = OAuthCallback()

    # when
    with ThreadPoolExecutor(max_workers=8) as pool:
        tokens = [token for token, _ in pool.map(callback, range(8))]

    # then
    assert {_access_key(token) for token in tokens} == {"ASIAKEY1"}


def test_token_is_signed_with_one_credentials_set_while_they_renew(sts: FakeSts) -> None:
    # given
    sts.credentials_ttl = datetime.timedelta(minutes=5)
    callback = OAuthCallback()
    callback(None)

    # when
    token, _ = callback(None)

    # then
    issued = _access_key(token).removeprefix("ASIAKEY")
    assert int(issued) > 1
    assert _signed_query(token)["X-Amz-Security-Token"] == [f"token{issued}"]


@pytest.mark.usefixtures("paused_gc")
def test_web_identity_recovers_from_failures_within_one_session(sts: FakeSts) -> None:
    # given
    sts.credentials_ttl = datetime.timedelta(minutes=5)
    callback = OAuthCallback()
    sessions_before = _count_sessions()
    callback(None)
    sts.is_failing = True
    for _ in range(3):
        with pytest.raises(ClientError, match="AccessDenied"):
            callback(None)

    # when
    sts.is_failing = False
    callback(None)

    # then
    assert _count_sessions() - sessions_before == 1


def test_expired_credentials_are_not_used(sts: FakeSts) -> None:
    # given
    sts.credentials_ttl = datetime.timedelta(minutes=-1)
    callback = OAuthCallback()

    # when / then
    with pytest.raises(RuntimeError, match="expired"):
        callback(None)


def test_failed_renewal_makes_next_call_read_profile_again(static_keys: Path, role_profile: FakeSts) -> None:
    # given
    callback = OAuthCallback()
    role_profile.is_failing = True
    with pytest.raises(ClientError, match="AccessDenied"):
        callback(None)

    # when
    role_profile.is_failing = False
    static_keys.write_text(_keys("AKIANEW"))
    callback(None)

    # then
    assert "Credential=AKIAOLD/" in role_profile.authorizations[0]
    assert "Credential=AKIANEW/" in role_profile.authorizations[1]


def test_rotated_static_keys_are_picked_up(static_keys: Path) -> None:
    # given
    callback = OAuthCallback()
    callback(None)

    # when
    static_keys.write_text(_keys("AKIANEW"))
    token, _ = callback(None)

    # then
    assert _access_key(token) == "AKIANEW"

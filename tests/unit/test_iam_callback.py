from __future__ import annotations

import os
import base64
import datetime
from pathlib import Path
from threading import Barrier
from urllib.parse import parse_qs, urlparse
from concurrent.futures import ThreadPoolExecutor

import pytest

pytest.importorskip("botocore")
pytest.importorskip("aws_msk_iam_sasl_signer")

import botocore.session  # type: ignore[import]  # noqa: E402
from botocore.exceptions import ClientError, RefreshWithMFAUnsupportedError  # type: ignore[import]  # noqa: E402
from botocore.credentials import RefreshableCredentials  # type: ignore[import]  # noqa: E402

from wunderkafka.callbacks.auth.iam import OAuthCallback, oauth_callback  # noqa: E402

SESSION_NAME = "botocore-session-test"


@pytest.fixture(autouse=True)
def static_aws_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    for key in list(os.environ):
        if key.startswith("AWS_"):
            monkeypatch.delenv(key)
    monkeypatch.setenv("AWS_CONFIG_FILE", str(tmp_path / "config"))
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(tmp_path / "credentials"))
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "AKIDEXAMPLE")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "secret")
    monkeypatch.setenv("AWS_REGION", "ap-southeast-1")


@pytest.fixture
def sessions_created(monkeypatch: pytest.MonkeyPatch) -> list[botocore.session.Session]:
    created: list[botocore.session.Session] = []
    original_init = botocore.session.Session.__init__

    def tracking_init(self: botocore.session.Session, *args: object, **kwargs: object) -> None:
        created.append(self)
        original_init(self, *args, **kwargs)

    monkeypatch.setattr(botocore.session.Session, "__init__", tracking_init)
    return created


def _rotating_credentials(expires_in: datetime.timedelta) -> RefreshableCredentials:
    issued = iter(range(1, 100))

    def refresh() -> dict[str, str]:
        n = next(issued)
        return {
            "access_key": f"ASIAKEY{n}",
            "secret_key": f"secret{n}",
            "token": f"token{n}",
            "expiry_time": (datetime.datetime.now(tz=datetime.timezone.utc) + expires_in).isoformat(),
        }

    return RefreshableCredentials.create_from_metadata(refresh(), refresh, "test")


def _failing_to_renew(error: Exception) -> RefreshableCredentials:
    def refresh() -> dict[str, str]:
        raise error

    metadata = {
        "access_key": "ASIASTALE",
        "secret_key": "stale",
        "token": "stale",
        "expiry_time": (datetime.datetime.now(tz=datetime.timezone.utc) + datetime.timedelta(minutes=5)).isoformat(),
    }
    return RefreshableCredentials.create_from_metadata(metadata, refresh, "test")


RENEWAL_FAILURES = [
    pytest.param(RefreshWithMFAUnsupportedError(), id="mfa-profile"),
    pytest.param(
        ClientError({"Error": {"Code": "InvalidClientTokenId"}}, "AssumeRole"),
        id="rotated-source-profile-keys",
    ),
]


def _signed_url(token: str) -> str:
    return base64.urlsafe_b64decode(token + "=" * (-len(token) % 4)).decode()


def _signed_query(token: str) -> dict[str, list[str]]:
    return parse_qs(urlparse(_signed_url(token)).query)


def _access_key(token: str) -> str:
    return _signed_query(token)["X-Amz-Credential"][0].split("/")[0]


def test_deprecated_callback_reuses_credentials(
    monkeypatch: pytest.MonkeyPatch,
    sessions_created: list[botocore.session.Session],
) -> None:
    credentials = _rotating_credentials(expires_in=datetime.timedelta(hours=1))
    monkeypatch.setattr(botocore.session.Session, "get_credentials", lambda _: credentials)
    monkeypatch.setattr("wunderkafka.callbacks.auth.iam._default_callback", OAuthCallback())
    with pytest.warns(DeprecationWarning, match="OAuthCallback"):
        first, _ = oauth_callback(None)
        second, _ = oauth_callback(None)

    assert len(sessions_created) == 1
    assert _access_key(first) == _access_key(second) == "ASIAKEY1"


def test_credentials_are_resolved_once(
    monkeypatch: pytest.MonkeyPatch,
    sessions_created: list[botocore.session.Session],
) -> None:
    credentials = _rotating_credentials(expires_in=datetime.timedelta(hours=1))
    monkeypatch.setattr(botocore.session.Session, "get_credentials", lambda _: credentials)
    callback = OAuthCallback(SESSION_NAME)

    first_token, first_expiry = callback(None)
    second_token, _ = callback(None)

    assert len(sessions_created) == 1
    assert _access_key(first_token) == _access_key(second_token) == "ASIAKEY1"
    assert _signed_url(first_token).startswith("https://kafka.ap-southeast-1.amazonaws.com/")
    assert isinstance(first_expiry, float)
    assert first_expiry > datetime.datetime.now(tz=datetime.timezone.utc).timestamp()


def test_token_is_signed_with_one_consistent_refreshed_credentials_set(monkeypatch: pytest.MonkeyPatch) -> None:
    # inside botocore's mandatory refresh window every read of live credentials refreshes them
    credentials = _rotating_credentials(expires_in=datetime.timedelta(minutes=5))
    monkeypatch.setattr(botocore.session.Session, "get_credentials", lambda _: credentials)
    callback = OAuthCallback(SESSION_NAME)

    first = _signed_query(callback(None)[0])
    second = _signed_query(callback(None)[0])

    first_key = first["X-Amz-Credential"][0].split("/")[0]
    second_key = second["X-Amz-Credential"][0].split("/")[0]
    assert first_key != second_key
    assert first["X-Amz-Security-Token"] == [first_key.replace("ASIAKEY", "token")]
    assert second["X-Amz-Security-Token"] == [second_key.replace("ASIAKEY", "token")]


@pytest.mark.parametrize("error", RENEWAL_FAILURES)
def test_credentials_that_fail_to_renew_are_resolved_again_on_the_next_call(
    monkeypatch: pytest.MonkeyPatch,
    sessions_created: list[botocore.session.Session],
    error: Exception,
) -> None:
    resolutions = iter([_failing_to_renew(error), _rotating_credentials(expires_in=datetime.timedelta(hours=1))])
    monkeypatch.setattr(botocore.session.Session, "get_credentials", lambda _: next(resolutions))
    callback = OAuthCallback(SESSION_NAME)

    with pytest.raises(type(error)):
        callback(None)
    token, _ = callback(None)

    assert len(sessions_created) == 2
    assert _access_key(token) == "ASIAKEY1"


def test_static_credentials_are_reloaded(monkeypatch: pytest.MonkeyPatch) -> None:
    callback = OAuthCallback()
    assert _access_key(callback(None)[0]) == "AKIDEXAMPLE"
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "AKIDROTATED")
    assert _access_key(callback(None)[0]) == "AKIDROTATED"


def test_concurrent_calls_share_refreshable_credentials(
    monkeypatch: pytest.MonkeyPatch,
    sessions_created: list[botocore.session.Session],
) -> None:
    credentials = _rotating_credentials(expires_in=datetime.timedelta(hours=1))
    monkeypatch.setattr(botocore.session.Session, "get_credentials", lambda _: credentials)
    callback = OAuthCallback()
    start = Barrier(4)

    def sign(_: int) -> str:
        start.wait(timeout=5)
        return _access_key(callback(None)[0])

    with ThreadPoolExecutor(max_workers=4) as pool:
        assert list(pool.map(sign, range(4))) == ["ASIAKEY1"] * 4
    assert len(sessions_created) == 1


@pytest.mark.parametrize(
    ("session_name", "expected"),
    [
        pytest.param(SESSION_NAME, SESSION_NAME, id="named-overrides-env"),
        pytest.param(None, "from-env", id="unnamed-keeps-env"),
    ],
)
def test_role_session_name_is_scoped_to_web_identity_request(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, session_name: str | None, expected: str
) -> None:
    monkeypatch.delenv("AWS_ACCESS_KEY_ID")
    monkeypatch.delenv("AWS_SECRET_ACCESS_KEY")
    monkeypatch.setenv("AWS_ROLE_SESSION_NAME", "from-env")
    monkeypatch.setenv("AWS_ROLE_ARN", "arn:aws:iam::123456789012:role/test")
    token_path = tmp_path / "token"
    token_path.write_text("test-token")
    monkeypatch.setenv("AWS_WEB_IDENTITY_TOKEN_FILE", str(token_path))

    class RequestIntercepted(Exception):
        pass

    def inspect_request(params: dict[str, dict[str, str]], **_: object) -> None:
        assert params["body"]["RoleSessionName"] == expected
        assert os.environ["AWS_ROLE_SESSION_NAME"] == "from-env"
        raise RequestIntercepted

    session = botocore.session.Session()
    session.register("before-call.sts.AssumeRoleWithWebIdentity", inspect_request)
    monkeypatch.setattr(botocore.session, "Session", lambda: session)
    with pytest.raises(RequestIntercepted):
        OAuthCallback(session_name)(None)

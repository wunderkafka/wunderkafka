import os
import warnings
from typing import Any
from functools import partial
from threading import Lock

import botocore.session  # type: ignore[import]
from botocore.exceptions import ClientError, BotoCoreError  # type: ignore[import]
from botocore.credentials import (  # type: ignore[import]
    Credentials,
    CredentialProvider,
    ReadOnlyCredentials,
    RefreshableCredentials,
)
from aws_msk_iam_sasl_signer import MSKAuthTokenProvider

from wunderkafka.time import ts2dt
from wunderkafka.logger import logger

Token = str
ExpirySeconds = float


def _set_session_name(session_name: str, params: dict[str, object], **_: object) -> None:
    params["RoleSessionName"] = session_name


class _FrozenCredentialProvider(CredentialProvider):
    # the signer reads key, secret and token one by one; a refresh in between would mix two sets
    METHOD = "wunderkafka-frozen"

    def __init__(self, credentials: Credentials) -> None:
        super().__init__()
        self._credentials = credentials

    def load(self) -> ReadOnlyCredentials:
        return self._credentials.get_frozen_credentials()


class OAuthCallback:
    """MSK IAM ``oauth_cb`` that reuses credentials only when botocore can refresh them."""

    def __init__(self, session_name: str | None = None):
        self.session_name = session_name
        self._credentials: RefreshableCredentials | None = None
        self._lock = Lock()

    def _resolve(self) -> Credentials:
        session = botocore.session.Session()
        if self.session_name:
            session.register(
                "provide-client-params.sts.AssumeRoleWithWebIdentity",
                partial(_set_session_name, self.session_name),
            )
        credentials = session.get_credentials()
        if credentials is None:
            msg = "No AWS credentials found for MSK IAM auth"
            raise RuntimeError(msg)
        return credentials

    # as the librdkafka on `sasl.oauthbearer.config` doc says,
    #   "The format is implementation-dependent and must be parsed accordingly"
    # so we can't annotate `_` with something meaningful.
    # we just don't use it for now
    def __call__(self, _: Any) -> tuple[Token, ExpirySeconds]:  # noqa: ANN401
        region = os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION")
        if not region:
            msg = "Region not set - export AWS_REGION or AWS_DEFAULT_REGION before running."
            raise RuntimeError(msg)

        # Keep resolution and failure recovery atomic for callers sharing this callback.
        with self._lock:
            credentials = self._credentials
            if credentials is None:
                credentials = self._resolve()
                # Static keys can rotate without causing a local signing error.
                if isinstance(credentials, RefreshableCredentials):
                    self._credentials = credentials
            provider = _FrozenCredentialProvider(credentials)
            try:
                auth_token, expiry_ms = MSKAuthTokenProvider.generate_auth_token_from_credentials_provider(
                    region, provider
                )
            except (BotoCoreError, ClientError):
                self._credentials = None
                raise
        logger.info(f"Generated auth token for region {region} with expiry {ts2dt(expiry_ms)}")
        # Note that this library expects oauth_cb to return expiry time in seconds since epoch,
        # while the token generator returns expiry in ms
        return auth_token, expiry_ms / 1000


_default_callback = OAuthCallback()


def oauth_callback(_: Any) -> tuple[Token, ExpirySeconds]:  # noqa: ANN401
    """Deprecated compatibility callback sharing refreshable credentials across calls."""
    warnings.warn("oauth_callback is deprecated, use OAuthCallback() instead.", DeprecationWarning, stacklevel=2)
    return _default_callback(_)

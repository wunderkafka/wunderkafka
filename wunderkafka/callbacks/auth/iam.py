import os
import warnings
from typing import Any
from threading import Lock

from botocore.session import Session
from botocore.credentials import CredentialProvider, ReadOnlyCredentials, RefreshableCredentials
from aws_msk_iam_sasl_signer import MSKAuthTokenProvider

from wunderkafka.time import ts2dt
from wunderkafka.logger import logger

Token = str
ExpirySeconds = float


class _SessionCredentialProvider(CredentialProvider):
    def load(self) -> ReadOnlyCredentials:
        credentials = self.session.get_credentials()
        if credentials is not None and not isinstance(credentials, RefreshableCredentials):
            # the session caches static keys forever, while its provider chain re-reads them and sees rotated ones
            credentials = self.session.get_component("credential_provider").load_credentials()
        if credentials is None:
            msg = "No AWS credentials found for MSK IAM auth"
            raise RuntimeError(msg)
        # the signer reads key, secret and token one by one; a refresh in between would mix two sets
        return credentials.get_frozen_credentials()


class OAuthCallback:
    """MSK IAM ``oauth_cb``.

    Keeps one botocore session: a session per token leaves megabytes of cyclic garbage behind on every refresh.
    """

    def __init__(self, session_name: str | None = None):
        self.session_name = session_name
        self._session: Session | None = None
        self._lock = Lock()

    # as the librdkafka on `sasl.oauthbearer.config` doc says,
    #   "The format is implementation-dependent and must be parsed accordingly"
    # so we can't annotate `_` with something meaningful.
    # we just don't use it for now
    def __call__(self, _: Any) -> tuple[Token, ExpirySeconds]:  # noqa: ANN401
        region = os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION")
        if not region:
            msg = "Region not set - export AWS_REGION or AWS_DEFAULT_REGION before running."
            raise RuntimeError(msg)

        with self._lock:
            session = self._session = self._session or self._create_session()
            try:
                auth_token, expiry_ms = MSKAuthTokenProvider.generate_auth_token_from_credentials_provider(
                    region, _SessionCredentialProvider(session)
                )
            except Exception:
                # a session parses AWS profiles only once, so the next call needs a new one to see them fixed
                self._session = None
                raise
        logger.info(f"Generated auth token for region {region} with expiry {ts2dt(expiry_ms)}")
        # Note that this library expects oauth_cb to return expiry time in seconds since epoch,
        # while the token generator returns expiry in ms
        return auth_token, expiry_ms / 1000

    def _create_session(self) -> Session:
        session = Session()
        if self.session_name:
            session.register("provide-client-params.sts.AssumeRoleWithWebIdentity", self._set_role_session_name)
        return session

    def _set_role_session_name(self, **event: Any) -> None:  # noqa: ANN401
        """Botocore itself takes this name only from a profile or the environment, which is shared by all threads."""
        event["params"]["RoleSessionName"] = self.session_name


_default_callback = OAuthCallback()


def oauth_callback(_: Any) -> tuple[Token, ExpirySeconds]:  # noqa: ANN401
    warnings.warn("oauth_callback is deprecated, use OAuthCallback() instead.", DeprecationWarning, stacklevel=2)
    return _default_callback(_)

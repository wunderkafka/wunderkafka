import os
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
    _refreshable: RefreshableCredentials | None = None

    def load(self) -> ReadOnlyCredentials:
        # static keys are looked up on every call, as they may have been rotated
        credentials = self._refreshable or self.session.get_component("credential_provider").load_credentials()
        if credentials is None:
            msg = "No AWS credentials found for MSK IAM auth"
            raise RuntimeError(msg)
        # the signer reads key, secret and token one by one; a refresh in between would mix two sets
        frozen: ReadOnlyCredentials = credentials.get_frozen_credentials()
        if isinstance(credentials, RefreshableCredentials):
            # botocore>=1.45 silently returns expired credentials when it fails to refresh them
            if credentials.refresh_needed(refresh_in=0):
                msg = "AWS credentials for MSK IAM auth have expired and were not refreshed"
                raise RuntimeError(msg)
            self._refreshable = credentials
        return frozen


class OAuthCallback:
    """MSK IAM ``oauth_cb``.

    Keeps one botocore session: a session per token leaves megabytes of cyclic garbage behind on every refresh.
    """

    def __init__(self, session_name: str | None = None):
        self.session_name = session_name
        self._provider: _SessionCredentialProvider | None = None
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
            provider = self._provider = self._provider or _SessionCredentialProvider(self._create_session())
            try:
                auth_token, expiry_ms = MSKAuthTokenProvider.generate_auth_token_from_credentials_provider(
                    region, provider
                )
            except Exception:
                # librdkafka retries every 10 seconds, so keep the session or a long STS outage would pile them up;
                # AWS profiles are the exception: a session parses them only once and would not see them fixed
                has_profiles = provider.session.available_profiles
                self._provider = None if has_profiles else _SessionCredentialProvider(provider.session)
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


oauth_callback = OAuthCallback()

import os
import re
import json
from typing import Any, Optional
from urllib.parse import unquote

from wunderkafka.logger import logger
from wunderkafka.config.krb.rdkafka import init_kerberos
from wunderkafka.schema_registry.abc import AbstractHTTPClient
from wunderkafka.config.schema_registry import SRConfig
from wunderkafka.schema_registry.compat import http
from wunderkafka.config.krb.schema_registry import HTTPKerberosAuth


def _split_credentials(url: str) -> tuple[str, tuple[str, str]]:
    # urlsplit fails on "[" and "]" in a password, while requests and httpx accept them
    match = re.match(r"([^/?#]+://)([^/?#]*)@", url)
    if match is None:
        return url, ("", "")
    username, _, password = match[2].partition(":")
    return match[1] + url[match.end() :], (unquote(username), unquote(password))


class KerberizableHTTPClient(AbstractHTTPClient):
    def __init__(
        self,
        config: SRConfig,
        *,
        requires_kerberos: bool = False,
        save_replay: bool = False,
        cmd_kinit: Optional[str] = None,
        krb_timeout: int = 60,
    ) -> None:
        self._base_url, credentials = _split_credentials(config.url)

        s = http.Session()
        if requires_kerberos and cmd_kinit is not None:
            init_kerberos(cmd_kinit, krb_timeout)
            s.auth = HTTPKerberosAuth(
                principal=config.sasl_username,
                mutual_authentication=config.mutual_auth,
            )
        elif any(credentials):
            s.auth = credentials

        if config.ssl_certificate_location is not None:
            if config.ssl_key_location is not None:
                s.cert = (config.ssl_certificate_location, config.ssl_key_location)
            else:
                s.cert = config.ssl_certificate_location

        if config.ssl_key_location is not None:
            s.verify = config.ssl_ca_location

        accept = ", ".join(
            [
                "application/vnd.schemaregistry.v1+json",
                "application/vnd.schemaregistry+json",
                "application/json",
            ]
        )
        s.headers.update(
            {
                "Accept": accept,
                "Content-Type": "application/vnd.schemaregistry.v1+json",
            }
        )

        self._session = s

        self._save_replay = save_replay

    @property
    def base_url(self) -> str:
        return str(self._base_url)

    def close(self) -> None:
        self._session.close()

    def make_request(
        self,
        relative_url: str,
        method: str = "GET",
        body: Any = None,
        query: Any = None,
    ) -> Any:
        url = "/".join([self._base_url.rstrip("/"), relative_url.lstrip("/")])
        logger.debug(f"{method}: {url}")
        response = self._session.request(method, url, json=body, params=query)
        # ToDo(aa.perelygin): more informative message when fail
        if response.status_code >= 400:
            logger.error(f"HTTPError for url: {url}, more details: {response.content}")

        response.raise_for_status()

        self._dump(method, relative_url, response)
        return response.json()

    def _dump(self, method: str, relative_url: str, response: http.Response) -> None:
        if self._save_replay:
            filename = f"{method}/{relative_url}.json"
            dir_name = os.path.dirname(filename)
            os.makedirs(dir_name, exist_ok=True)
            with open(filename, "w") as fl:
                json.dump(response.json(), fl)

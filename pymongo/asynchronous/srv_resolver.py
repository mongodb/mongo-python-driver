# Copyright 2019-present MongoDB, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License"); you
# may not use this file except in compliance with the License.  You
# may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or
# implied.  See the License for the specific language governing
# permissions and limitations under the License.

"""Support for resolving hosts and options from mongodb+srv:// URIs."""

from __future__ import annotations

import ipaddress
import random
from typing import TYPE_CHECKING, Any

from pymongo._psl import SPECIAL_USE_LABELS, _to_punycode, is_public_suffix
from pymongo._telemetry import log_srv_monitor_invalid_host
from pymongo.common import CONNECT_TIMEOUT
from pymongo.errors import ConfigurationError

if TYPE_CHECKING:
    from collections.abc import Callable

    from dns import resolver

_IS_SYNC = False

# A domain name has at least two labels: "example.com".
_MIN_DOMAIN_LABELS = 2
# An SRV host must have at least three labels: "_mongodb._tcp.example.com".
_MIN_SRV_HOST_LABELS = 3


# dnspython can return bytes or str from various parts
# of its API depending on version. We always want str.
def maybe_decode(text: str | bytes) -> str:
    """Decode bytes to str, returning str inputs unchanged."""
    if isinstance(text, bytes):
        return text.decode()
    return text


# PYTHON-2667 Lazily call dns.resolver methods for compatibility with eventlet.
async def _resolve(*args: Any, **kwargs: Any) -> resolver.Answer:
    if _IS_SYNC:
        from dns import resolver

        return resolver.resolve(*args, **kwargs)
    else:
        from dns import asyncresolver

        return await asyncresolver.resolve(*args, **kwargs)  # type:ignore[return-value]


_INVALID_HOST_MSG = (
    "Invalid URI host: %s is not a valid hostname for 'mongodb+srv://'. "
    "Did you mean to use 'mongodb://'?"
)


class _SrvResolver:
    def __init__(
        self,
        fqdn: str,
        connect_timeout: float | None,
        srv_service_name: str,
        srv_max_hosts: int = 0,
        srv_allowed_hosts_suffix: str | None = None,
        srv_host_validator: Callable[[str], bool] | None = None,
    ):
        self.__fqdn = fqdn.lower()
        self.__srv = srv_service_name
        self.__connect_timeout = connect_timeout or CONNECT_TIMEOUT
        self.__srv_max_hosts = srv_max_hosts or 0
        self.__srv_host_validator = srv_host_validator
        # parse_uri() can call this constructor independently of AsyncMongoClient.
        if srv_host_validator is not None and srv_allowed_hosts_suffix is not None:
            raise ConfigurationError(
                "Cannot specify both srv_host_validator and srvAllowedHostsSuffix"
            )
        self.__srv_allowed_hosts_suffix = None
        if srv_allowed_hosts_suffix is not None:
            suffix = srv_allowed_hosts_suffix.strip(".")
            if not suffix:
                raise ConfigurationError(
                    f"srvAllowedHostsSuffix must not be empty, got: {srv_allowed_hosts_suffix!r}"
                )
            suffix = _to_punycode(suffix).lower()

            is_special_use = suffix in SPECIAL_USE_LABELS
            if len(suffix.split(".")) < _MIN_DOMAIN_LABELS and not is_special_use:
                raise ConfigurationError(
                    f"srvAllowedHostsSuffix must contain at least {_MIN_DOMAIN_LABELS} "
                    f"'.' separated labels, got: {srv_allowed_hosts_suffix}"
                )

            if not is_special_use and is_public_suffix(suffix):
                raise ConfigurationError(
                    f"srvAllowedHostsSuffix must not be a public suffix, "
                    f"got: {srv_allowed_hosts_suffix}"
                )
            self.__srv_allowed_hosts_suffix = "." + suffix

        try:
            ipaddress.ip_address(fqdn)
            raise ConfigurationError(_INVALID_HOST_MSG % ("an IP address",))
        except ValueError:
            pass
        try:
            split_fqdn = self.__fqdn.split(".")
            self.__plist = split_fqdn[1:] if len(split_fqdn) > _MIN_DOMAIN_LABELS else split_fqdn
        except Exception:
            raise ConfigurationError(_INVALID_HOST_MSG % (fqdn,)) from None
        self.__slen = len(self.__plist)
        self.nparts = len(split_fqdn)

    async def get_options(self) -> str | None:
        from dns import resolver

        try:
            results = await _resolve(self.__fqdn, "TXT", lifetime=self.__connect_timeout)
        except (resolver.NoAnswer, resolver.NXDOMAIN):
            # No TXT records
            return None
        except Exception as exc:
            raise ConfigurationError(str(exc)) from exc
        if len(results) > 1:
            raise ConfigurationError("Only one TXT record is supported")
        return (b"&".join([b"".join(res.strings) for res in results])).decode("utf-8")  # type: ignore[attr-defined]

    async def _resolve_uri(self, is_polling: bool) -> resolver.Answer:
        try:
            results = await _resolve(
                "_" + self.__srv + "._tcp." + self.__fqdn, "SRV", lifetime=self.__connect_timeout
            )
        except Exception as exc:
            if is_polling:
                # Raise the original error.
                raise
            # Else, raise all errors as ConfigurationError.
            raise ConfigurationError(str(exc)) from exc
        return results

    def _validate_host(self, srv_host: str) -> None:
        """Raise ConfigurationError if an SRV-returned host fails verification."""
        if self.__srv_host_validator is not None:
            try:
                allowed = self.__srv_host_validator(srv_host)
            except Exception as exc:
                raise ConfigurationError(
                    f"srv_host_validator raised an exception for SRV host {srv_host}: {exc}"
                ) from exc
            if not isinstance(allowed, bool):
                raise ConfigurationError(
                    f"srv_host_validator must return a bool for SRV host {srv_host}, "
                    f"not {type(allowed).__name__}"
                )
            if not allowed:
                raise ConfigurationError(
                    f"Invalid SRV host: {srv_host} was rejected by srv_host_validator"
                )
        elif self.__srv_allowed_hosts_suffix is not None:
            if not srv_host.endswith(self.__srv_allowed_hosts_suffix):
                raise ConfigurationError(f"Invalid SRV host: {srv_host}")
        else:
            if self.__fqdn == srv_host and self.nparts < _MIN_SRV_HOST_LABELS:
                raise ConfigurationError(
                    "Invalid SRV host: return address is identical to SRV hostname"
                )
            try:
                nlist = srv_host.split(".")[1:][-self.__slen :]
            except Exception as exc:
                raise ConfigurationError(f"Invalid SRV host: {srv_host}") from exc
            if self.__plist != nlist:
                raise ConfigurationError(f"Invalid SRV host: {srv_host}")

    async def _get_srv_response_and_hosts(
        self, is_polling: bool
    ) -> tuple[resolver.Answer, list[tuple[str, Any]]]:
        results = await self._resolve_uri(is_polling)

        # Construct address tuples
        nodes = [
            (maybe_decode(res.target.to_text(omit_final_dot=True)).lower(), res.port)  # type: ignore[attr-defined]
            for res in results
        ]

        # Validate hosts.
        valid_nodes = []
        for node in nodes:
            try:
                self._validate_host(node[0])
            except ConfigurationError as exc:
                if not is_polling:
                    raise
                log_srv_monitor_invalid_host(node[0], exc)
            else:
                valid_nodes.append(node)
        nodes = valid_nodes
        if self.__srv_max_hosts:
            nodes = random.sample(nodes, min(self.__srv_max_hosts, len(nodes)))
        return results, nodes

    async def get_hosts(self) -> list[tuple[str, Any]]:
        _, nodes = await self._get_srv_response_and_hosts(is_polling=False)
        return nodes

    async def get_hosts_and_min_ttl(self) -> tuple[list[tuple[str, Any]], int]:
        results, nodes = await self._get_srv_response_and_hosts(is_polling=True)
        rrset = results.rrset
        ttl = rrset.ttl if rrset else 0
        return nodes, ttl

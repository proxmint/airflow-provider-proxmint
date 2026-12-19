"""The Proxmint gateway as an Airflow connection.

Targeting rides in the proxy username: the login, then ``__``, then ``key.value``
parameters joined by ``;``, for example ``login__cr.us;city.newyork;sessid.ab12;sessttl.30``.
"""

from __future__ import annotations

import hashlib
import re
import unicodedata
from typing import Any
from urllib.parse import quote

import requests

try:  # Airflow 3
    from airflow.sdk import BaseHook
except ImportError:  # Airflow 2
    from airflow.hooks.base import BaseHook

HOST = "gw.proxmint.com"
PORT = 823
TRACE_URL = "https://www.cloudflare.com/cdn-cgi/trace"

# What the gateway puts in the status line when it refuses a request itself.
GATEWAY_ERRORS = {
    "SITE_PERMANENTLY_BLOCKED": "The site is on the network's blocked list: https://proxmint.com/docs/blocked-websites",
    "PORT_BLOCKED": "The destination port is closed. Web traffic works on 80, 443, 8080, 8443, 8888 and 8090.",
    "HOST_BLOCKED": "You blocked this host yourself under Blocked hosts on your product page.",
    "NO_USER": "The gateway doesn't recognise the login. Copy the credentials again from your dashboard.",
    "TRAFFIC_EXHAUSTED": "The product's bandwidth is used up. Add a pack at https://proxmint.com/pricing",
    "THREADS_EXHAUSTED": "Too many connections at once. Lower your concurrency.",
    "USER_BLOCKED": "The proxy user is blocked, usually after many wrong passwords. Contact support@proxmint.com",
    "NO_HOST_CONNECTION": "The exit IP couldn't reach the site. Retry: a new request gets a new IP.",
    "NO_RAY": "No IPs match your targeting. Drop the city, ZIP or ASN, or check the location spelling.",
}

_FOLD = str.maketrans(
    {"ł": "l", "ø": "o", "æ": "ae", "œ": "oe", "ß": "ss", "đ": "d", "ð": "d", "þ": "th", "ı": "i", "ħ": "h"}
)


class GatewayError(Exception):
    """The Proxmint gateway refused the request (bad login, no bandwidth, blocked site...)."""


def _geo(value: str) -> str:
    """A place name in the gateway's form: "São Paulo" -> saopaulo, "Łódź" -> lodz."""
    s = unicodedata.normalize("NFKD", value.lower())
    s = "".join(c for c in s if not unicodedata.combining(c)).translate(_FOLD)
    return re.sub(r"[^a-z0-9]", "", s)


def proxy_username(
    login: str,
    *,
    country: str | None = None,
    state: str | None = None,
    city: str | None = None,
    zip_code: str | None = None,
    asn: str | int | None = None,
    session_id: str | None = None,
    session_minutes: int = 120,
) -> str:
    """The login with targeting and sticky-session parameters appended.

    ``session_id`` can be any string, such as a run id: equal strings give the same exit IP.
    """
    if (state or city or zip_code or asn) and not country:
        raise ValueError("state, city, zip_code and asn need a country as well.")
    if country and not re.fullmatch(r"[A-Za-z]{2}", country):
        raise ValueError(f'country must be a two-letter ISO 3166-1 code such as "de", got {country!r}')
    params = []
    if country:
        params.append("cr." + country.lower())
    if city:
        params.append("city." + _geo(city))
    if state:
        params.append("state." + _geo(state))
    if zip_code:
        params.append("zip." + re.sub(r"[^A-Za-z0-9]", "", str(zip_code)))
    if asn:
        params.append("asn." + re.sub(r"\D", "", str(asn)))
    if session_id:
        # Hashed, because run ids hold characters and lengths the gateway doesn't take.
        params.append("sessid." + hashlib.sha256(session_id.encode()).hexdigest()[:12])
        params.append(f"sessttl.{max(1, min(120, round(session_minutes)))}")
    return f"{login}__{';'.join(params)}" if params else login


class ProxmintHook(BaseHook):
    """Sends requests through one Proxmint product.

    The connection holds the proxy username and password from the product's page in the
    dashboard. Host and port default to the gateway's.
    """

    conn_name_attr = "proxmint_conn_id"
    default_conn_name = "proxmint_default"
    conn_type = "proxmint"
    hook_name = "Proxmint"

    def __init__(self, proxmint_conn_id: str = default_conn_name, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.proxmint_conn_id = proxmint_conn_id

    @classmethod
    def get_ui_field_behaviour(cls) -> dict[str, Any]:
        return {
            "hidden_fields": ["schema", "extra"],
            "relabeling": {"login": "Proxy username", "password": "Proxy password"},
            "placeholders": {"host": HOST, "port": str(PORT)},
        }

    def get_proxy_url(self, **targeting: Any) -> str:
        """``http://user:pass@host:port`` for any client. Takes :func:`proxy_username`'s arguments."""
        conn = self.get_connection(self.proxmint_conn_id)
        if not conn.login or not conn.password:
            raise ValueError(f"Connection {self.proxmint_conn_id!r} needs the proxy username and password.")
        user = proxy_username(conn.login, **targeting)
        return f"http://{quote(user, safe='')}:{quote(conn.password, safe='')}@{conn.host or HOST}:{conn.port or PORT}"

    def get_conn(self, **targeting: Any) -> requests.Session:
        """A session whose every request leaves through the gateway."""
        url = self.get_proxy_url(**targeting)
        session = requests.Session()
        session.trust_env = False  # a worker's NO_PROXY must not send a request out directly
        session.proxies = {"http": url, "https": url}
        return session

    def run(self, url: str, *, method: str = "GET", timeout: float = 60, headers: dict | None = None, **targeting: Any):
        """One request through the proxy. A refusal by the gateway raises :class:`GatewayError`."""
        with self.get_conn(**targeting) as session:
            try:
                response = session.request(method, url, headers=headers, timeout=timeout)
            except requests.exceptions.ProxyError as e:  # HTTPS: the refusal answers the CONNECT
                reason = next((k for k in GATEWAY_ERRORS if re.search(rf"\b{k}\b", str(e))), None)
                if reason is None:
                    raise
                raise GatewayError(f"{reason}: {GATEWAY_ERRORS[reason]}") from None
        reason = (response.reason or "").strip().upper()
        if reason in GATEWAY_ERRORS:  # plain HTTP: the refusal is the answer
            raise GatewayError(f"{reason}: {GATEWAY_ERRORS[reason]}")
        return response

    def test_connection(self) -> tuple[bool, str]:
        """The Test button: one small request, reporting the exit IP and its country."""
        try:
            response = self.run(TRACE_URL, timeout=30)
            response.raise_for_status()
            trace = dict(line.split("=", 1) for line in response.text.splitlines() if "=" in line)
            return True, f"Connected. Exit IP {trace['ip']}, country {trace.get('loc', 'unknown')}."
        except Exception as e:
            return False, str(e)

"""Runs a real DAG against a local stand-in for the gateway. No network, no account."""

import base64
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from airflow_provider_proxmint import get_provider_info
from airflow_provider_proxmint.hook import GatewayError, ProxmintHook, proxy_username
from airflow_provider_proxmint.operator import ProxmintFetchOperator

PASSWORD = "p@ss:w/rd"


@pytest.fixture
def gateway(monkeypatch):
    """An HTTP proxy that records the login of each request and answers it itself."""
    logins = []

    class Proxy(BaseHTTPRequestHandler):
        def login(self):
            scheme, _, value = self.headers.get("Proxy-Authorization", "").partition(" ")
            assert scheme == "Basic"
            user, _, password = base64.b64decode(value).decode().partition(":")
            assert password == PASSWORD
            logins.append(user)

        def do_GET(self):
            self.login()
            if "blocked" in self.path:
                self.send_response(403, "SITE_PERMANENTLY_BLOCKED")
                self.end_headers()
                return
            self.send_response(404 if "missing" in self.path else 200)
            self.end_headers()
            self.wfile.write(f"page {self.path}".encode())

        def do_CONNECT(self):
            self.login()
            self.send_response(403, "TRAFFIC_EXHAUSTED")
            self.end_headers()

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Proxy)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    monkeypatch.setenv(
        "AIRFLOW_CONN_PROXMINT_DEFAULT",
        '{"conn_type": "proxmint", "login": "user1", "password": "%s", "host": "127.0.0.1", "port": %d}'
        % (PASSWORD, server.server_port),
    )
    monkeypatch.setenv("NO_PROXY", "*")  # must not let a request out directly
    yield logins
    server.shutdown()


def test_username():
    assert proxy_username("u") == "u"
    assert proxy_username("u", country="US", city="New York") == "u__cr.us;city.newyork"
    assert proxy_username("u", country="pl", city="Łódź") == "u__cr.pl;city.lodz"
    a = proxy_username("u", session_id="manual__2026-12-19T05:40:00+00:00", session_minutes=500)
    assert a.startswith("u__sessid.") and a.endswith(";sessttl.120")
    assert a == proxy_username("u", session_id="manual__2026-12-19T05:40:00+00:00", session_minutes=500)
    with pytest.raises(ValueError):
        proxy_username("u", city="Berlin")
    with pytest.raises(ValueError):
        proxy_username("u", country="Germany")


def test_hook(gateway):
    hook = ProxmintHook()
    assert hook.run("http://shop.example/a", country="de").text == "page http://shop.example/a"
    assert gateway == ["user1__cr.de"]
    with pytest.raises(GatewayError, match="SITE_PERMANENTLY_BLOCKED"):
        hook.run("http://blocked.example/")
    with pytest.raises(GatewayError, match="TRAFFIC_EXHAUSTED"):
        hook.run("https://shop.example/")
    ok, message = hook.test_connection()
    assert not ok and "TRAFFIC_EXHAUSTED" in message
    assert PASSWORD not in message


def test_dag_run_keeps_one_session(gateway):
    from proxmint_sticky import dag

    run = dag.test()
    assert str(getattr(run.state, "value", run.state)) == "success"
    assert len(gateway) == 2 and gateway[0] == gateway[1]
    assert gateway[0].startswith("user1__cr.us;sessid.")


def test_http_error_fails_the_task(gateway):
    op = ProxmintFetchOperator(task_id="t", url="http://shop.example/missing")
    with pytest.raises(Exception, match="404"):
        op.execute({})


def test_provider_is_registered():
    from airflow.providers_manager import ProvidersManager

    manager = ProvidersManager()
    assert "airflow-provider-proxmint" in manager.providers
    assert manager.hooks["proxmint"].hook_name == ProxmintHook.hook_name
    assert get_provider_info()["versions"][0] == manager.providers["airflow-provider-proxmint"].version

"""Fetch one URL through a Proxmint proxy."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

try:  # Airflow 3
    from airflow.sdk import BaseOperator
except ImportError:  # Airflow 2
    from airflow.models import BaseOperator

from airflow_provider_proxmint.hook import ProxmintHook


class ProxmintFetchOperator(BaseOperator):
    """Returns the response body as XCom, and fails the task on an HTTP error status.

    Pass ``session_id="{{ run_id }}"`` to keep one exit IP for every task of a DAG run.
    For large pages or files use :class:`ProxmintHook` in a task and write to storage.
    """

    template_fields: Sequence[str] = (
        "url", "headers", "country", "state", "city", "zip_code", "asn", "session_id",
    )

    def __init__(
        self,
        *,
        url: str,
        proxmint_conn_id: str = ProxmintHook.default_conn_name,
        headers: dict[str, str] | None = None,
        timeout: float = 60,
        country: str | None = None,
        state: str | None = None,
        city: str | None = None,
        zip_code: str | None = None,
        asn: str | int | None = None,
        session_id: str | None = None,
        session_minutes: int = 120,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.url = url
        self.proxmint_conn_id = proxmint_conn_id
        self.headers = headers
        self.timeout = timeout
        self.country = country
        self.state = state
        self.city = city
        self.zip_code = zip_code
        self.asn = asn
        self.session_id = session_id
        self.session_minutes = session_minutes

    def execute(self, context: Any) -> str:
        response = ProxmintHook(self.proxmint_conn_id).run(
            self.url,
            headers=self.headers,
            timeout=self.timeout,
            country=self.country,
            state=self.state,
            city=self.city,
            zip_code=self.zip_code,
            asn=self.asn,
            session_id=self.session_id,
            session_minutes=self.session_minutes,
        )
        self.log.info("%s answered %s, %d bytes", self.url, response.status_code, len(response.content))
        response.raise_for_status()
        return response.text

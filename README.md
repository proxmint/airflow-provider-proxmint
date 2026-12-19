# airflow-provider-proxmint

Apache Airflow provider for [Proxmint](https://proxmint.com). It sends the HTTP requests of a DAG
through residential, premium residential, datacenter or 4G/5G mobile proxies, with country, state,
city, ZIP and ASN targeting. A DAG run can keep one exit IP across all its tasks.

Typical DAGs: checking prices or search results as a visitor from another country sees them, ad
verification, and collecting public data on a schedule.

```bash
pip install airflow-provider-proxmint
```

Works with Airflow 2.10+ and 3.x; tested on 2.11.2 and 3.4.1. You need a Proxmint account with an active proxy product.

## Connection

Add a connection of type **Proxmint**, with the proxy username and password from your product's
page in the [dashboard](https://proxmint.com/dashboard). Host and port default to
`gw.proxmint.com` and `823`. Or set it in the environment:

```bash
export AIRFLOW_CONN_PROXMINT_DEFAULT='{"conn_type": "proxmint", "login": "USERNAME", "password": "PASSWORD"}'
```

## Operator

```python
from airflow_provider_proxmint.operator import ProxmintFetchOperator

ProxmintFetchOperator(
    task_id="price_page_de",
    url="https://example.com/product/42",
    country="de",
    session_id="{{ run_id }}",  # one exit IP for every task of this run
)
```

It returns the response body as XCom, and fails the task on a 4xx or 5xx answer, so Airflow's
retries apply. `url`, `headers` and all targeting fields are templated.

## Hook

Use the hook in a task when you need the full response, or when the data belongs in storage
instead of XCom:

```python
from airflow.sdk import task  # Airflow 2: from airflow.decorators import task
from airflow_provider_proxmint.hook import ProxmintHook

@task
def save_page():
    response = ProxmintHook().run("https://example.com/", country="us", city="New York")
    ...
```

- `run(url, method="GET", headers=None, timeout=60, **targeting)` returns a `requests.Response`.
- `get_conn(**targeting)` returns a `requests.Session` that uses the proxy.
- `get_proxy_url(**targeting)` returns the proxy URL for another client, such as Playwright or Scrapy.
  It contains the password, so don't log it or push it to XCom.

| Targeting | Values |
|---|---|
| `country` | two-letter code, such as `"de"` |
| `state`, `city`, `zip_code`, `asn` | need a country as well |
| `session_id` | any string; equal strings keep the same exit IP. Without it, every request gets a new IP |
| `session_minutes` | how long a session keeps its IP, 1 to 120 (the default) |

A residential IP can drop before its session ends if the device behind it goes offline. The next
request then gets a new one.

State, city, ZIP and ASN targeting uses 2 GB of a pack for every 1 GB delivered, except on premium
residential. Country targeting costs nothing extra.

If the gateway refuses a request, the hook raises `GatewayError` with the reason, for example
`TRAFFIC_EXHAUSTED` or `SITE_PERMANENTLY_BLOCKED`.

## Licence

MIT

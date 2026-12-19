"""Apache Airflow provider for Proxmint proxies."""

__version__ = "0.1.0"


def get_provider_info() -> dict:
    """Read by Airflow through the ``apache_airflow_provider`` entry point."""
    return {
        "package-name": "airflow-provider-proxmint",
        "name": "Proxmint",
        "description": "Run DAG requests through Proxmint proxies.",
        "versions": [__version__],
        "connection-types": [
            {
                "connection-type": "proxmint",
                "hook-class-name": "airflow_provider_proxmint.hook.ProxmintHook",
            }
        ],
    }

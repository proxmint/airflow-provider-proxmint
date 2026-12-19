"""Points Airflow at a throwaway home and at tests/dags, before anything imports it."""

import os
import subprocess
import sys
import tempfile
from pathlib import Path

home = tempfile.TemporaryDirectory(prefix="airflow-proxmint-")
os.environ.update(
    AIRFLOW_HOME=home.name,
    AIRFLOW__CORE__DAGS_FOLDER=str(Path(__file__).parent / "dags"),
    AIRFLOW__CORE__LOAD_EXAMPLES="False",
)
subprocess.run([sys.executable, "-m", "airflow", "db", "migrate"], check=True, capture_output=True)

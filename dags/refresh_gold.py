"""DAG Airflow — rafraîchissement des exports Gold (partie 4).

Exécute le pipeline de la partie traitement
(processing/run_pipeline.py : Kafka -> Spark -> exports Gold JSON)
toutes les 2 minutes. Le dashboard lit ensuite ces exports.

Configuration par variables d'environnement :
- TELEMFLUX_REPO_DIR : racine du dépôt (défaut : dossier parent de dags/)
- TELEMFLUX_WORK_DIR : dossier de travail du pipeline (défaut : /work,
  exports dans <work-dir>/exports)
- KAFKA_BOOTSTRAP_SERVERS : défaut kafka:29092 (réseau compose.yaml)
- KAFKA_TOPIC : défaut positions
"""

import os
import subprocess
import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow.decorators import dag, task


@dag(
    schedule="*/2 * * * *",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(seconds=30)},
    tags=["ISSE-05", "telemflux"],
)
def refresh_gold():
    @task(execution_timeout=timedelta(minutes=20))
    def run_processing_pipeline():
        repo = Path(
            os.getenv("TELEMFLUX_REPO_DIR", Path(__file__).resolve().parent.parent)
        )
        command = [
            sys.executable,
            str(repo / "processing" / "run_pipeline.py"),
            "--bootstrap-servers",
            os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"),
            "--topic",
            os.getenv("KAFKA_TOPIC", "positions"),
            "--work-dir",
            os.getenv("TELEMFLUX_WORK_DIR", "/work"),
        ]
        result = subprocess.run(
            command, cwd=repo / "processing",
            capture_output=True, text=True, timeout=1150,
        )
        if result.returncode != 0:
            raise RuntimeError(
                f"run_pipeline.py a échoué (code {result.returncode}) :\n"
                f"{result.stdout[-2000:]}\n{result.stderr[-2000:]}"
            )
        return result.stdout.strip().splitlines()[-6:]

    run_processing_pipeline()


refresh_gold()

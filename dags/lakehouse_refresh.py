import os
import subprocess
import sys

from datetime import datetime, timedelta, timezone, date
from pathlib import Path

from airflow.decorators import dag, task
from airflow.operators.python import get_current_context


REPO = Path(__file__).resolve().parent.parent


def processing_day():
    context = get_current_context()
    day = os.getenv("TELEMFLUX_DAY") or context[
        "data_interval_start"
    ].strftime("%Y-%m-%d")
    return date.fromisoformat(day).isoformat()


def run_spark(script, *args):
    env = os.environ.copy()
    env["PYSPARK_PYTHON"] = "/usr/local/bin/python"
    env["PYSPARK_DRIVER_PYTHON"] = "/usr/local/bin/python"

    command = [
        "spark-submit",
        "--master", "local[2]",
        "--driver-memory", "2g",
        "--conf", "spark.jars.ivy=/tmp/spark-ivy",
        "--conf", "spark.serializer=org.apache.spark.serializer.KryoSerializer",
        "--conf", "spark.sql.catalog.spark_catalog=org.apache.spark.sql.hudi.catalog.HoodieCatalog",
        "--conf", "spark.sql.extensions=org.apache.spark.sql.hudi.HoodieSparkSessionExtension",
        "--conf", "spark.kryo.registrator=org.apache.spark.HoodieSparkKryoRegistrar",
        "--packages", "org.apache.hadoop:hadoop-aws:3.3.4,org.apache.hudi:hudi-spark3.5-bundle_2.12:1.2.0",
        str(REPO / script),
        "--date", processing_day(),
        *args
    ]

    subprocess.run(command, cwd=REPO, env=env, check=True)


@dag(
    schedule="@daily",
    start_date=datetime(2026, 12, 9, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={"execution_timeout": timedelta(minutes=20)},
    tags=["ISSE-05", "telemflux", "lakehouse"]
)
def lakehouse_refresh():

    @task
    def kafka_to_bronze():
        subprocess.run([
            sys.executable,
            str(REPO / "lakehouse/kafka_to_bronze.py"),
            "--bootstrap-servers", "kafka:29092",
            "--topic", os.getenv("KAFKA_TOPIC", "positions"),
            "--s3-endpoint", "http://telemflux-minio:9000"
        ], cwd=REPO, check=True)

    @task
    def bronze_to_silver():
        run_spark("lakehouse/bronze_to_silver.py")

    @task
    def gold_statistics():
        run_spark("lakehouse/persist_gold.py", "--speed-threshold", "80")

    @task
    def gold_distance():
        run_spark("lakehouse/persist_distance.py")

    @task
    def dashboard_exports():
        run_spark("processing/run_lakehouse.py")

    kafka_to_bronze() >> bronze_to_silver() >> gold_statistics() >> gold_distance() >> dashboard_exports()


lakehouse_refresh()

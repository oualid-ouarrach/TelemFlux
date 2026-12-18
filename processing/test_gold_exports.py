import json
import tempfile
from pathlib import Path
from datetime import datetime

from pyspark.sql import SparkSession

from telemetry_validation import validate_telemetry
from incident_detection import detect_incidents
from gold_exports import build_gold_exports, write_gold_exports


spark = (
    SparkSession.builder
    .master("local[2]")
    .appName("GoldExportsTest")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:
    data = [
        ("V001", "2026-12-14T10:00:00Z", 30.400, -9.600, 0.0),
        ("V001", "2026-12-14T10:01:00Z", 30.401, -9.601, 0.5),
        ("V001", "2026-12-14T10:02:00Z", 30.600, -9.600, 95.0),
        ("V001", "2026-12-14T10:03:00Z", 30.610, -9.600, 45.0),
        ("V002", "2026-12-14T10:00:00Z", 30.460, -9.500, 0.0),
        ("V002", "2026-12-14T10:01:00Z", 30.461, -9.501, 0.0),
        ("V003", "2026-12-14T10:00:00Z", 30.400, -9.600, -5.0)
    ]

    df = spark.createDataFrame(
        data,
        ["vehicle_id", "timestamp", "latitude", "longitude", "speed"]
    )

    events = detect_incidents(validate_telemetry(df))
    exports = build_gold_exports(events)

    with tempfile.TemporaryDirectory() as directory:
        write_gold_exports(exports, directory)

        files = {
            p.stem: json.loads(p.read_text(encoding="utf-8"))
            for p in Path(directory).glob("*.json")
        }

        assert set(files) == {
            "status", "daily", "latest", "incidents", "zones"
        }
        print("PASS: five JSON exports generated")

        daily = {
            row["vehicle_id"]: row
            for row in files["daily"]
        }

        assert len(daily) == 2
        assert daily["V001"]["samples"] == 4
        assert daily["V002"]["samples"] == 2
        print("PASS: daily statistics exported")

        assert daily["V001"]["speeding_samples"] == 1
        assert daily["V001"]["zone_exits"] == 1
        print("PASS: incident statistics exported")

        latest = {
            row["vehicle_id"]: row
            for row in files["latest"]
        }

        assert len(latest) == 2
        assert latest["V001"]["speed"] == 45.0
        assert latest["V002"]["speed"] == 0.0
        print("PASS: latest vehicle positions exported")

        assert len(files["incidents"]) == 1
        assert files["incidents"][0]["speeding"]
        assert files["incidents"][0]["zone_exit"]
        print("PASS: incident alerts without repeated exit")

        assert len(files["zones"]) == 2
        assert sum(z["stop_count"] for z in files["zones"]) == 4
        print("PASS: KMeans zones exported")

        updated = datetime.fromisoformat(
            files["status"]["updated_at"]
        )
        assert updated.utcoffset().total_seconds() == 0
        print("PASS: UTC processing timestamp")

        assert "V003" not in latest
        assert "V003" not in daily
        print("PASS: invalid telemetry excluded")

        print("All 8 Gold export checks passed.")

finally:
    spark.stop()

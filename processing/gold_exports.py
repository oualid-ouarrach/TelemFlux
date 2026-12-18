import json
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.window import Window

from daily_analytics import compute_daily_stats
from geofence_transitions import detect_zone_exits
from stop_clustering import cluster_stop_zones


def to_records(df):
    return [json.loads(row) for row in df.toJSON().collect()]


def build_gold_exports(events, k=2, stop_speed=1.0):
    if events.isStreaming:
        raise ValueError("Gold exports require historical telemetry")

    events = detect_zone_exits(events)

    daily = compute_daily_stats(events)

    latest_window = Window.partitionBy("vehicle_id").orderBy(
        F.try_to_timestamp(F.col("timestamp")).desc()
    )

    latest = (
        events
        .withColumn("_rank", F.row_number().over(latest_window))
        .filter(F.col("_rank") == 1)
        .select(
            "vehicle_id", "timestamp", "latitude",
            "longitude", "speed", "outside_zone", "speeding"
        )
        .orderBy("vehicle_id")
    )

    incidents = (
        events
        .filter(F.col("speeding") | F.col("zone_exit"))
        .select(
            "vehicle_id", "timestamp", "latitude",
            "longitude", "speed", "speeding",
            "outside_zone", "zone_exit"
        )
        .orderBy(F.try_to_timestamp(F.col("timestamp")).desc())
        .limit(200)
    )

    stops = events.filter(F.col("speed").between(0, stop_speed))
    distinct_stops = stops.select(
        "latitude", "longitude"
    ).distinct().count()

    zones = []

    if distinct_stops >= k:
        zones = to_records(
            cluster_stop_zones(events, k=k, stop_speed=stop_speed)
        )

    return {
        "daily": to_records(daily),
        "latest": to_records(latest),
        "incidents": to_records(incidents),
        "zones": zones,
        "status": {
            "updated_at": datetime.now(timezone.utc).isoformat()
        }
    }


def write_gold_exports(exports, output_dir):
    output = Path(output_dir)
    output.mkdir(parents=True, exist_ok=True)

    for name, records in exports.items():
        target = output / f"{name}.json"
        temporary = output / f"{name}.json.tmp"

        temporary.write_text(
            json.dumps(records, indent=2, allow_nan=False),
            encoding="utf-8"
        )

        temporary.replace(target)

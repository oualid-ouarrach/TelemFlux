"""TelemFlux Step 7.1: publish a small daily dashboard snapshot from Gold Hudi tables."""
import argparse
import json
import math
import os
import tempfile
from datetime import date, datetime, timezone
from pathlib import Path

FLEET_PATH = "s3a://fleet/gold/fleet_daily"
VEHICLE_PATH = "s3a://fleet/gold/vehicle_daily"


def validate_snapshot(fleet, vehicles, day):
    """Reject incomplete or visibly inconsistent daily aggregates."""
    def require(condition, message):
        if not condition:
            raise RuntimeError(message)

    require(bool(vehicles), "No vehicle KPIs for selected date")
    require(fleet["date"] == day and all(v["date"] == day for v in vehicles),
            "Date mismatch")
    require(len({v["vehicle_id"] for v in vehicles}) == len(vehicles),
            "Duplicate vehicle IDs")
    require(fleet["observed_vehicles"] == len(vehicles), "Vehicle count mismatch")
    require(all(v["gps_records"] > 0 for v in vehicles), "Empty vehicle aggregate")
    require(fleet["gps_records"] == sum(v["gps_records"] for v in vehicles),
            "Observation count mismatch")
    require(all(v["speed_threshold_kmh"] == fleet["speed_threshold_kmh"] for v in vehicles),
            "Speed threshold mismatch")
    require(all(v["last_observed_status"] == ("MOVING" if v["last_speed_kmh"] > 0 else "STATIONARY")
                for v in vehicles), "Vehicle status mismatch")
    moving = sum(v["last_observed_status"] == "MOVING" for v in vehicles)
    require(fleet["moving_at_last_observation"] == moving and
            fleet["stationary_at_last_observation"] == len(vehicles) - moving,
            "Fleet activity mismatch")
    require(abs(fleet["moving_pct"] - moving * 100 / len(vehicles)) <= 0.005001,
            "Moving percentage mismatch")
    require(fleet["above_threshold_records"] == sum(v["above_threshold_records"] for v in vehicles),
            "Threshold event count mismatch")
    require(fleet["vehicles_above_threshold"] == sum(v["above_threshold_records"] > 0 for v in vehicles),
            "Threshold vehicle count mismatch")
    require(fleet["min_speed_kmh"] == min(v["min_speed_kmh"] for v in vehicles) and
            fleet["max_speed_kmh"] == max(v["max_speed_kmh"] for v in vehicles),
            "Speed extrema mismatch")
    weighted = math.fsum(v["avg_speed_kmh"] * v["gps_records"] / fleet["gps_records"] for v in vehicles)
    # Both the fleet and individual vehicle averages were rounded to 2 decimals.
    require(abs(fleet["avg_speed_kmh"] - weighted) <= 0.010001, "Average speed mismatch")


def publish_snapshot(payload, path):
    """Replace the old snapshot only after the new JSON is fully written."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent,
                                         prefix=".gold-", suffix=".tmp", delete=False) as handle:
            tmp = Path(handle.name)
            json.dump(payload, handle, indent=2, ensure_ascii=False, allow_nan=False)
            handle.write("\n")
        if json.loads(tmp.read_text(encoding="utf-8")) != payload:
            raise RuntimeError("JSON read-back mismatch")
        os.replace(tmp, path)
    finally:
        if tmp is not None and tmp.exists():
            tmp.unlink()


def main():
    from pyspark.sql import SparkSession, functions as F

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", default="2026-12-09")
    parser.add_argument("--output", default="/dashboard-data/gold_snapshot.json")
    parser.add_argument("--max-vehicles", type=int, default=10000)
    args = parser.parse_args()
    day = date.fromisoformat(args.date).isoformat()
    if args.max_vehicles < 1:
        parser.error("--max-vehicles must be positive")

    spark = (SparkSession.builder.appName("TelemFlux-Export-Gold")
             .config("spark.hadoop.fs.s3a.endpoint", "http://telemflux-minio:9000")
             .config("spark.hadoop.fs.s3a.path.style.access", "true")
             .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
             .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                     "com.amazonaws.auth.EnvironmentVariableCredentialsProvider")
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    try:
        spark.sparkContext.setLogLevel("WARN")
        fleet_df = (spark.read.format("hudi").load(FLEET_PATH)
                    .filter(F.col("date") == day))
        vehicle_df = (spark.read.format("hudi").load(VEHICLE_PATH)
                      .filter(F.col("date") == day))
        fleet_rows = fleet_df.select(*[c for c in fleet_df.columns if not c.startswith("_hoodie_")]).take(2)
        if len(fleet_rows) != 1:
            raise RuntimeError(f"Expected exactly one fleet KPI row for {day}, found {len(fleet_rows)} (max 2)")
        fleet = fleet_rows[0].asDict()
        if fleet["observed_vehicles"] > args.max_vehicles:
            raise RuntimeError("Daily snapshot exceeds configured vehicle limit")
        vehicle_df = vehicle_df.select(*[c for c in vehicle_df.columns if not c.startswith("_hoodie_")])
        # Format the Spark timestamp in UTC explicitly before collecting to Python.
        vehicle_df = vehicle_df.withColumn("last_timestamp_utc", F.date_format(
            "last_timestamp_utc", "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'"))
        rows = vehicle_df.orderBy("vehicle_id").take(args.max_vehicles + 1)
        if len(rows) > args.max_vehicles:
            raise RuntimeError("Daily snapshot exceeds configured vehicle limit")
        vehicles = [row.asDict() for row in rows]
        validate_snapshot(fleet, vehicles, day)
        payload = {"schema_version": 1, "date": day,
                   "exported_at_utc": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
                   "fleet": fleet, "vehicles": vehicles}
        publish_snapshot(payload, args.output)
        print("\n--- Dashboard snapshot ---")
        print("Date (UTC):", day)
        print("Fleet KPI rows: 1")
        print("Vehicle KPI rows:", len(vehicles))
        print("Average fleet speed:", fleet["avg_speed_kmh"], "km/h")
        print("Consistency checks: PASSED")
        print("JSON read-back: PASSED")
        print("Snapshot exported:", args.output)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

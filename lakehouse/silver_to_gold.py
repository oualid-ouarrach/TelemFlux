"""TelemFlux Step 6.1: compute Gold candidates from the main Silver snapshot."""
import argparse
import math
from datetime import date

from pyspark.sql import SparkSession, Window, functions as F


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", default="2026-12-09")
    parser.add_argument("--speed-threshold", type=float, default=80.0)
    args = parser.parse_args()
    day = date.fromisoformat(args.date).isoformat()
    threshold = args.speed_threshold
    if not math.isfinite(threshold) or threshold < 0:
        parser.error("--speed-threshold must be finite and nonnegative")

    spark = (
        SparkSession.builder.appName("TelemFlux-Silver-To-Gold")
        .config("spark.hadoop.fs.s3a.endpoint", "http://telemflux-minio:9000")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "com.amazonaws.auth.EnvironmentVariableCredentialsProvider")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    try:
        spark.sparkContext.setLogLevel("WARN")
        # Read the current Hudi snapshot, never raw Parquet or the test table.
        events = (spark.read.format("hudi")
                  .load("s3a://fleet/silver/positions")
                  .filter(F.col("date") == day)
                  .select("date", "vehicle_id", "timestamp", "speed")
                  .cache())
        event_count = events.count()
        if event_count == 0:
            raise RuntimeError(f"No Silver GPS records for {day}; no KPIs produced.")
        if events.groupBy("vehicle_id", "timestamp").count().filter("count > 1").take(1):
            raise RuntimeError("Duplicate event keys in Silver; refusing to aggregate.")

        above_threshold = F.when(F.col("speed") > threshold, 1).otherwise(0)
        per_vehicle = events.groupBy("date", "vehicle_id").agg(
            F.count("*").alias("gps_records"),
            F.round(F.avg("speed"), 2).alias("avg_speed_kmh"),
            F.min("speed").alias("min_speed_kmh"),
            F.max("speed").alias("max_speed_kmh"),
            F.sum(above_threshold).alias("above_threshold_records"),
        )
        latest_window = Window.partitionBy("date", "vehicle_id").orderBy(F.col("timestamp").desc())
        latest = (events.withColumn("rn", F.row_number().over(latest_window))
                  .filter(F.col("rn") == 1)
                  .select("date", "vehicle_id", F.col("timestamp").alias("last_timestamp_utc"),
                          F.col("speed").alias("last_speed_kmh")))
        vehicle_daily = (per_vehicle.join(latest, ["date", "vehicle_id"])
                         .withColumn("last_observed_status", F.when(F.col("last_speed_kmh") > 0,
                                                                    "MOVING").otherwise("STATIONARY"))
                         .orderBy("vehicle_id"))

        # Average over GPS observations, not over vehicle averages.
        fleet_speed = events.groupBy("date").agg(
            F.count("*").alias("gps_records"),
            F.round(F.avg("speed"), 2).alias("avg_speed_kmh"),
            F.min("speed").alias("min_speed_kmh"),
            F.max("speed").alias("max_speed_kmh"),
            F.sum(above_threshold).alias("above_threshold_records"),
            F.countDistinct(F.when(F.col("speed") > threshold, F.col("vehicle_id")))
             .alias("vehicles_above_threshold"),
        )
        fleet_activity = latest.groupBy("date").agg(
            F.count("*").alias("observed_vehicles"),
            F.sum(F.when(F.col("last_speed_kmh") > 0, 1).otherwise(0)).alias("moving_at_last_observation"),
            F.sum(F.when(F.col("last_speed_kmh") == 0, 1).otherwise(0)).alias("stationary_at_last_observation"),
        )
        fleet_daily = (fleet_activity.join(fleet_speed, "date")
                       .withColumn("moving_pct", F.round(F.col("moving_at_last_observation") * 100.0 /
                                                         F.col("observed_vehicles"), 2))
                       .withColumn("speed_threshold_kmh", F.lit(threshold)))
        print(f"\n--- Daily vehicle KPIs (UTC date: {day}) ---")
        vehicle_daily.show(truncate=False)
        print("\n--- Daily fleet KPIs ---")
        fleet_daily.show(truncate=False, vertical=True)
        print("Gold aggregation completed successfully!")
        print("No data written to Gold in this calculation-only step.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

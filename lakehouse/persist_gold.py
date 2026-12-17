"""TelemFlux Step 6.2: persist daily Gold KPIs and verify Hudi snapshots."""
import argparse
import math
from datetime import date

from pyspark.sql import SparkSession, Window, functions as F


GOLD_FLEET = "s3a://fleet/gold/fleet_daily"
GOLD_VEHICLE = "s3a://fleet/gold/vehicle_daily"


def persist_and_verify(spark, frame, path, table, key, day):
    """Replace just the selected date partition with freshly computed KPIs."""
    frame = frame.cache()
    expected = frame.count()
    if expected == 0:
        raise RuntimeError(f"Refusing to write empty KPI partition: {table}")
    if frame.filter(F.col("date").isNull() | (F.col("date") != day)).take(1):
        raise RuntimeError(f"Unexpected date in {table}")
    if frame.groupBy(key).count().filter("count > 1").take(1):
        raise RuntimeError(f"Duplicate candidate key in {table}")
    options = {
        "hoodie.table.name": table,
        "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
        "hoodie.datasource.write.operation": "insert_overwrite",
        "hoodie.datasource.write.recordkey.field": key,
        "hoodie.datasource.write.partitionpath.field": "date",
        "hoodie.datasource.write.keygenerator.class": "org.apache.hudi.keygen.SimpleKeyGenerator",
        "hoodie.datasource.write.hive_style_partitioning": "true",
        "hoodie.write.record.merge.mode": "COMMIT_TIME_ORDERING",
        "hoodie.insert.shuffle.parallelism": "2",
        "hoodie.upsert.shuffle.parallelism": "2",
    }
    frame.write.format("hudi").options(**options).mode("append").save(path)
    snapshot = (spark.read.format("hudi").load(path)
                .filter(F.col("date") == day).select(*frame.columns).cache())
    try:
        actual = snapshot.count()
        missing = frame.exceptAll(snapshot).count()
        unexpected = snapshot.exceptAll(frame).count()
        duplicates = snapshot.groupBy(key).count().filter("count > 1").count()
        print(f"\n--- {table} read-back verification ---")
        print("Storage path:", path)
        print("Expected rows:", expected)
        print("Stored rows:", actual)
        print("Missing or changed rows:", missing)
        print("Unexpected rows:", unexpected)
        print("Duplicate keys:", duplicates)
        if actual != expected or missing or unexpected or duplicates:
            raise RuntimeError(f"Gold verification failed: {table}")
        print(f"{table}: verification PASSED")
    finally:
        snapshot.unpersist()
        frame.unpersist()


def aggregate_and_persist(spark, day, threshold, silver_path, vehicle_path, fleet_path):
    # Read the selected Hudi snapshot, never raw Parquet.
    events = (spark.read.format("hudi")
              .load(silver_path)
              .filter(F.col("date") == day)
              .select("date", "vehicle_id", "timestamp", "speed")
              .cache())
    try:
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
        # Keep the threshold with both tables so the analytics are interpretable.
        vehicle_daily = vehicle_daily.withColumn("speed_threshold_kmh", F.lit(threshold))
        # Two independent Hudi commits: rerun the same date if either fails.
        persist_and_verify(spark, vehicle_daily, vehicle_path,
                           "vehicle_daily", "vehicle_id", day)
        persist_and_verify(spark, fleet_daily, fleet_path,
                           "fleet_daily", "date", day)
        print("\nGold persistence and read-back completed successfully!")
    finally:
        events.unpersist()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", default="2026-12-09")
    parser.add_argument("--speed-threshold", type=float, default=90.0)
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
        aggregate_and_persist(spark, day, threshold, "s3a://fleet/silver/positions", GOLD_VEHICLE, GOLD_FLEET)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

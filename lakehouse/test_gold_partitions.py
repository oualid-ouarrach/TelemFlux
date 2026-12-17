"""TelemFlux Step 6.4: isolated Gold recalculation and partition test."""
from uuid import uuid4

from pyspark.sql import SparkSession, functions as F
from persist_gold import aggregate_and_persist

DAY1, DAY2 = "2026-12-09", "2026-12-10"
THRESHOLD = 90.0
ROOT = f"s3a://fleet/tests/gold_partition/run_{uuid4().hex}"
SILVER = ROOT + "/silver"
VEHICLE = ROOT + "/gold/vehicle_daily"
FLEET = ROOT + "/gold/fleet_daily"


def write_silver(spark, records):
    # Seed only the isolated Silver table with already valid GPS events.
    frame = spark.createDataFrame(records, "vehicle_id string, ts string, speed double")
    frame = (frame.withColumn("timestamp", F.to_timestamp("ts"))
             .withColumn("date", F.date_format("timestamp", "yyyy-MM-dd"))
             .withColumn("latitude", F.lit(30.4278))
             .withColumn("longitude", F.lit(-9.5981))
             .withColumn("event_id", F.sha2(F.to_json(F.struct(
                 F.col("vehicle_id"), F.unix_micros("timestamp").alias("timestamp_us")
             )), 256)).drop("ts"))
    options = {
        "hoodie.table.name": "gps_positions",
        "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
        "hoodie.datasource.write.operation": "upsert",
        "hoodie.datasource.write.recordkey.field": "event_id",
        "hoodie.datasource.write.partitionpath.field": "date",
        "hoodie.datasource.write.keygenerator.class": "org.apache.hudi.keygen.SimpleKeyGenerator",
        "hoodie.datasource.write.hive_style_partitioning": "true",
        "hoodie.write.record.merge.mode": "COMMIT_TIME_ORDERING",
        "hoodie.insert.shuffle.parallelism": "2",
        "hoodie.upsert.shuffle.parallelism": "2",
    }
    frame.write.format("hudi").options(**options).mode("append").save(SILVER)


def snapshot(spark, path, keys):
    frame = spark.read.format("hudi").load(path)
    cols = [c for c in frame.columns if not c.startswith("_hoodie_")]
    frame = frame.select(*cols)
    if "last_timestamp_utc" in cols:
        frame = frame.withColumn("last_timestamp_utc", F.date_format(
            "last_timestamp_utc", "yyyy-MM-dd HH:mm:ss"))
    return [r.asDict() for r in frame.orderBy(*keys).collect()]


def fleet(day, count, moving, avg, low, high, above):
    return dict(date=day, observed_vehicles=2, moving_at_last_observation=moving,
                stationary_at_last_observation=2-moving, gps_records=count,
                avg_speed_kmh=avg, min_speed_kmh=low, max_speed_kmh=high,
                above_threshold_records=above, vehicles_above_threshold=above,
                moving_pct=50.0*moving, speed_threshold_kmh=THRESHOLD)


def vehicle(day, vid, count, avg, low, high, above, last, time="01:30:00"):
    return dict(date=day, vehicle_id=vid, gps_records=count, avg_speed_kmh=avg,
                min_speed_kmh=low, max_speed_kmh=high, above_threshold_records=above,
                last_timestamp_utc=f"{day} {time}", last_speed_kmh=last,
                last_observed_status="MOVING" if last > 0 else "STATIONARY",
                speed_threshold_kmh=THRESHOLD)


def check(actual, expected, label):
    if actual != expected:
        raise RuntimeError(f"{label} FAILED\nExpected: {expected}\nActual: {actual}")
    print(label + ": PASSED")


def main():
    spark = (SparkSession.builder.appName("TelemFlux-Gold-Partition-Test")
             .config("spark.hadoop.fs.s3a.endpoint", "http://telemflux-minio:9000")
             .config("spark.hadoop.fs.s3a.path.style.access", "true")
             .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
             .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                     "com.amazonaws.auth.EnvironmentVariableCredentialsProvider")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "4").getOrCreate())
    try:
        spark.sparkContext.setLogLevel("WARN")
        print("Isolated test root:", ROOT)
        write_silver(spark, [
            ("V001", DAY1+"T01:30:00Z", 65.0),
            ("V002", DAY1+"T01:30:00Z", 95.0),
            ("V001", DAY2+"T01:30:00Z", 30.0),
            ("V002", DAY2+"T01:30:00Z", 0.0),
        ])
        for day in (DAY1, DAY2):
            aggregate_and_persist(spark, day, THRESHOLD, SILVER, VEHICLE, FLEET)
        f2 = fleet(DAY2, 2, 1, 15.0, 0.0, 30.0, 0)
        v2 = [vehicle(DAY2, "V001", 1, 30.0, 30.0, 30.0, 0, 30.0),
              vehicle(DAY2, "V002", 1, 0.0, 0.0, 0.0, 0, 0.0)]
        before_f = snapshot(spark, FLEET, ["date"])
        before_v = snapshot(spark, VEHICLE, ["date", "vehicle_id"])
        check(before_f, [fleet(DAY1, 2, 2, 80.0, 65.0, 95.0, 1), f2], "Baseline fleet KPIs")
        check(before_v, [vehicle(DAY1, "V001", 1, 65.0, 65.0, 65.0, 0, 65.0),
                         vehicle(DAY1, "V002", 1, 95.0, 95.0, 95.0, 1, 95.0)] + v2,
              "Baseline vehicle KPIs")

        # Correct V001 and add a later observation for V002, only on DAY1.
        write_silver(spark, [("V001", DAY1+"T01:30:00Z", 0.0),
                             ("V002", DAY1+"T01:35:00Z", 40.0)])
        aggregate_and_persist(spark, DAY1, THRESHOLD, SILVER, VEHICLE, FLEET)
        after_f = snapshot(spark, FLEET, ["date"])
        after_v = snapshot(spark, VEHICLE, ["date", "vehicle_id"])
        check(after_f, [fleet(DAY1, 3, 1, 45.0, 0.0, 95.0, 1), f2], "Recalculated fleet KPIs")
        check(after_v, [vehicle(DAY1, "V001", 1, 0.0, 0.0, 0.0, 0, 0.0),
                        vehicle(DAY1, "V002", 2, 67.5, 40.0, 95.0, 1, 40.0, "01:35:00")] + v2,
              "Recalculated vehicle KPIs")
        check([r for r in after_f if r["date"] == DAY2],
              [r for r in before_f if r["date"] == DAY2], "December 10 fleet partition unchanged")
        check([r for r in after_v if r["date"] == DAY2],
              [r for r in before_v if r["date"] == DAY2], "December 10 vehicle partition unchanged")
        print("Total Gold fleet rows:", len(after_f))
        print("Total Gold vehicle rows:", len(after_v))
        print("Gold recalculation and partition isolation: PASSED")
        print("Main lakehouse tables were not written. Test data retained at:", ROOT)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

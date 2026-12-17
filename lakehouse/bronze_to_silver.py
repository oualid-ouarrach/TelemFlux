import argparse
from datetime import date

from pyspark.sql import SparkSession, functions as F, types as T

parser = argparse.ArgumentParser(description="Validate Bronze GPS records and upsert into Silver Hudi.")
parser.add_argument("--date", default="2026-12-09")
parser.add_argument("--bronze-path", help="Optional isolated Bronze input path")
parser.add_argument("--silver-path", help="Optional isolated Silver table path")
args = parser.parse_args()
PARTITION_DATE = date.fromisoformat(args.date).isoformat()
BRONZE_PATH = args.bronze_path or f"s3a://fleet/bronze/positions/date={PARTITION_DATE}/*.jsonl"
SILVER_PATH = args.silver_path or "s3a://fleet/silver/positions"
# Prevent accidental use of only one isolated path with a production default.
if bool(args.bronze_path) != bool(args.silver_path):
    parser.error("Provide both --bronze-path and --silver-path, or neither.")

spark = (
    SparkSession.builder
    .appName("TelemFlux-Bronze-To-Silver")
    .config("spark.hadoop.fs.s3a.endpoint", "http://telemflux-minio:9000")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.aws.credentials.provider",
            "com.amazonaws.auth.EnvironmentVariableCredentialsProvider")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

schema = T.StructType([
    T.StructField("vehicle_id", T.StringType()),
    T.StructField("timestamp", T.StringType()),
    T.StructField("latitude", T.DoubleType()),
    T.StructField("longitude", T.DoubleType()),
    T.StructField("speed", T.DoubleType()),
    T.StructField("_corrupt_record", T.StringType()),
])

try:
    spark.sparkContext.setLogLevel("WARN")
    raw = spark.read.schema(schema).json(BRONZE_PATH).cache()
    total = raw.count()

    # Normalize IDs, parse ISO timestamps and derive the UTC event date.
    parsed = (raw.withColumn("vehicle_id", F.trim("vehicle_id"))
              .withColumn("event_time", F.try_to_timestamp("timestamp"))
              .withColumn("date", F.date_format("event_time", "yyyy-MM-dd")))

    # Reject malformed records, missing IDs, invalid coordinates and speed.
    valid_rule = (
        F.col("_corrupt_record").isNull()
        & (F.length("vehicle_id") > 0)
        & F.col("event_time").isNotNull()
        & (F.col("date") == PARTITION_DATE)
        & F.col("latitude").between(-90.0, 90.0)
        & F.col("longitude").between(-180.0, 180.0)
        & (F.col("speed") >= 0.0)
        & (F.col("speed") < float("inf"))
    )
    valid_rule = F.coalesce(valid_rule, F.lit(False))
    rejected = parsed.filter(~valid_rule)
    valid = parsed.filter(valid_rule).select(
        "vehicle_id", F.col("event_time").alias("timestamp"),
        "latitude", "longitude", "speed", "date"
    )
    rejected_count = rejected.count()
    valid_count = valid.count()

    # Remove exact duplicates; never silently pick a conflicting position.
    clean = valid.dropDuplicates().cache()
    clean_count = clean.count()
    conflicts = (clean.groupBy("vehicle_id", "timestamp").count()
                 .filter(F.col("count") > 1))
    conflict_count = conflicts.count()

    print("\n--- Data quality report ---")
    print("Raw GPS records:", total)
    print("Invalid GPS records:", rejected_count)
    print("Exact duplicates removed:", valid_count - clean_count)
    print("Conflicting event keys:", conflict_count)
    print("Candidate Silver records:", clean_count)
    if rejected_count:
        print("\nRejected records (sample):")
        rejected.show(20, truncate=False)
    if conflict_count:
        conflicts.show(20, truncate=False)
        raise RuntimeError("Conflicting events detected; resolve before Silver write.")
    if clean_count == 0:
        raise RuntimeError("No valid GPS records available.")

    clean.orderBy("vehicle_id", "timestamp").show(truncate=False)
    clean.printSchema()
    print("Bronze validation completed successfully!")

    # Stable identity: one GPS event per vehicle and UTC timestamp.
    # Hash a structured representation to avoid ambiguous concatenation.
    events = clean.withColumn(
        "event_id", F.sha2(F.to_json(F.struct(
            F.col("vehicle_id"),
            F.unix_micros("timestamp").alias("timestamp_us")
        )), 256)
    ).cache()

    # Copy-on-write keeps the Silver snapshot directly queryable as Parquet.
    # Use upsert and append save mode; do not overwrite the entire table.
    hudi_options = {
        "hoodie.table.name": "gps_positions",
        "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
        "hoodie.datasource.write.operation": "upsert",
        "hoodie.datasource.write.recordkey.field": "event_id",
        "hoodie.datasource.write.partitionpath.field": "date",
        "hoodie.datasource.write.keygenerator.class": "org.apache.hudi.keygen.SimpleKeyGenerator",
        "hoodie.datasource.write.hive_style_partitioning": "true",
        "hoodie.write.record.merge.mode": "COMMIT_TIME_ORDERING",
        "hoodie.upsert.shuffle.parallelism": "2",
        "hoodie.insert.shuffle.parallelism": "2",
    }

    events.write.format("hudi").options(**hudi_options).mode("append").save(SILVER_PATH)
    print("\nSilver Hudi write completed:", SILVER_PATH)

    # Read the committed Hudi snapshot, not the individual Parquet files.
    snapshot = spark.read.format("hudi").load(SILVER_PATH)
    partition = snapshot.filter(F.col("date") == PARTITION_DATE).cache()
    columns = events.columns
    missing_or_changed = events.select(*columns).exceptAll(partition.select(*columns)).count()
    duplicate_keys = (partition.groupBy("event_id").count()
                      .filter(F.col("count") > 1).count())
    partition_count = partition.count()
    print("\n--- Silver read-back verification ---")
    print("Candidate events:", clean_count)
    print("Silver records for date:", partition_count)
    print("Missing or mismatched candidate events:", missing_or_changed)
    print("Duplicate Silver event keys:", duplicate_keys)
    if missing_or_changed or duplicate_keys:
        raise RuntimeError("Silver read-back verification failed.")
    partition.select("vehicle_id", "timestamp", "latitude", "longitude", "speed", "date").orderBy(
        "vehicle_id", "timestamp").show(truncate=False)
    print("Silver Hudi read-back successful!")
finally:
    spark.stop()

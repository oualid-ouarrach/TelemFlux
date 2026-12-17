from pyspark.sql import SparkSession, functions as F, types as T

PARTITION_DATE = "2026-12-09"
BRONZE_PATH = f"s3a://fleet/bronze/positions/date={PARTITION_DATE}/*.jsonl"

spark = (
    SparkSession.builder
    .appName("TelemFlux-Bronze-Validation")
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
    print("No data written to Silver in this validation step.")
finally:
    spark.stop()

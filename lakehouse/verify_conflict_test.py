from pyspark.sql import SparkSession, functions as F

# This test reads only the isolated quality-test Hudi table.
spark = (
    SparkSession.builder
    .appName("TelemFlux-Verify-Conflict-Test")
    .config("spark.hadoop.fs.s3a.endpoint", "http://telemflux-minio:9000")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.aws.credentials.provider",
            "com.amazonaws.auth.EnvironmentVariableCredentialsProvider")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

try:
    spark.sparkContext.setLogLevel("WARN")
    snapshot = spark.read.format("hudi").load("s3a://fleet/tests/quality/silver")
    data = snapshot.select(
        "vehicle_id", F.date_format("timestamp", "yyyy-MM-dd HH:mm:ss.SSSSSS").alias("timestamp_utc"),
        "latitude", "longitude", "speed", "date"
    ).orderBy("vehicle_id", "timestamp_utc")
    # Exact expected snapshot from the completed upsert test.
    expected = [
        ("TEST001", "2026-12-09 01:30:00.000000", 30.4278, -9.5981, 75.0, "2026-12-09"),
        ("TEST001", "2026-12-09 01:35:00.000000", 30.43, -9.595, 80.0, "2026-12-09"),
        ("TEST002", "2026-12-09 01:30:00.000000", 30.4278, -9.5981, 0.0, "2026-12-09"),
    ]
    actual = [tuple(row) for row in data.collect()]
    data.show(truncate=False)
    print("Silver records:", len(actual))
    if actual != expected:
        raise RuntimeError("Conflict test FAILED: Silver snapshot differs from expected.")
    print("Conflict test PASSED: Silver snapshot unchanged.")
finally:
    spark.stop()

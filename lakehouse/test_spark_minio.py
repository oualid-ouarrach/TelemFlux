from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("TelemFlux-Spark-MinIO-Test")
    .config("spark.hadoop.fs.s3a.endpoint", "http://telemflux-minio:9000")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.aws.credentials.provider", "com.amazonaws.auth.EnvironmentVariableCredentialsProvider")
    .getOrCreate()
)

try:
    spark.sparkContext.setLogLevel("WARN")
    path = "s3a://fleet/bronze/positions/date=2026-12-09/*.jsonl"
    gps = spark.read.json(path)
    gps.select("vehicle_id", "timestamp", "latitude", "longitude", "speed").orderBy("vehicle_id").show(truncate=False)
    gps.printSchema()
    print("Total GPS records:", gps.count())
    print("Spark-to-MinIO read successful!")
finally:
    spark.stop()

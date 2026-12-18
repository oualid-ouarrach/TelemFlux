from pyspark.sql import SparkSession
from telemetry_schema import gps_schema
from telemetry_validation import validate_telemetry
from incident_detection import detect_incidents
from fleet_analytics import compute_fleet_stats

spark = SparkSession.builder \
    .master("local[2]") \
    .appName("TelemFluxAnalytics") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

ts = "2026-12-12T23:00:00Z"

data = [
    ("V001", ts, 30.42, -9.59, 50.0),
    ("V001", ts, 30.42, -9.59, 70.0),
    ("V001", ts, 30.42, -9.59, 90.0),
    ("V002", ts, 30.42, -9.59, 60.0),
    ("V002", ts, 30.60, -9.59, 85.0),
    ("V002", ts, 30.42, -9.59, 110.0),
    ("V003", ts, 30.42, -9.59, 40.0),
    ("V003", ts, 30.42, -9.59, 50.0),
    ("V003", ts, 30.42, -9.59, -10.0)
]

df = spark.createDataFrame(data, gps_schema)

validated = validate_telemetry(df)
events = detect_incidents(validated)
stats = compute_fleet_stats(events)

stats.show(truncate=False)

expected = [
    ("V001", 3, 70.0, 90.0, 1, 0, 1),
    ("V002", 3, 85.0, 110.0, 2, 1, 2),
    ("V003", 2, 45.0, 50.0, 0, 0, 0)
]

assert [tuple(row) for row in stats.collect()] == expected

print("Fleet analytics test: PASS")

spark.stop()

from pyspark.sql import SparkSession
from incident_detection import detect_incidents

spark = SparkSession.builder \
    .master("local[2]") \
    .appName("TelemFluxIncidents") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

cases = [
    ("normal", 30.42, -9.59, 65.0, True, False, False),
    ("speeding", 30.42, -9.59, 95.0, True, True, False),
    ("outside_zone", 30.60, -9.59, 50.0, True, False, True),
    ("both_incidents", 30.60, -9.59, 100.0, True, True, True),
    ("speed_limit", 30.42, -9.59, 80.0, True, False, False),
    ("above_limit", 30.42, -9.59, 80.1, True, True, False),
    ("zone_boundary", 30.35, -9.70, 60.0, True, False, False),
    ("outside_longitude", 30.42, -9.80, 60.0, True, False, True),
    ("stopped_vehicle", 30.42, -9.59, 0.0, True, False, False),
    ("invalid_message", 150.0, -9.59, 90.0, False, False, False)
]

df = spark.createDataFrame(cases, [
    "test_case", "latitude", "longitude", "speed",
    "is_valid", "expected_speeding", "expected_outside"
])

results = detect_incidents(df)

results.select(
    "test_case", "speeding", "outside_zone", "has_incident"
).show(truncate=False)

rows = results.collect()

assert len(rows) == 9

for row in rows:
    assert row.test_case != "invalid_message"
    assert row.speeding == row.expected_speeding, row.test_case
    assert row.outside_zone == row.expected_outside, row.test_case
    assert row.has_incident == (
        row.expected_speeding or row.expected_outside
    ), row.test_case

print("Incident detection tests: 10/10 PASS")

spark.stop()

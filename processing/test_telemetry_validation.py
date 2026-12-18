import json

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from telemetry_schema import gps_schema
from telemetry_validation import validate_telemetry

spark = SparkSession.builder \
    .master("local[2]") \
    .appName("TelemFluxValidation") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

base = {
    "vehicle_id": "V001",
    "timestamp": "2026-12-10T23:00:00Z",
    "latitude": 30.4278,
    "longitude": -9.5981,
    "speed": 65.0
}

cases = [
    ("valid_message", {}, True),
    ("invalid_latitude", {"latitude": 150.0}, False),
    ("invalid_longitude", {"longitude": 200.0}, False),
    ("negative_speed", {"speed": -20.0}, False),
    ("missing_vehicle", {"vehicle_id": None}, False),
    ("empty_vehicle", {"vehicle_id": ""}, False),
    ("invalid_timestamp", {"timestamp": "invalid"}, False),
    ("missing_speed", {"speed": None}, False),
    ("stopped_vehicle", {"speed": 0.0}, True)
]

rows = [
    (name, json.dumps({**base, **changes}), expected)
    for name, changes, expected in cases
]

raw = spark.createDataFrame(
    rows, ["test_case", "value", "expected"]
)

gps = raw.select(
    "test_case",
    "expected",
    from_json(col("value"), gps_schema).alias("gps")
).select("test_case", "expected", "gps.*")

results = validate_telemetry(gps)

results.select(
    "test_case", "expected", "is_valid"
).show(truncate=False)

for row in results.collect():
    assert row.is_valid == row.expected, row.test_case

print("GPS validation tests: 9/9 PASS")

spark.stop()

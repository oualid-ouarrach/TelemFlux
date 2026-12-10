import json

from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from telemetry_schema import gps_schema

spark = SparkSession.builder \
    .master("local[2]") \
    .appName("TelemFlux") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

message = {
    "vehicle_id": "V001",
    "timestamp": "2026-12-10T23:00:00Z",
    "latitude": 30.4278,
    "longitude": -9.5981,
    "speed": 65.0
}

raw = spark.createDataFrame(
    [(json.dumps(message),)], ["value"]
)

gps = raw.select(
    from_json(col("value"), gps_schema).alias("gps")
).select("gps.*")

gps.show(truncate=False)
gps.printSchema()

assert gps.first().asDict() == message
print("GPS parsing test: PASS")

spark.stop()

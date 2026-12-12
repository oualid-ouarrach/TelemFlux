from pyspark.sql.functions import col, from_json

from telemetry_schema import gps_schema
from telemetry_validation import validate_telemetry
from incident_detection import detect_incidents


def process_stream(raw):
    gps = raw.select(
        from_json(col("value"), gps_schema).alias("gps")
    ).select("gps.*")

    validated = validate_telemetry(gps)

    return detect_incidents(validated)


def read_file_stream(spark, input_path):
    return spark.readStream \
        .format("text") \
        .load(input_path)

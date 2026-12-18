import json
import tempfile
from pathlib import Path

from pyspark.sql import SparkSession
from stream_processing import read_file_stream, process_stream

spark = SparkSession.builder \
    .master("local[2]") \
    .appName("TelemFluxStreaming") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

spark.conf.set("spark.sql.shuffle.partitions", "2")


def write_batch(folder, filename, messages):
    with open(folder / filename, "w") as f:
        for message in messages:
            f.write(json.dumps(message) + "\n")


def gps(vehicle, speed, latitude=30.42, longitude=-9.59):
    return {
        "vehicle_id": vehicle,
        "timestamp": "2026-12-12T23:00:00Z",
        "latitude": latitude,
        "longitude": longitude,
        "speed": speed
    }


with tempfile.TemporaryDirectory() as tmp:
    root = Path(tmp)
    source = root / "input"
    source.mkdir()

    raw = read_file_stream(spark, str(source))
    results = process_stream(raw)

    assert results.isStreaming

    query = results.writeStream \
        .format("memory") \
        .queryName("fleet_events") \
        .outputMode("append") \
        .option("checkpointLocation", str(root / "checkpoint")) \
        .start()

    try:
        write_batch(source, "batch1.json", [
            gps("V001", 65.0),
            gps("V002", 95.0)
        ])

        query.processAllAvailable()

        assert spark.table("fleet_events").count() == 2
        print("Batch 1: PASS")

        write_batch(source, "batch2.json", [
            gps("V003", 50.0, latitude=30.60),
            gps("V004", 100.0, latitude=30.60),
            gps("V005", -10.0)
        ])

        query.processAllAvailable()

        events = spark.table("fleet_events")

        events.select(
            "vehicle_id", "speed", "speeding",
            "outside_zone", "has_incident"
        ).orderBy("vehicle_id").show()

        assert events.count() == 4
        assert events.filter("speeding").count() == 2
        assert events.filter("outside_zone").count() == 2
        assert events.filter("has_incident").count() == 3
        assert events.filter("vehicle_id = 'V005'").count() == 0

        print("Batch 2: PASS")
        print("Structured Streaming test: PASS")

    finally:
        query.stop()

spark.stop()

import os
import tempfile

from pyspark.sql import SparkSession
from kafka_source import read_kafka_stream
from stream_processing import process_stream


spark = (
    SparkSession.builder
    .master("local[2]")
    .appName("KafkaIntegrationTest")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.jars.ivy", "/tmp/spark-ivy")
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1"
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

query = None

try:
    raw = read_kafka_stream(
        spark,
        bootstrap_servers="kafka:29092",
        topic=os.environ["TEST_KAFKA_TOPIC"],
        starting_offsets="earliest"
    )

    events = process_stream(raw)

    with tempfile.TemporaryDirectory() as checkpoint:
        query = (
            events.writeStream
            .format("memory")
            .queryName("kafka_fleet_events")
            .outputMode("append")
            .option("checkpointLocation", checkpoint)
            .start()
        )

        try:
            query.processAllAvailable()

            result = spark.sql("""
                SELECT vehicle_id, speed, speeding,
                       outside_zone, has_incident
                FROM kafka_fleet_events
                ORDER BY vehicle_id
            """)

            result.show(truncate=False)

            rows = {
                r.vehicle_id: r
                for r in result.collect()
            }

            assert len(rows) == 4
            print("PASS: four valid GPS messages")

            assert "V005" not in rows
            print("PASS: invalid message rejected")

            assert not rows["V001"].has_incident
            print("PASS: normal vehicle detected")

            assert rows["V002"].speeding
            print("PASS: speeding detected")

            assert rows["V003"].speed == 0.0
            assert not rows["V003"].has_incident
            print("PASS: stopped vehicle detected")

            assert rows["V004"].outside_zone
            print("PASS: outside zone detected")

            assert sum(
                r.has_incident for r in rows.values()
            ) == 2
            print("PASS: total incident count")

            print("All 7 Kafka integration checks passed.")

        finally:
            query.stop()

finally:
    spark.stop()

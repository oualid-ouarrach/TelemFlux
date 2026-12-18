import argparse
from pathlib import Path

from pyspark.sql import SparkSession

from kafka_source import read_kafka_stream
from stream_processing import process_stream
from gold_exports import build_gold_exports, write_gold_exports


def main():
    parser = argparse.ArgumentParser(
        description="TelemFlux Spark processing pipeline"
    )

    parser.add_argument("--topic", default="positions")
    parser.add_argument(
        "--bootstrap-servers", default="kafka:29092"
    )
    parser.add_argument("--work-dir", default="/work")
    parser.add_argument("--clusters", type=int, default=2)
    parser.add_argument("--stop-speed", type=float, default=1.0)

    args = parser.parse_args()

    if args.clusters < 2 or args.stop_speed < 0:
        parser.error("Invalid clustering parameters")

    work = Path(args.work_dir)
    work.mkdir(parents=True, exist_ok=True)

    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("TelemFlux")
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

    try:
        raw = read_kafka_stream(
            spark,
            bootstrap_servers=args.bootstrap_servers,
            topic=args.topic,
            starting_offsets="earliest"
        )

        events = process_stream(raw)

        query = (
            events.writeStream
            .format("parquet")
            .outputMode("append")
            .option(
                "checkpointLocation",
                str(work / "checkpoint")
            )
            .trigger(availableNow=True)
            .start(str(work / "telemetry"))
        )

        query.awaitTermination()

        history = spark.read.parquet(
            str(work / "telemetry")
        )

        exports = build_gold_exports(
            history,
            k=args.clusters,
            stop_speed=args.stop_speed
        )

        write_gold_exports(exports, work / "exports")

        print("\nTelemFlux processing completed")
        print("Topic:", args.topic)
        print("Valid positions:", history.count())
        print("Vehicles:", len(exports["latest"]))
        print("Daily records:", len(exports["daily"]))
        print("Incident alerts:", len(exports["incidents"]))
        print("Stop zones:", len(exports["zones"]))
        print("Gold exports:", work / "exports")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()

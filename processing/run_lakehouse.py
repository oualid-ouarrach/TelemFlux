import argparse
from datetime import date

from pyspark.sql import SparkSession, functions as F

from telemetry_validation import validate_telemetry
from incident_detection import detect_incidents
from gold_exports import build_gold_exports, write_gold_exports


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True)
    parser.add_argument("--output", default="/dashboard-data")
    args = parser.parse_args()

    day = date.fromisoformat(args.date).isoformat()

    spark = (
        SparkSession.builder
        .appName("TelemFlux-Lakehouse-Processing")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.hadoop.fs.s3a.endpoint", "http://telemflux-minio:9000")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "com.amazonaws.auth.EnvironmentVariableCredentialsProvider"
        )
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:
        silver = (
            spark.read.format("hudi")
            .load("s3a://fleet/silver/positions")
            .filter(F.col("date") == day)
            .select(
                "vehicle_id",
                F.date_format(
                    "timestamp", "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'"
                ).alias("timestamp"),
                "latitude", "longitude", "speed"
            )
        )

        events = detect_incidents(validate_telemetry(silver))
        exports = build_gold_exports(events)

        distances = {
            r.vehicle_id: r
            for r in (
                spark.read.format("hudi")
                .load("s3a://fleet/gold/vehicle_distance_daily")
                .filter(F.col("date") == day)
                .select("vehicle_id", "observed_distance_km", "gps_records")
                .collect()
            )
        }

        for row in exports["daily"]:
            distance = distances.get(row["vehicle_id"])
            if distance is None or distance.gps_records != row["samples"]:
                raise ValueError("Silver and Gold distance data disagree")

            row["distance_km"] = distance.observed_distance_km

        exports["status"]["source"] = "hudi"
        exports["status"]["day"] = day

        write_gold_exports(exports, args.output)

        print("Lakehouse processing completed")
        print("Vehicles:", len(exports["latest"]))
        print("Incidents:", len(exports["incidents"]))
        print("Stop zones:", len(exports["zones"]))

    finally:
        spark.stop()


if __name__ == "__main__":
    main()

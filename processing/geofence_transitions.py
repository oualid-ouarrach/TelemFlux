from pyspark.sql import functions as F
from pyspark.sql.window import Window


def detect_zone_exits(df):
    if df.isStreaming:
        raise ValueError("Zone transitions require historical telemetry")

    ordered = df.withColumn(
        "_event_time",
        F.try_to_timestamp(F.col("timestamp"))
    )

    vehicle_window = Window.partitionBy("vehicle_id").orderBy(
        "_event_time"
    )

    return (
        ordered
        .withColumn(
            "_previous_outside",
            F.lag("outside_zone").over(vehicle_window)
        )
        .withColumn(
            "zone_exit",
            F.coalesce(
                (~F.col("_previous_outside"))
                & F.col("outside_zone"),
                F.lit(False)
            )
        )
        .drop("_previous_outside", "_event_time")
    )

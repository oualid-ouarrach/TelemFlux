from pyspark.sql import functions as F
from pyspark.sql.window import Window


def compute_daily_stats(df):
    if df.isStreaming:
        raise ValueError("Daily statistics require historical telemetry")

    ordered = df.withColumn(
        "_event_time",
        F.try_to_timestamp(F.col("timestamp"))
    )

    vehicle_window = Window.partitionBy("vehicle_id").orderBy(
        "_event_time"
    )

    positions = (
        ordered
        .withColumn(
            "_prev_lat",
            F.lag("latitude").over(vehicle_window)
        )
        .withColumn(
            "_prev_lon",
            F.lag("longitude").over(vehicle_window)
        )
    )

    dlat = F.radians(
        F.col("latitude") - F.col("_prev_lat")
    )

    dlon = F.radians(
        F.col("longitude") - F.col("_prev_lon")
    )

    a = (
        F.pow(F.sin(dlat / 2), 2)
        + F.cos(F.radians(F.col("_prev_lat")))
        * F.cos(F.radians(F.col("latitude")))
        * F.pow(F.sin(dlon / 2), 2)
    )

    a = F.greatest(F.lit(0.0), F.least(F.lit(1.0), a))

    distance = F.when(
        F.col("_prev_lat").isNull(),
        F.lit(0.0)
    ).otherwise(
        2 * 6371.0 * F.asin(F.sqrt(a))
    )

    enriched = (
        positions
        .withColumn("_distance_km", distance)
        .withColumn("day", F.to_date("_event_time"))
    )

    return enriched.groupBy("vehicle_id", "day").agg(
        F.round(F.sum("_distance_km"), 3).alias("distance_km"),
        F.count("*").alias("samples"),
        F.round(F.avg("speed"), 2).alias("avg_speed"),
        F.max("speed").alias("max_speed"),
        F.sum(F.col("speeding").cast("int")).alias("speeding_samples"),
        F.sum(F.col("outside_zone").cast("int")).alias("outside_samples"),
        F.sum(F.col("zone_exit").cast("int")).alias("zone_exits"),
        F.sum(F.col("has_incident").cast("int")).alias("incident_samples")
    ).orderBy("day", "vehicle_id")

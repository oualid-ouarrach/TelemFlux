from pyspark.sql import functions as F


def validate_telemetry(df):
    valid = (
        F.col("vehicle_id").isNotNull()
        & (F.length(F.trim(F.col("vehicle_id"))) > 0)
        & F.try_to_timestamp(F.col("timestamp")).isNotNull()
        & F.col("latitude").between(-90, 90)
        & F.col("longitude").between(-180, 180)
        & (F.col("speed") >= 0)
        & (F.col("speed") < float("inf"))
    )

    return df.withColumn(
        "is_valid",
        F.coalesce(valid, F.lit(False))
    )

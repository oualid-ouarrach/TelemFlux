from pyspark.sql import functions as F


def detect_incidents(df, speed_limit=80.0,
                     min_lat=30.35, max_lat=30.50,
                     min_lon=-9.70, max_lon=-9.45):

    inside_zone = (
        F.col("latitude").between(min_lat, max_lat)
        & F.col("longitude").between(min_lon, max_lon)
    )

    return (
        df.filter(F.col("is_valid"))
        .withColumn("speeding", F.col("speed") > speed_limit)
        .withColumn("outside_zone", ~inside_zone)
        .withColumn(
            "has_incident",
            F.col("speeding") | F.col("outside_zone")
        )
    )

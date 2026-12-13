from pyspark.sql import functions as F
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.clustering import KMeans


def cluster_stop_zones(df, k=2, stop_speed=1.0):
    if k < 2:
        raise ValueError("At least two clusters are required")

    stops = df.filter(
        F.col("speed").between(0, stop_speed)
    )

    if stops.select("latitude", "longitude").distinct().count() < k:
        raise ValueError("Not enough distinct stop locations")

    assembler = VectorAssembler(
        inputCols=["latitude", "longitude"],
        outputCol="features"
    )

    features = assembler.transform(stops)

    model = KMeans(
        k=k,
        seed=42,
        featuresCol="features",
        predictionCol="cluster_id"
    ).fit(features)

    predictions = model.transform(features)

    return predictions.groupBy("cluster_id").agg(
        F.avg("latitude").alias("latitude"),
        F.avg("longitude").alias("longitude"),
        F.count("*").alias("stop_count")
    ).orderBy("cluster_id")

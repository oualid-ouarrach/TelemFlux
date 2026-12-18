from pyspark.sql import SparkSession
from stop_clustering import cluster_stop_zones


spark = SparkSession.builder \
    .master("local[2]") \
    .appName("StopClusteringTest") \
    .config("spark.ui.enabled", "false") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

try:
    data = [
        ("V001", 30.400, -9.600, 0.0),
        ("V002", 30.401, -9.601, 0.5),
        ("V003", 30.399, -9.599, 1.0),
        ("V001", 30.460, -9.500, 0.0),
        ("V002", 30.461, -9.501, 0.3),
        ("V003", 30.459, -9.499, 0.0),
        ("V004", 30.430, -9.550, 45.0),
        ("V004", 30.440, -9.540, 80.0)
    ]

    df = spark.createDataFrame(
        data,
        ["vehicle_id", "latitude", "longitude", "speed"]
    )

    result = cluster_stop_zones(df, k=2, stop_speed=1.0)
    result.show(truncate=False)

    rows = sorted(result.collect(), key=lambda r: r.latitude)

    assert len(rows) == 2
    print("PASS: two stop zones detected")

    assert sum(r.stop_count for r in rows) == 6
    print("PASS: moving vehicles excluded")

    assert all(r.stop_count == 3 for r in rows)
    print("PASS: three stop samples per cluster")

    assert abs(rows[0].latitude - 30.400) < 0.0001
    assert abs(rows[0].longitude + 9.600) < 0.0001
    print("PASS: first cluster center")

    assert abs(rows[1].latitude - 30.460) < 0.0001
    assert abs(rows[1].longitude + 9.500) < 0.0001
    print("PASS: second cluster center")

    try:
        cluster_stop_zones(df, k=1)
    except ValueError:
        print("PASS: invalid cluster count rejected")
    else:
        raise AssertionError("Invalid k was accepted")

    try:
        cluster_stop_zones(df.limit(1), k=2)
    except ValueError:
        print("PASS: insufficient stop locations rejected")
    else:
        raise AssertionError("Insufficient data was accepted")

    print("All 7 clustering checks passed.")

finally:
    spark.stop()

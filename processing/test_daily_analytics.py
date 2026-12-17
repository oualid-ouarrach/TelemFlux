from pyspark.sql import SparkSession

from telemetry_validation import validate_telemetry
from incident_detection import detect_incidents
from geofence_transitions import detect_zone_exits
from daily_analytics import compute_daily_stats


spark = (
    SparkSession.builder
    .master("local[2]")
    .appName("DailyAnalyticsTest")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:
    data = [
        ("V001", "2026-12-14T10:01:00Z", 30.41, -9.60, 90.0),
        ("V001", "2026-12-14T10:00:00Z", 30.40, -9.60, 60.0),
        ("V001", "2026-12-14T10:02:00Z", 30.42, -9.60, 60.0),
        ("V002", "2026-12-14T10:00:00Z", 30.45, -9.50, 0.0),
        ("V002", "2026-12-14T10:01:00Z", 30.45, -9.50, 0.0),
        ("V003", "2026-12-14T23:59:00Z", 30.40, -9.60, 30.0),
        ("V003", "2026-12-15T00:01:00Z", 30.41, -9.60, 40.0),
        ("V004", "2026-12-14T10:00:00Z", 30.40, -9.60, -5.0)
    ]

    df = spark.createDataFrame(
        data,
        ["vehicle_id", "timestamp", "latitude", "longitude", "speed"]
    )

    events = detect_incidents(validate_telemetry(df))
    events = detect_zone_exits(events)

    result = compute_daily_stats(events)
    result.show(truncate=False)

    rows = {
        (r.vehicle_id, str(r.day)): r
        for r in result.collect()
    }

    v1 = rows[("V001", "2026-12-14")]
    v2 = rows[("V002", "2026-12-14")]
    v3 = rows[("V003", "2026-12-15")]

    assert len(rows) == 4
    print("PASS: daily grouping")

    assert abs(v1.distance_km - 2.224) < 0.005
    print("PASS: GPS distance calculation")

    assert v1.samples == 3
    print("PASS: sample count")

    assert v1.avg_speed == 70.0
    assert v1.max_speed == 90.0
    print("PASS: speed statistics")

    assert v1.speeding_samples == 1
    print("PASS: speeding statistics")

    assert v2.distance_km == 0.0
    print("PASS: stationary vehicle distance")

    assert abs(v3.distance_km - 1.112) < 0.005
    print("PASS: distance across midnight")

    assert all(key[0] != "V004" for key in rows)
    print("PASS: invalid telemetry excluded")

    print("All 8 daily analytics checks passed.")

finally:
    spark.stop()

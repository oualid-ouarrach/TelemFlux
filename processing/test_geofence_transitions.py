from pyspark.sql import SparkSession

from telemetry_validation import validate_telemetry
from incident_detection import detect_incidents
from geofence_transitions import detect_zone_exits


spark = (
    SparkSession.builder
    .master("local[2]")
    .appName("GeofenceTransitionsTest")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.shuffle.partitions", "2")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:
    data = [
        ("V001", "2026-12-14T00:00:04Z", 30.60, -9.60, 40.0),
        ("V001", "2026-12-14T00:00:00Z", 30.35, -9.60, 40.0),
        ("V001", "2026-12-14T00:00:01Z", 30.60, -9.60, 40.0),
        ("V001", "2026-12-14T00:00:02Z", 30.61, -9.60, 40.0),
        ("V001", "2026-12-14T00:00:03Z", 30.40, -9.60, 40.0),
        ("V001", "2026-12-14T00:00:01.500Z", 30.40, -9.60, -5.0),
        ("V002", "2026-12-14T00:00:00Z", 30.60, -9.60, 50.0),
        ("V002", "2026-12-14T00:00:01Z", 30.40, -9.60, 50.0),
        ("V002", "2026-12-14T00:00:02Z", 30.60, -9.60, 50.0)
    ]

    df = spark.createDataFrame(
        data,
        ["vehicle_id", "timestamp", "latitude", "longitude", "speed"]
    )

    events = detect_incidents(validate_telemetry(df))
    result = detect_zone_exits(events)

    result.select(
        "vehicle_id", "timestamp", "outside_zone", "zone_exit"
    ).orderBy("vehicle_id", "timestamp").show(truncate=False)

    rows = {
        (r.vehicle_id, r.timestamp): r
        for r in result.collect()
    }

    def get(vehicle, second):
        return rows[
            (vehicle, f"2026-12-14T00:00:{second:02d}Z")
        ]

    assert len(rows) == 8
    print("PASS: invalid telemetry excluded")

    assert not get("V001", 0).outside_zone
    assert not get("V001", 0).zone_exit
    print("PASS: zone boundary treated as inside")

    assert get("V001", 1).zone_exit
    print("PASS: first zone exit detected")

    assert get("V001", 2).outside_zone
    assert not get("V001", 2).zone_exit
    print("PASS: repeated exit alert prevented")

    assert not get("V001", 3).outside_zone
    assert not get("V001", 3).zone_exit
    print("PASS: vehicle re-entry detected correctly")

    assert get("V001", 4).zone_exit
    print("PASS: second zone exit detected")

    assert not get("V002", 0).zone_exit
    print("PASS: initial outside position is not a transition")

    assert get("V002", 2).zone_exit
    print("PASS: vehicles processed independently")

    assert sum(r.zone_exit for r in rows.values()) == 3
    print("PASS: total zone exit count")

    print("All 9 geofence transition checks passed.")

finally:
    spark.stop()

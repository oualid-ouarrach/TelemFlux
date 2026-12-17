def compute_fleet_stats(df):
    df.createOrReplaceTempView("telemetry")

    return df.sparkSession.sql("""
        SELECT
            vehicle_id,
            COUNT(*) AS total_positions,
            ROUND(AVG(speed), 2) AS avg_speed,
            MAX(speed) AS max_speed,
            SUM(CASE WHEN speeding THEN 1 ELSE 0 END)
                AS speeding_count,
            SUM(CASE WHEN outside_zone THEN 1 ELSE 0 END)
                AS outside_zone_count,
            SUM(CASE WHEN has_incident THEN 1 ELSE 0 END)
                AS incident_count
        FROM telemetry
        GROUP BY vehicle_id
        ORDER BY vehicle_id
    """)

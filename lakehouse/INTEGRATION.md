# TelemFlux — Mission 2 integration contract

Status: proposed handoff based on the local implementation verified on 17 December 2026. Team acceptance and live integration are pending.

## 1. Upstream input (ingestion / processing team)

The existing team contract in `../docs/data-format.md` defines messages on Kafka topic `positions`:

```json
{"vehicle_id":"V001","timestamp":"2026-12-09T01:30:00Z","latitude":30.4278,"longitude":-9.5981,"speed":65.0}
```

The lakehouse batch input is UTF-8 newline-delimited JSON (one object per line), not a JSON array. Write complete immutable objects with unique names into bucket `fleet`, key `bronze/positions/date=YYYY-MM-DD/batch_<unique-id>.jsonl`. Derive the partition from the event's UTC date, not the arrival date. Split batches that span multiple UTC dates. All five fields are required; nonempty ID, parseable UTC timestamp, finite coordinates in [-90,90] and [-180,180], finite nonnegative speed in km/h. Preserve original messages in Bronze. Kafka-to-Bronze delivery, offset/checkpoint policy and retries need agreement and an integration test; the supplied local writer is a fixture, not a Kafka consumer.

## 2. Storage access

| Consumer | Endpoint |
|---|---|
| Host S3 client | `http://127.0.0.1:19000` |
| Docker jobs on `telemflux-net` | `http://telemflux-minio:9000` |
| Host MinIO console | `http://127.0.0.1:19001` |

Bucket: `fleet`. Use environment-provided credentials, S3 path-style addressing and the tested local HTTP configuration. Do not share real credentials in Git. Other computers must use their own local deployment or a separately agreed secured endpoint; loopback is not remotely accessible.

## 3. Downstream tables

All paths below are Hudi table roots. Use the Hudi snapshot reader, never glob physical Parquet versions. Date partitions are UTC `YYYY-MM-DD`. Hudi metadata columns are not business fields.

| S3A root | Logical grain |
|---|---|
| `s3a://fleet/silver/positions` | one event per vehicle and UTC timestamp |
| `s3a://fleet/gold/vehicle_daily` | one vehicle per date |
| `s3a://fleet/gold/fleet_daily` | one fleet per date |
| `s3a://fleet/gold/vehicle_distance_daily` | one vehicle per date |

Silver fields: `event_id` (stable SHA-256 key), `date`, `vehicle_id`, `timestamp` (UTC Spark timestamp), `latitude`, `longitude`, `speed` (km/h). Silver removes exact duplicates, rejects invalid records, and rejects conflicting payloads for the same event key within the input batch. Commit-time upsert ordering is not event-version ordering.

Vehicle daily fields: `date`, `vehicle_id`, `gps_records`, `avg_speed_kmh`, `min_speed_kmh`, `max_speed_kmh`, `above_threshold_records`, `last_timestamp_utc`, `last_speed_kmh`, `last_observed_status`, `speed_threshold_kmh`.

Fleet daily fields: `date`, `observed_vehicles`, `moving_at_last_observation`, `stationary_at_last_observation`, `gps_records`, `avg_speed_kmh`, `min_speed_kmh`, `max_speed_kmh`, `above_threshold_records`, `vehicles_above_threshold`, `moving_pct`, `speed_threshold_kmh`.

Distance daily fields:

| Field | Meaning |
|---|---|
| `date`, `vehicle_id` | Composite logical join key |
| `gps_records` | Number of observations |
| `distance_segments` | Number of consecutive within-day segments |
| `observed_distance_km` | Haversine sum, rounded to 3 decimals; NULL if no segment |
| `distance_status` | `ESTIMATED` or `INSUFFICIENT_OBSERVATIONS` |

Join vehicle and distance on both `date` and `vehicle_id`. Preserve NULL; zero means observed segments total zero, not missing data. Speed averages are sample-weighted. Movement describes the last observation, not present real-time status. The threshold (default demo 80 km/h) is configurable and counts observations strictly above it, not legal violations or distinct episodes.

## 4. Optional JSON serving contract

`export_gold.py` publishes `dashboard/data/gold_snapshot.json` with `schema_version: 1`, `date`, `exported_at_utc`, `fleet` (one object) and `vehicles` (array). Vehicle timestamps are ISO UTC strings. It contains speed/activity data only; distance is available in its separate Hudi table. Do not interpret missing distance in JSON as zero. The generated snapshot is excluded from Git.

## 5. Execution ordering / ownership

For each date: complete Bronze input -> run `bronze_to_silver.py` -> run `persist_gold.py` and `persist_distance.py` -> optionally run `export_gold.py`. Use the commands in README. Do not run overlapping writers for the same tables. The three Gold commits are independent; run all jobs successfully before consumers read the date. On a partial failure, recompute the affected date from the intended Silver snapshot. No cross-table transaction is guaranteed.

Mission 2 delivers the storage, batch transformations, verified Hudi tables and optional JSON export. Ingestion, streaming/geofence detection, ML, orchestration and dashboards remain with their assigned teammates. The incident/geofence schema and aggregation handoff require agreement with the processing owner; this implementation provides threshold observation counts only.

## 6. Team acceptance checklist

- [ ] Ingestion owner produces contract-compliant Bronze JSONL from Kafka.
- [ ] Processing owner reads Silver Hudi snapshots successfully and agrees on incident output.
- [ ] Consumer owner reads Gold tables, joins distance correctly and handles NULL.
- [ ] Orchestration owner executes the jobs in order and handles failures.
- [ ] Team reproduces infrastructure on another machine and completes an end-to-end run.

Local functional tests passed; none of the unchecked team integration steps is claimed as completed.

# TelemFlux — Mission 2: Data Lake & Lakehouse

This module stores raw GPS observations, validates them, maintains a clean Apache Hudi table and produces daily fleet/vehicle analytics. It provides storage and data contracts for the other TelemFlux modules; MQTT/Kafka ingestion, orchestration and graphical visualization are outside this module.

## Architecture

```mermaid
flowchart TD
    I[GPS JSONL batches] --> B[Bronze: MinIO raw objects]
    B --> S[Spark validation and deduplication]
    S --> H[Silver: Hudi GPS positions]
    H --> A[Spark daily aggregation]
    H --> L[Gold: vehicle_distance_daily]
    A --> V[Gold: vehicle_daily]
    A --> F[Gold: fleet_daily]
    V --> E[Verified JSON export]
    F --> E
    E --> D[Downstream dashboard consumer]
```

| Layer | Location in bucket `fleet` | Format |
|---|---|---|
| Bronze | `bronze/positions/date=YYYY-MM-DD/*.jsonl` | UTF-8 JSONL |
| Silver | `silver/positions` | Hudi Copy-on-Write / Parquet |
| Gold | `gold/vehicle_daily` | Hudi Copy-on-Write / Parquet |
| Gold | `gold/fleet_daily` | Hudi Copy-on-Write / Parquet |
| Gold | `gold/vehicle_distance_daily` | Hudi Copy-on-Write / Parquet |
| Tests | `tests/` | Isolated fixtures and tables |

Silver and Gold are partitioned by UTC date. Read Hudi tables through the Hudi snapshot reader, not by globbing their physical Parquet files.

## Tested environment

- Windows PowerShell, Docker Desktop with Linux containers; Python 3.12.10 for local S3 scripts.
- MinIO image: `ghcr.io/projekt-manager-org/minio:RELEASE.2025-09-07T16-13-09Z` (the image used in the local tests; availability must be verified on a fresh machine).
- Spark image: `apache/spark:3.5.6-java17-python3`; Java 17, Hadoop 3.3.4, Scala 2.12.
- Maven dependencies: `org.apache.hadoop:hadoop-aws:3.3.4`, `org.apache.hudi:hudi-spark3.5-bundle_2.12:1.2.0`.
- Host Python requires boto3. PySpark and Java are provided by the Docker image, not installed on the Windows host.

## Setup on a fresh machine

Run commands from the repository root. If the existing `telemflux-minio` container already holds data, do not recreate it: start or reuse it with its original credentials and skip the fresh deployment commands. Do not remove the named volume.

```powershell
# Fresh setup only; reuse the existing venv if present.
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r .\lakehouse\requirements.txt

# Enter the credentials in the current PowerShell session (not in Git).
$env:MINIO_ROOT_USER = Read-Host 'MinIO username'
$securePassword = Read-Host 'MinIO password' -AsSecureString
$env:MINIO_ROOT_PASSWORD = [System.Net.NetworkCredential]::new('', $securePassword).Password
Remove-Variable securePassword
$env:AWS_ACCESS_KEY_ID = $env:MINIO_ROOT_USER
$env:AWS_SECRET_ACCESS_KEY = $env:MINIO_ROOT_PASSWORD
```

Use a unique strong password. For an existing container, use the credentials already configured for it. `lakehouse/.env.example` is an optional configuration template, not a real secret file. Environment values must be set again in a new shell; the local Python scripts and Docker Spark jobs use environment variables.

```powershell
# Fresh infrastructure only. Both external resources are referenced by Compose.
docker network inspect telemflux-net *> $null
if ($LASTEXITCODE -ne 0) { docker network create telemflux-net }
docker volume create telemflux_minio_data
docker compose -f .\lakehouse\compose.yaml config --quiet
if ($LASTEXITCODE -ne 0) { throw 'Invalid Compose configuration' }
docker compose -f .\lakehouse\compose.yaml up -d
```

Open the console at http://127.0.0.1:19001, sign in and create a bucket named `fleet` if it does not already exist. The S3 API is available at `http://127.0.0.1:19000` from Windows and `http://telemflux-minio:9000` from containers on `telemflux-net`. Ports bind to loopback only. This is a local development configuration, not a secured production deployment.

## Reproduce the reference run

The sample date is 2026-12-09 (UTC). On an empty demo bucket, run:

```powershell
.\.venv\Scripts\python.exe .\lakehouse\write_bronze_batch.py
.\.venv\Scripts\python.exe .\lakehouse\read_bronze_batch.py
```

The writer creates a new raw object every run; repeated uploads can increase Bronze records even when Silver removes exact duplicates. Individual-object Bronze scripts are exploratory helpers and are not the JSONL batch input used by the transformation.

Prepare a reusable Spark launcher in the same PowerShell session:

```powershell
$ivyCache = "$env:LOCALAPPDATA\TelemFlux\spark-ivy"
New-Item -ItemType Directory -Force -Path $ivyCache, '.\dashboard\data' | Out-Null

function Invoke-LakehouseSpark {
    param([string]$Script, [string[]]$ScriptArgs = @())
    docker run --rm `
      --network telemflux-net `
      -e AWS_ACCESS_KEY_ID `
      -e AWS_SECRET_ACCESS_KEY `
      -v "${PWD}:/workspace:ro" `
      -v "${PWD}/dashboard/data:/dashboard-data" `
      -v "${ivyCache}:/tmp/ivy" `
      apache/spark:3.5.6-java17-python3 `
      /opt/spark/bin/spark-submit `
      --master 'local[2]' `
      --driver-memory 2g `
      --conf spark.jars.ivy=/tmp/ivy `
      --conf spark.executor.heartbeatInterval=60s `
      --conf spark.network.timeout=300s `
      --conf spark.serializer=org.apache.spark.serializer.KryoSerializer `
      --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.hudi.catalog.HoodieCatalog `
      --conf spark.sql.extensions=org.apache.spark.sql.hudi.HoodieSparkSessionExtension `
      --conf spark.kryo.registrator=org.apache.spark.HoodieSparkKryoRegistrar `
      --packages 'org.apache.hadoop:hadoop-aws:3.3.4,org.apache.hudi:hudi-spark3.5-bundle_2.12:1.2.0' `
      "/workspace/lakehouse/$Script" @ScriptArgs
    if ($LASTEXITCODE -ne 0) { throw "Spark job failed: $Script" }
}

Invoke-LakehouseSpark -Script 'test_spark_minio.py'
Invoke-LakehouseSpark -Script 'validate_bronze.py'
Invoke-LakehouseSpark -Script 'bronze_to_silver.py' -ScriptArgs @('--date','2026-12-09')
Invoke-LakehouseSpark -Script 'persist_gold.py' -ScriptArgs @('--date','2026-12-09','--speed-threshold','80')
Invoke-LakehouseSpark -Script 'persist_distance.py' -ScriptArgs @('--date','2026-12-09')
Invoke-LakehouseSpark -Script 'export_gold.py' -ScriptArgs @('--date','2026-12-09')
Get-Content .\dashboard\data\gold_snapshot.json
```

The first Spark run needs access to the Maven repositories; the Ivy cache is reused on later runs. This consolidated launcher is documentation for the previously tested individual Docker commands; it has not itself been run on Windows yet.

## Processing semantics

- Bronze: append raw batches, including the original GPS fields.
- Silver: trim IDs, parse timestamps, verify partition date, coordinate ranges and finite nonnegative speed; remove exact duplicates; reject conflicting values sharing a vehicle/timestamp within the selected input; upsert using a deterministic SHA-256 event ID derived from vehicle ID and UTC timestamp. Invalid rows are counted and sampled in logs, not persisted to a quarantine table.
- Gold: calculate daily GPS counts, sample-weighted average speed, extrema, observations above a configurable threshold and latest observed movement status. Replace the selected date partition using Hudi `insert_overwrite`. The vehicle key is vehicle ID within a date partition; the fleet key is date.
- Distance: order observations by vehicle and UTC timestamp within each date; sum consecutive great-circle segments using the Haversine formula (Earth radius 6371.0088 km), round to three decimals, return NULL when there are no segments. Store separately in `vehicle_distance_daily` with one row per vehicle per date.
- Export: read the fleet and vehicle speed/activity Gold Hudi snapshots for the same date, verify consistency, and replace `dashboard/data/gold_snapshot.json` with validated JSON. This generated snapshot is ignored by Git. Export only after both Gold writes complete, without concurrent writers.

## Verified results (2026-12-17 local tests)

Reference dataset: four observations on 2026-12-09, speeds 65, 95, 0 and 50 km/h. Gold produced four vehicle rows and one fleet row: average 52.5 km/h, maximum 95 km/h, three moving vehicles at their last observation, one stationary, one observation above 90 km/h, moving share 75%.

| Test | Observed result |
|---|---|
| Bronze read and Spark connectivity | Four records read |
| Silver clean batch and identical replay | Four rows, zero duplicate event keys |
| Isolated quality fixture | 10 raw, 7 invalid, 1 exact duplicate, 2 clean |
| Silver update and insert | Three rows, corrected value and unrelated record preserved |
| Silver conflicting event keys | Batch rejected before write, prior snapshot unchanged |
| Gold persistence and replay | Four vehicle rows, one fleet row, zero mismatches/duplicates |
| Gold partition isolation | Dec 9 average 80 to 45; Dec 10 unchanged at 15; total four vehicle and two fleet rows |
| Distance isolated test | 2.224 km, 0 km, NULL and 2.224 km; chronological ordering, antimeridian, UTC-day filtering and identical replay passed |
| Main Gold distance | Four rows; all NULL (one point per vehicle); zero mismatches or duplicates |
| JSON export | Consistency and JSON read-back passed |

The partition test can be reproduced with `Invoke-LakehouseSpark -Script 'test_gold_partitions.py'`; it creates a unique isolated path under `tests/gold_partition/` and does not write main tables. The distance test is `Invoke-LakehouseSpark -Script 'persist_distance.py' -ScriptArgs @('--test')`; it uses a unique isolated path under `tests/distance/`. Other fixture scripts are retained for Silver testing. Avoid running them against the main Silver path.

## Team integration

See [INTEGRATION.md](INTEGRATION.md) for the proposed handoff contract. The upstream Kafka-to-Bronze connector and downstream consumer must be validated jointly with their respective owners.

## Known limits and handoff

- This is a tested local batch implementation, not a production or continuous pipeline. Team integration and fresh deployment remain to be validated.
- The 80 km/h threshold is a demonstration parameter, not a legal speed limit. Moving/stationary is based on the last observed speed, not live vehicle state. Distance is an estimate of observed straight-line GPS segments within a UTC day, not road distance; gaps, GPS noise and midnight boundaries affect the result. Trips, geofence detection and travel duration are not implemented here. Incident counts refer to observations above the configured threshold, not distinct incident episodes. Geofence incident integration is pending the processing team.
- Silver uses commit-time ordering; replaying an outdated correction after a newer correction may replace the newer value. Identical replay tests do not establish general event-version ordering.
- The three Gold tables have separate commits. If a partial failure occurs, rerun the selected date before exporting. The current JSON schema v1 does not include distance; downstream consumers may join the distance Hudi table by date and vehicle ID. Empty dates are rejected rather than deleting an existing partition. The exporter checks consistency, but not cross-table transactional atomicity.
- Hudi metadata and instrumentation warnings occurred during tests, including a retried metadata creation exception. Final read-back checks passed; the underlying cause was not fully investigated.
- The JSON export is bounded to 10,000 vehicles by default and is a single-date snapshot, not a streaming interface.
- Do not commit credentials, generated snapshots, the virtual environment or test object data. The existing Docker Compose setup for ingestion is maintained separately.

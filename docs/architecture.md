# System architecture

## Data ingestion

Simulated GPS devices send vehicle positions and speed through MQTT.
The messages are then sent to the Kafka topic `positions`.

## Data storage

- Bronze: raw GPS data.
- Silver: vehicle trajectories stored using Apache Hudi.
- Gold: distance, speed and incidents per vehicle.

## Data processing

- Spark Structured Streaming for speeding and geofence detection.
- Spark SQL for fleet statistics.
- Spark MLlib (KMeans) to identify stopping areas.

## Orchestration

Apache Airflow will generate a daily driving report.

## Dashboard

Grafana or Streamlit will display vehicle positions and incidents.

## Deployment

The services will run using Docker Compose.

This architecture is a first proposal and may change during development.

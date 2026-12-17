# TelemFlux

TelemFlux is a group project developed as part of our Big Data course in the Master's program in Embedded Systems.

The goal is to monitor a fleet of vehicles in real time using GPS data such as location and speed.

## Project objectives

- Track vehicle positions in real time.
- Detect speeding and geofence violations.
- Store and analyze vehicle data.
- Identify common stopping areas.
- Display fleet information on a dashboard.

## Planned technologies

- Python
- MQTT and Apache Kafka
- Apache Spark (Streaming, SQL and MLlib)
- MinIO and Apache Hudi
- Apache Airflow
- Docker Compose

## Project status

The GPS ingestion demo sends simulated Agadir vehicle readings through MQTT to Kafka.
See the [PowerShell walkthrough](docs/ingestion.md) to run it locally.

## License

MIT License.

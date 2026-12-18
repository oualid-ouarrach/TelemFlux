# TelemFlux

TelemFlux is a fleet monitoring prototype using simulated GPS data near Agadir, Morocco.

**GPS simulator → Mosquitto (MQTT) → Python bridge → Apache Kafka**

## 1. Broker startup

Docker Compose shows both brokers are healthy. The bridge listens on `telemflux/gps` and forwards valid readings to the Kafka topic `positions`.

![Mosquitto and Kafka health checks and the bridge subscription log](docs/images/01-brokers.png)

## 2. GPS simulation

In this run, each vehicle reports its ID, UTC timestamp, coordinates and speed every two seconds. Only `V003` remains stationary at 0 km/h.

![Successive GPS readings for vehicles V001 through V004](docs/images/02-gps-simulation.png)

## 3. Kafka records

Offsets 12–19 contain two batches of four readings. At offset 12, the key `V001` and speed of 65 km/h match the first simulator reading.

![Kafka consumer showing vehicle IDs as keys alongside the original JSON readings](docs/images/03-kafka-messages.png)

## 4. End-to-end validation

The `PASS` result confirms that all four valid readings arrived unchanged with the correct keys. The bridge rejected malformed JSON and a reading with negative speed.

![Four matching Kafka records at offsets 52–55 and a passing validation check](docs/images/04-end-to-end.png)

## 5. Integrated pipeline

Kafka -> MinIO Bronze -> Spark/Hudi Silver and Gold -> Streamlit.

The processing module validates GPS readings, detects speeding and geofence exits, calculates daily statistics and identifies stop zones with KMeans.

The lakehouse_refresh Airflow DAG coordinates the integrated batch pipeline.

The integration test completed on December 18, 2026 with:

- 9 valid GPS readings and 4 vehicles.
- 1 speeding observation and 1 geofence exit.
- 1.779 km of estimated GPS distance.
- 2 stop-zone clusters.
- 5 successful Airflow tasks.

![TelemFlux dashboard](docs/images/06-dashboard.webp)

See [integration and validation](docs/integration-validation.md) for the test results, commands, screenshots and limitations.

## Project context

TelemFlux is an academic group project for the **Big Data module** in the Master’s program in Embedded Systems.

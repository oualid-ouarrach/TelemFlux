# TelemFlux

TelemFlux tracks four simulated vehicles around Agadir, Morocco. It maps their latest positions and uses GPS history to estimate distances, flag speeding and detect when vehicles leave the area.

## 1. GPS simulation and ingestion (Amine)

A Python simulator sends GPS readings to Mosquitto over MQTT. The bridge subscribes to `telemflux/gps`, checks each message and forwards valid readings to the Kafka topic `positions`.

![Bridge log confirming the MQTT subscription to telemflux/gps and forwarding to Kafka’s positions topic](docs/images/readme/01-bridge.png)

Every two seconds, each vehicle reports its coordinates, speed and UTC timestamp. In this sample, V002 is travelling at 95 km/h while V003 is parked.

![GPS readings for V001 to V004 at 16:53:01 UTC, with V003 stationary](docs/images/readme/02-simulator.png)

The bridge uses the vehicle ID as the Kafka key and preserves the original JSON. At offset 12, V001’s timestamp and speed of 65 km/h match the simulator output.

![Kafka consumer showing V001 and V002 as message keys at offsets 12 and 13](docs/images/readme/03-kafka.png)

In the delivery test, the bridge rejected malformed JSON and a speed of −1 km/h. All four valid readings reached Kafka unchanged. The bridge kept V002’s 95 km/h reading so Spark could flag it as speeding.

![Delivery test passing with four matching messages and two rejected inputs](docs/images/readme/04-delivery-test.png)

## 2. GPS storage and data quality (Noureddine)

A connector saves Kafka messages in MinIO’s `fleet` bucket. Keeping the original readings lets us replay a day’s data and check Spark’s results.

![Bronze, Silver and Gold folders in the MinIO fleet bucket](docs/images/readme/05-minio.webp)

| Layer | Contents |
| --- | --- |
| Bronze | Raw JSON records grouped by UTC date, with Kafka offsets for tracing each message |
| Silver | Validated positions in Apache Hudi, one per vehicle and timestamp |
| Gold | Daily vehicle and fleet statistics, including speed and estimated distance |

Spark removes exact duplicates. If two positions conflict for the same vehicle and timestamp, it stops the batch before updating Silver. In a separate test with ten records, Spark rejected seven invalid readings and removed one duplicate, leaving two valid positions.

To estimate distance, Spark orders each vehicle’s readings by time and adds the distances between consecutive GPS points using the Haversine formula. This estimate can miss bends between readings.

## 3. Incident detection with Spark (Oualid)

We added five readings to the original four to follow each vehicle over time. Spark checked the nine readings in Silver and found two incidents.

- **Speeding at 01:30 UTC.** V002 reached 95 km/h. Its next reading was exactly 80 km/h, the test limit, so it triggered no second alert.
- **Zone exit at 01:33 UTC.** V004 started outside the area, entered it and left again. Spark counted one exit because only the last reading showed a move from inside to outside.

![Incident table showing a zone exit for V004 at 01:33 UTC and speeding for V002 at 01:30 UTC](docs/images/readme/08-incidents.webp)

We used KMeans in Spark MLlib to group three low-speed readings (0–1 km/h) into two possible stop locations. To distinguish a stop from a pause at a traffic light, we’d also need to measure how long the vehicle stayed there.

![Two clusters near Agadir containing one and two low-speed readings respectively](docs/images/readme/09-stop-clusters.webp)

## 4. Daily workflow and dashboard (Hamid)

The Airflow workflow `lakehouse_refresh` saves new readings, validates them, calculates daily statistics, estimates distances and exports the results for Streamlit. All five tasks passed when we ran `airflow dags test` locally.

![Airflow log showing all five tasks completed successfully](docs/images/readme/10-airflow.webp)

Streamlit checks for new exports every 30 seconds. The dashboard rounds the fleet distance to **1.78 km**. The speeding counter shows one alert, while the incident list also includes the zone exit.

![Streamlit overview with four vehicles, 1.78 km travelled and one speeding alert](docs/images/readme/06-fleet-metrics.webp)

The map shows each vehicle’s latest position. V002 is back at 80 km/h, but the daily report retains its earlier speeding alert. V004 is the only vehicle still outside the area.

![Latest positions near Agadir and the corresponding speeds and zone status](docs/images/readme/07-positions.webp)

## Integration test results

We ran the full pipeline locally on 18 December 2026 using simulated GPS readings dated 9 December 2026.

| Vehicle | Readings | Estimated distance | Incident |
| --- | ---: | ---: | --- |
| V001 | 2 | 0.222 km | None |
| V002 | 2 | 0.111 km | Speeding |
| V003 | 2 | 0.000 km | None |
| V004 | 3 | 1.446 km | Zone exit |
| **Fleet** | **9** | **1.779 km** | **2 incidents** |

## Contexte universitaire

Nous avons réalisé TelemFlux dans le cadre du **module de Big Data** au troisième semestre du master IISE. Ce projet nous a permis de collecter des données GPS en continu, de les stocker dans MinIO et de les analyser avec Spark pour détecter les excès de vitesse et les sorties de zone.

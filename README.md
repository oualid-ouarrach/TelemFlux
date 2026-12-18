# TelemFlux

TelemFlux is a fleet monitoring prototype that tracks four simulated vehicles around Agadir, Morocco.

**Professor Yassine Oukdach, proposed the topic for this project.**

## The problem

At 01:32 UTC, V002 was travelling at the test limit of 80 km/h. Two minutes earlier, it had reached 95 km/h. A dispatcher looking only at the latest reading would miss that speeding incident.

## The solution

TelemFlux pairs a map of the latest vehicle positions with a daily incident log. Spark uses each vehicle’s GPS history to estimate distance, flag speeding and detect when it leaves its assigned area.

## 1. GPS simulation and ingestion (Amine)

A Python simulator publishes GPS readings to `telemflux/gps` through Mosquitto, an MQTT broker. A bridge validates each message and forwards it to the Kafka topic `positions`, where other services can read or replay it.

![Bridge log confirming the MQTT subscription to telemflux/gps and forwarding to Kafka’s positions topic](docs/images/readme/01-bridge.png)

In this run, each vehicle reports its ID, UTC timestamp, coordinates and speed every two seconds.

![GPS readings for V001 to V004 at 16:53:01 UTC, with V003 stationary](docs/images/readme/02-simulator.png)

The bridge uses the vehicle ID as the Kafka key and keeps the original JSON. Each record has an offset, its position in a Kafka partition. At offset 12, V001’s timestamp and speed match the simulator output above (16:53:01 UTC, 65 km/h).

![Kafka consumer showing V001 and V002 as message keys at offsets 12 and 13](docs/images/readme/03-kafka.png)

In a separate delivery test, the bridge rejected malformed JSON and a speed of −1 km/h. All four valid readings arrived unchanged. The bridge accepted V002’s 95 km/h as a valid measurement, which allowed Spark to flag it as speeding.

![Delivery test passing with four matching messages and two rejected inputs](docs/images/readme/04-delivery-test.png)

## 2. GPS storage and data quality (Noureddine)

A connector saves each Kafka record in MinIO’s `fleet` bucket. It builds the file name from the topic, partition and offset. Replaying a record writes to the same location, so our second run created no extra files.

![Bronze, Silver and Gold folders in the MinIO fleet bucket](docs/images/readme/05-minio.webp)

| Layer | Contents |
| --- | --- |
| Bronze | Original GPS readings in JSON Lines files, grouped by UTC date |
| Silver | Validated positions in Apache Hudi, one per vehicle and timestamp |
| Gold | Daily vehicle and fleet statistics, including speed and estimated distance |

Spark removes exact duplicates. Conflicting readings for the same vehicle and timestamp stop the batch before it updates Silver. In a test with ten records, Spark rejected seven invalid readings and removed one duplicate, leaving two valid positions.

Spark uses the Haversine formula to estimate the distance between consecutive GPS points, then adds the segments for each vehicle. The estimate can miss bends in the road between readings.

## 3. Incident detection with Spark (Oualid)

We added five readings to the four from the delivery test. Spark grouped the nine readings by vehicle, sorted them by time and found two incidents.

- **Speeding at 01:30 UTC.** V002 reached 95 km/h. The rule is `speed > 80`, so the next reading at exactly 80 km/h triggered no second alert.
- **Zone exit at 01:33 UTC.** V004 started outside the rectangular boundary around Agadir, entered the area and left again. Spark counted one exit because only the final pair of readings showed a move from inside to outside.

![Incident table showing a zone exit for V004 at 01:33 UTC and speeding for V002 at 01:30 UTC](docs/images/readme/08-incidents.webp)

The two circles below mark possible stops. We used KMeans in Spark MLlib to group three low-speed readings (0–1 km/h) by location. Confirming a stop would also require measuring how long the vehicle stayed there.

![Two clusters near Agadir containing one and two low-speed readings respectively](docs/images/readme/09-stop-clusters.webp)

## 4. Daily workflow and dashboard (Hamid)

The Airflow workflow `lakehouse_refresh` saves new readings, validates them, calculates daily statistics, estimates distances and exports JSON files for Streamlit. Before exporting, Spark checks that the distance and speed calculations used the same number of readings for each vehicle.

![Airflow log showing all five tasks completed successfully](docs/images/readme/10-airflow.webp)

Streamlit checks for new files every 30 seconds. The dashboard shows the latest completed batch. It rounds the fleet distance to **1.78 km** and counts one speeding incident. The zone exit appears separately in the incident log.

![Streamlit overview with four vehicles, 1.78 km travelled and one speeding alert](docs/images/readme/06-fleet-metrics.webp)

The table below shows V002 back at 80 km/h, yet the report still records the earlier speeding alert. Only V004 has `outside_zone` checked.

![Latest positions near Agadir and the corresponding speeds and zone status](docs/images/readme/07-positions.webp)

## Integration test results

We ran the pipeline locally on 18 December 2026 using simulated GPS readings dated 9 December 2026.

| Vehicle | Readings | Estimated distance | Incident |
| --- | ---: | ---: | --- |
| V001 | 2 | 0.222 km | None |
| V002 | 2 | 0.111 km | Speeding |
| V003 | 2 | 0.000 km | None |
| V004 | 3 | 1.446 km | Zone exit |
| **Fleet** | **9** | **1.779 km** | **2 incidents** |

All five Airflow tasks passed when we ran `airflow dags test` on the nine stored readings. We tested Spark Structured Streaming separately from the daily dashboard workflow.

## Academic context

We developed TelemFlux for the **Big Data module** in the third semester of the IISE master’s programme at Ibn Zohr University’s Faculty of Sciences in Agadir. We learned to combine continuous GPS data collection with daily batch processing and trace each alert back to the original readings.

**Supervisor** : Prof. Yassine Oukdach

# TelemFlux

**Fleet monitoring with simulated GPS data in Agadir, Morocco**

We built TelemFlux for the **Big Data module (ISSE-05)** in the second year of the Master’s in Embedded Systems at the Faculty of Sciences, Ibn Zohr University, Agadir. Prof. Yassine Oukdach supervised the project during the 2026–2027 academic year.

At 01:30 UTC in our simulation, vehicle V002 was travelling at 95 km/h. Two minutes later, it was travelling at 80 km/h. A dispatcher looking at the latest speed would miss the earlier speeding incident. We wanted to show both what was happening at the last recorded position and what had happened during the trip.

Our prototype follows four vehicles near Agadir. A Python simulator publishes GPS readings over MQTT. A bridge checks each message and forwards it to Kafka. We keep the readings in MinIO so that Spark can reconstruct each vehicle’s movements. Airflow coordinates the daily calculations, and Streamlit displays the results.

## 1. GPS simulation and message delivery

**Amine Messak**

We gave each vehicle a different starting condition so that we could predict what the system should report.

| Vehicle | Initial speed | Starting condition |
| --- | ---: | --- |
| V001 | 65 km/h | Moving inside the area |
| V002 | 95 km/h | Above the 80 km/h test limit |
| V003 | 0 km/h | Stationary inside the area |
| V004 | 50 km/h | Already outside the area |

### Following a reading from MQTT to Kafka

Docker Compose starts Mosquitto and Kafka. Mosquitto receives messages on the MQTT topic `telemflux/gps`. The last line of the terminal shows the Python bridge subscribing to that topic and forwarding accepted messages to the Kafka topic `positions`.

![Docker Compose reports healthy brokers and the bridge confirms its MQTT subscription](docs/images/01-brokers.png)

We ran the simulator in continuous mode with a two-second interval. Every message contains a vehicle ID, a UTC timestamp, latitude, longitude and speed. Comparing consecutive rows for V003 shows that its timestamp advances while its coordinates stay the same.

![Successive GPS readings for all four vehicles, with V003 stationary](docs/images/02-gps-simulation.png)

The bridge uses the vehicle ID as the Kafka key and preserves the original JSON as the value. In the consumer output below, offsets 12 through 19 contain two groups of four readings. The first record matches V001’s speed of 65 km/h in the simulator.

![Kafka consumer output showing the vehicle keys and matching GPS messages at offsets 12 through 19](docs/images/03-kafka-messages.png)

### Checking what reaches Kafka

For a repeatable test, we sent malformed JSON and a reading with a speed of −1 km/h, followed by the four fixed vehicle readings. The bridge rejected both invalid inputs. It accepted V002’s 95 km/h reading because a vehicle can travel that fast. Spark checks the fleet’s speed limit after the reading reaches storage.

The check compared the four Kafka messages byte for byte with the simulator output and verified every vehicle key. The `PASS` line confirms that all four arrived unchanged and neither invalid message reached Kafka.

![The delivery check passes with four matching records at offsets 52 through 55](docs/images/04-end-to-end.png)

## 2. Storing and checking the GPS history

**Noureddine Ogad**

One position per vehicle was enough to test message delivery. To estimate distance or detect a boundary crossing, we needed successive observations. We added five readings to the original four, bringing the integration dataset to **nine readings**.

The MinIO bucket named `fleet` holds three layers. Keeping the original observations lets us repeat a calculation or investigate an unexpected result without running the simulator again.

![MinIO object browser showing the bronze, gold and silver folders in the fleet bucket](docs/images/05-minio-lakehouse.webp)

| Layer | What it contains | How we use it |
| --- | --- | --- |
| Bronze | Original GPS fields in JSON Lines files, grouped by UTC date | Replay a day’s input and trace a message back to its Kafka topic, partition and offset. |
| Silver | Validated positions in Apache Hudi | Keep one event per vehicle and timestamp after checking coordinates, speed and time. |
| Gold | Daily Hudi tables for vehicles and the fleet | Store speed statistics and the estimated distance travelled by each vehicle. |

### What happens when a reading arrives twice?

The connector uses the Kafka topic, partition and offset in the object name. It saves the records in MinIO before telling Kafka which offsets it has processed. Reading the same offset again leads to the same object in Bronze. When the same GPS observation arrives at two different offsets, Spark removes the exact duplicate before writing to Silver.

Two different positions for the same vehicle at the same instant require a different response. Spark stops the batch before writing to Silver so that an arbitrary choice cannot change the route.

In a separate data quality test, we supplied ten records. Spark rejected seven invalid records and removed one exact duplicate, leaving two clean observations. The nine readings in the integration dataset all passed validation.

### Estimating distance

For each vehicle, Spark orders the positions by time and uses the Haversine formula to estimate the distance between consecutive coordinates. It adds those segments for the day. Two identical positions give a distance of zero. With only one position, the distance is unknown.

## 3. Detecting incidents with Spark

**Oualid Ouarrach**

Spark checks speed and location separately. We tested these checks on incoming Kafka messages with Spark Structured Streaming. For the daily report, Spark reads the day’s Silver history so it can compare each position with the previous one.

### Why nine readings produced two alerts

**V002 exceeded the speed limit once.** We set the demonstration threshold to 80 km/h. The reading of 95 km/h triggered an alert at 01:30 UTC. The next reading was exactly 80 km/h, so it did not trigger another alert.

**V004 left the area once.** We defined a rectangular boundary, or geofence, around Agadir using latitude and longitude limits. V004 started outside, moved inside and then went back outside. The first point tells us where the vehicle was. Without an earlier position, we cannot say when it left. Only the last pair of positions establishes an exit.

The daily table below shows two outside readings and one exit for V004. The incident list shows that exit at 01:33 UTC and the earlier speeding alert for V002.

![Daily vehicle statistics and the two exported incidents, a zone exit for V004 and speeding for V002](docs/images/08-daily-stats-incidents.webp)

### Identifying possible stops

We selected the three readings with speeds between 0 and 1 km/h. Using Spark MLlib, we ran KMeans on their coordinates with two groups. The circles mark the centres of those groups. One contains a single reading and the other contains two.

![Two KMeans centres near Agadir and the number of low-speed observations in each group](docs/images/09-kmeans-clusters.webp)

A vehicle waiting at a traffic light can also report zero speed. To distinguish a brief pause from a longer stop, we would need to measure how long the vehicle stayed near the same point.

## 4. Running the daily workflow and displaying the results

**Hamid Zemrour**

The Airflow workflow `lakehouse_refresh` runs five tasks in order. Each task waits for the previous one to finish successfully.

| Task | What it does |
| --- | --- |
| `kafka_to_bronze` | Saves new Kafka records in MinIO. |
| `bronze_to_silver` | Validates the readings, removes duplicates and updates the position history. |
| `gold_statistics` | Calculates daily statistics for each vehicle and the fleet. |
| `gold_distance` | Adds the GPS segments for each vehicle. |
| `dashboard_exports` | Checks that the position counts agree and writes the JSON files for Streamlit. |

All five tasks finished successfully in the local Airflow test. The first task found no new messages because the connector had already consumed the nine readings. The remaining tasks used the existing data to rebuild the report.

![Airflow task log with all five tasks in the success state](docs/images/10-airflow-success.webp)

### Reading the dashboard

Streamlit checks the exported files every 30 seconds. The figures change when a new batch is available. The last processing time above the indicators tells the reader how recent the results are.

The dashboard shows four vehicles, an estimated 1.78 km and one speeding observation. The speed indicator counts only speeding, so the zone exit appears separately in the incident list.

![Streamlit fleet overview showing four vehicles, 1.78 km and one speeding observation](docs/images/06-dashboard.webp)

The map shows the latest position of each vehicle. The table underneath makes nearby vehicles easier to identify. V002 is now at 80 km/h, while V004 is the only vehicle outside the area. The daily CSV report includes each vehicle’s peak speed and incident counts.

![Last known vehicle positions near Agadir, with V002 at 80 km/h and V004 outside the area](docs/images/07-vehicle-positions.webp)

## What the integration test showed

On 18 December 2026, we ran the integrated pipeline using simulated readings dated 9 December 2026. The distances below come from the nine observations in the daily report.

| Vehicle | GPS readings | Estimated distance | Alert |
| --- | ---: | ---: | --- |
| V001 | 2 | 0.222 km | None |
| V002 | 2 | 0.111 km | Speeding |
| V003 | 2 | 0.000 km | None |
| V004 | 3 | 1.446 km | Zone exit |
| **Fleet** | **9** | **1.779 km** | **2 alerts** |

The dashboard rounds 1.779 km to 1.78 km. The estimate follows the recorded GPS points and can miss bends in the road between observations.

The test showed why a fleet report needs both the last known position and the trip history. V002’s last speed was within the limit, yet its earlier speeding alert remained visible. For V004, the history let us count one boundary crossing even though two readings were outside.

We tested the integrated workflow locally with `airflow dags test`. A longer trial with real journeys would let us check the daily scheduler over several days, compare the GPS estimates with recorded road distances and measure the delay between a reading and its appearance on the dashboard.

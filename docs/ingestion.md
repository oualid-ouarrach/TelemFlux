# GPS ingestion demo

Run the following PowerShell commands from the repository root with Docker Desktop running.

## First-time setup

```powershell
python -m venv .venv
.\.venv\Scripts\python -m pip install -r ingestion/requirements.txt
docker compose pull
.\.venv\Scripts\python -m unittest -v ingestion.test_ingestion
```

## Live demonstration

In terminal 1, start the brokers, wait for the topic setup to finish, then start the bridge.

```powershell
docker compose up -d
docker compose wait kafka-init
.\.venv\Scripts\python -m ingestion.bridge
```

![Docker Compose status and the bridge subscription log](images/01-brokers.png)

*Kafka and Mosquitto are healthy, and the bridge has subscribed to `telemflux/gps`.*

Wait for `Subscribed to telemflux/gps`. In terminal 2, run the finite demonstration.

```powershell
.\.venv\Scripts\python -m ingestion.check_demo
```

The check sends two invalid MQTT messages and runs the simulator in demo mode. The bridge logs two rejections. The check reads only new Kafka offsets and compares all four keys and payloads with the simulator output. Run it while other publishers are idle.

| Vehicle | Speed (km/h) | Expected Spark behavior |
|---|---:|---|
| V001 | 65 | Inside the zone |
| V002 | 95 | Speeding |
| V003 | 0 | Stopped inside the zone |
| V004 | 50 | Outside the zone |

![End-to-end test output for Kafka offsets 52 through 55](images/04-end-to-end.png)

*The check passed. All four demo readings matched, and neither invalid message reached Kafka.*

To publish the four fixed readings alone, or switch to current UTC timestamps and moving vehicles, run either command in terminal 2.

```powershell
.\.venv\Scripts\python -m ingestion.simulator --demo
.\.venv\Scripts\python -m ingestion.simulator --interval 2
```

![Continuous GPS readings for vehicles V001 through V004](images/02-gps-simulation.png)

*The three moving vehicles change longitude every two seconds. V003 stays at the same coordinates with a speed of 0 km/h.*

To watch records as they arrive, start this consumer in another terminal before publishing.

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic positions --property print.key=true
```

![Kafka console output showing vehicle keys and JSON payloads](images/03-kafka-messages.png)

*Kafka received two batches on `positions` at offsets 12 through 19. Each record carries its vehicle ID as the key.*

Use Ctrl+C to stop the continuous simulator, consumer and bridge. Run `docker compose down` to stop the brokers. Kafka data persists in a named volume.

## Configuration and Spark handoff

| Setting | Default | Used by |
|---|---|---|
| `MQTT_HOST` | `127.0.0.1` | Python MQTT clients |
| `MQTT_PORT` | `1883` | Python clients and published Mosquitto port |
| `MQTT_TOPIC` | `telemflux/gps` | Python MQTT clients |
| `KAFKA_PORT` | `9092` | Published Kafka port and external advertised listener |
| `KAFKA_BOOTSTRAP_SERVERS` | `127.0.0.1:9092` | Python Kafka clients |
| `KAFKA_TOPIC` | `positions` | Bridge, check and topic setup |

Set overrides in each relevant PowerShell terminal, e.g. `$env:MQTT_PORT = "1884"`. When changing the published Kafka port, also set `KAFKA_BOOTSTRAP_SERVERS` to the matching IPv4 loopback address. The host ports bind to loopback for this local plaintext demo. Containers on the Compose network can reach `mosquitto:1883` and `kafka:29092`.

Each Kafka key is the UTF-8 vehicle ID. The value is the original UTF-8 MQTT JSON object in the [GPS format](data-format.md). For Spark, use the Kafka connector matching the Spark and Scala versions, subscribe to `positions`, and pass the string value to the processing branch's existing function:

```python
raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:29092")
       .option("subscribe", "positions")
       .load()
       .selectExpr("CAST(value AS STRING) AS value"))
events = process_stream(raw)
```

Use `127.0.0.1:9092` for Spark on Windows. Start the streaming query before publishing to see new readings, or set `startingOffsets` to `earliest` for a new query that should include prior demos. Run one bridge per MQTT topic. It waits for Kafka acknowledgement before completing MQTT QoS 1 delivery. Retries after interruption can produce duplicates.

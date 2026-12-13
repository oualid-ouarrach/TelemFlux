"""Check a running bridge against the finite demo on an otherwise idle topic."""

import json
import os
import subprocess
import sys
from itertools import islice

from kafka import KafkaConsumer, TopicPartition
from paho.mqtt import publish

from ingestion.simulator import demo_messages


def main():
    topic = os.getenv("KAFKA_TOPIC", "positions")
    consumer = KafkaConsumer(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
        group_id=None,
        enable_auto_commit=False,
        consumer_timeout_ms=5000,
    )
    partition = TopicPartition(topic, 0)
    try:
        start = consumer.end_offsets([partition])[partition]
        consumer.assign([partition])
        consumer.seek(partition, start)
        mqtt_topic = os.getenv("MQTT_TOPIC", "telemflux/gps")
        negative_speed = json.dumps({**demo_messages()[0], "speed": -1})
        publish.multiple(
            [(mqtt_topic, b"not json", 1, False), (mqtt_topic, negative_speed, 1, False)],
            hostname=os.getenv("MQTT_HOST", "127.0.0.1"),
            port=int(os.getenv("MQTT_PORT", "1883")),
        )
        demo = subprocess.run(
            [sys.executable, "-m", "ingestion.simulator", "--demo"],
            check=True, stdout=subprocess.PIPE, timeout=60,
        )
        expected = demo.stdout.splitlines()
        records = list(islice(consumer, 5))
        if len(expected) != 4 or [record.value for record in records] != expected:
            raise SystemExit(f"FAIL: expected four matching demo payloads, received {len(records)} records")
        for record in records:
            vehicle = json.loads(record.value)["vehicle_id"]
            if record.key != vehicle.encode("utf-8"):
                raise SystemExit(f"FAIL: incorrect Kafka key at offset {record.offset}")
            print(f"{topic}[0] offset {record.offset}: {record.value.decode('utf-8')}")
        print("PASS: four matching keyed readings; neither invalid input reached Kafka.")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()

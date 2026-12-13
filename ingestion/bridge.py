import json
import logging
import os
import re
import sys
from datetime import datetime

import paho.mqtt.client as mqtt
from kafka import KafkaProducer
from kafka.errors import KafkaError


def reject_constant(token: str):
    raise ValueError(f"{token} is not a JSON number")


def validate_payload(payload: bytes) -> str:
    """Return the Kafka record key for a valid UTF-8 GPS message."""
    record = json.loads(payload.decode("utf-8"), parse_constant=reject_constant)
    if not isinstance(record, dict):
        raise ValueError("expected a JSON object")

    vehicle = record.get("vehicle_id")
    if not isinstance(vehicle, str) or not vehicle.strip():
        raise ValueError("vehicle_id must be a nonempty string")
    vehicle.encode("utf-8")  # Kafka keys must also be valid UTF-8.

    timestamp = record.get("timestamp")
    utc_pattern = r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,9})?(?:Z|\+00:00)"
    if not isinstance(timestamp, str) or not re.fullmatch(utc_pattern, timestamp):
        raise ValueError("timestamp must be an ISO 8601 UTC date and time")
    datetime.fromisoformat(timestamp)

    for field, lower, upper in (
        ("latitude", -90, 90),
        ("longitude", -180, 180),
        ("speed", 0, sys.float_info.max),
    ):
        value = record.get(field)
        if type(value) not in (int, float) or not lower <= value <= upper:
            raise ValueError(f"{field} must be a number in its allowed range")
    return vehicle


def run_bridge():
    mqtt_topic = os.getenv("MQTT_TOPIC", "telemflux/gps")
    kafka_topic = os.getenv("KAFKA_TOPIC", "positions")
    client = mqtt.Client(
        mqtt.CallbackAPIVersion.VERSION2,
        client_id=f"telemflux-bridge-{mqtt_topic}",
        clean_session=False,
    )

    def on_connect(client, userdata, flags, reason_code, properties):
        if reason_code.is_failure:
            raise RuntimeError(f"MQTT connection refused: {reason_code}")
        result, _ = client.subscribe(mqtt_topic, qos=1)
        if result != mqtt.MQTT_ERR_SUCCESS:
            raise RuntimeError(f"MQTT subscribe failed: {mqtt.error_string(result)}")

    def on_subscribe(client, userdata, mid, reason_codes, properties):
        if any(code.is_failure for code in reason_codes):
            raise RuntimeError(f"MQTT subscription refused: {reason_codes}")
        logging.info("Subscribed to %s; forwarding to Kafka topic %s", mqtt_topic, kafka_topic)

    def on_message(client, userdata, message):
        try:
            vehicle = validate_payload(message.payload)
        except (ValueError, RecursionError) as exc:
            logging.warning("Rejected telemetry: %s", exc)
            return

        # Paho acknowledges QoS 1 after this callback returns.
        result = producer.send(kafka_topic, key=vehicle.encode("utf-8"), value=message.payload)
        metadata = result.get(timeout=10)
        logging.info("Forwarded %s to %s[%s] offset %s",
                     vehicle, metadata.topic, metadata.partition, metadata.offset)

    client.on_connect = on_connect
    client.on_subscribe = on_subscribe
    client.on_message = on_message
    producer = KafkaProducer(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
        acks="all",
        max_block_ms=10000,
    )
    try:
        client.connect(os.getenv("MQTT_HOST", "127.0.0.1"), int(os.getenv("MQTT_PORT", "1883")))
        client.loop_forever()
    finally:
        client.disconnect()
        producer.close(timeout=5)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    logging.getLogger("kafka").setLevel(logging.WARNING)
    try:
        run_bridge()
    except KeyboardInterrupt:
        pass
    except (KafkaError, OSError, ValueError, RuntimeError) as exc:
        logging.error("Bridge stopped: %s", exc)
        sys.exit(1)

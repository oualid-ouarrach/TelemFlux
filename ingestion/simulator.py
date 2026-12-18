import argparse
import json
import math
import os
import sys
import time
from datetime import UTC, datetime

import paho.mqtt.client as mqtt


# Each vehicle travels east and back along a two-kilometre segment near Agadir.
VEHICLES = [
    # ID, starting latitude, starting longitude, speed in km/h
    ("V001", 30.4278, -9.5981, 65.0),
    ("V002", 30.4400, -9.5800, 95.0),
    ("V003", 30.4200, -9.5900, 0.0),
    ("V004", 30.5100, -9.5900, 50.0),
]


def live_messages(elapsed_seconds, timestamp):
    messages = []
    for vehicle_id, latitude, start_longitude, speed in VEHICLES:
        distance_km = speed * elapsed_seconds / 3600
        leg_km = 2.0
        progress = distance_km % (2 * leg_km)
        east_km = min(progress, 2 * leg_km - progress)
        km_per_longitude_degree = 111.32 * math.cos(math.radians(latitude))
        longitude = start_longitude + east_km / km_per_longitude_degree
        messages.append({
            "vehicle_id": vehicle_id,
            "timestamp": timestamp,
            "latitude": latitude,
            "longitude": round(longitude, 6),
            "speed": speed,
        })
    return messages


def demo_messages():
    return live_messages(0, "2026-12-09T01:30:00Z")


def main():
    parser = argparse.ArgumentParser(description="Publish simulated Agadir GPS readings.")
    parser.add_argument("--demo", action="store_true", help="publish four fixed readings and exit")
    parser.add_argument("--interval", type=float, default=1.0, help="seconds between live batches")
    parser.add_argument("--mqtt-host", default=os.getenv("MQTT_HOST", "127.0.0.1"))
    parser.add_argument("--mqtt-port", type=int, default=os.getenv("MQTT_PORT", "1883"))
    parser.add_argument("--mqtt-topic", default=os.getenv("MQTT_TOPIC", "telemflux/gps"))
    args = parser.parse_args()
    if not math.isfinite(args.interval) or args.interval <= 0:
        parser.error("--interval must be a finite positive number")
    if not 1 <= args.mqtt_port <= 65535:
        parser.error("--mqtt-port must be between 1 and 65535")

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    try:
        client.connect(args.mqtt_host, args.mqtt_port)
        client.loop_start()
        started = time.monotonic()
        while True:
            if args.demo:
                messages = demo_messages()
            else:
                timestamp = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
                messages = live_messages(time.monotonic() - started, timestamp)

            for message in messages:
                payload = json.dumps(message, allow_nan=False)
                delivery = client.publish(args.mqtt_topic, payload, qos=1)
                delivery.wait_for_publish(timeout=10)
                if not delivery.is_published():
                    raise TimeoutError("MQTT broker did not acknowledge the reading")
                print(payload, flush=True)
            if args.demo:
                break
            time.sleep(args.interval)
    except KeyboardInterrupt:
        pass
    except (OSError, RuntimeError, ValueError) as exc:
        print(f"Simulator error: {exc}", file=sys.stderr)
        return 1
    finally:
        client.disconnect()
        client.loop_stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())

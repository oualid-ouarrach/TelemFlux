import argparse
import json
import time
from datetime import datetime, timezone

import boto3
from botocore.config import Config
from kafka import KafkaConsumer


def store_record(s3, record):
    payload = json.loads(record.value.decode("utf-8"))
    timestamp = datetime.fromisoformat(payload["timestamp"])

    if timestamp.tzinfo is None:
        raise ValueError("GPS timestamp must include a timezone")

    day = timestamp.astimezone(timezone.utc).date().isoformat()

    key = (
        f"bronze/positions/date={day}/"
        f"batch_{record.topic}_{record.partition}_{record.offset}.jsonl"
    )

    body = (
        json.dumps(payload, ensure_ascii=False, allow_nan=False) + "\n"
    ).encode("utf-8")

    s3.put_object(
        Bucket="fleet",
        Key=key,
        Body=body,
        ContentType="application/x-ndjson"
    )

    return key


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--topic", default="positions")
    parser.add_argument("--bootstrap-servers", default="127.0.0.1:9092")
    parser.add_argument("--idle-timeout", type=int, default=15)
    parser.add_argument("--s3-endpoint", default="http://127.0.0.1:19000")
    args = parser.parse_args()

    s3 = boto3.client(
        "s3",
        endpoint_url=args.s3_endpoint,
        region_name="us-east-1",
        config=Config(s3={"addressing_style": "path"})
    )

    s3.head_bucket(Bucket="fleet")

    consumer = KafkaConsumer(
        args.topic,
        bootstrap_servers=args.bootstrap_servers,
        group_id=f"telemflux-bronze-{args.topic}",
        auto_offset_reset="earliest",
        enable_auto_commit=False
    )

    count = 0
    last_message = time.monotonic()

    try:
        while time.monotonic() - last_message < args.idle_timeout:
            batches = consumer.poll(timeout_ms=1000, max_records=100)

            if not batches:
                continue

            for records in batches.values():
                for record in records:
                    key = store_record(s3, record)
                    count += 1
                    print(f"Stored: {key}")

            consumer.commit()
            last_message = time.monotonic()

        print(f"Bronze records stored: {count}")

    finally:
        consumer.close()


if __name__ == "__main__":
    main()

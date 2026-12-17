import json
import os

import boto3
from botocore.config import Config

s3 = boto3.client(
    "s3",
    endpoint_url="http://127.0.0.1:19000",
    aws_access_key_id=os.environ["MINIO_ROOT_USER"],
    aws_secret_access_key=os.environ["MINIO_ROOT_PASSWORD"],
    config=Config(s3={"addressing_style": "path"}),
)

base = {"vehicle_id": "TEST001", "timestamp": "2026-12-09T01:30:00Z",
        "latitude": 30.4278, "longitude": -9.5981, "speed": 65.0}
records = [
    base,
    dict(base),  # Exact duplicate
    dict(base, vehicle_id="TEST002", speed=0.0),  # Valid stopped vehicle
    dict(base, vehicle_id="BAD001", speed=-20.0),
    dict(base, vehicle_id="BAD002", latitude=120.0),
    dict(base, vehicle_id="BAD003", longitude=-200.0),
    dict(base, vehicle_id=None),
    dict(base, vehicle_id="BAD005", timestamp="not-a-timestamp"),
    dict(base, vehicle_id="BAD006", timestamp="2026-12-10T01:30:00Z"),
]
lines = [json.dumps(record) for record in records]
lines.append('{"vehicle_id": "BAD007", broken JSON}')
data = ("\n".join(lines) + "\n").encode("utf-8")
key = "tests/quality/bronze/date=2026-12-09/fixture.jsonl"
s3.put_object(Bucket="fleet", Key=key, Body=data,
              ContentType="application/x-ndjson")
print("Test fixture uploaded: fleet/" + key)
print("Raw records: 10 | Invalid: 7 | Exact duplicates: 1 | Unique valid: 2")

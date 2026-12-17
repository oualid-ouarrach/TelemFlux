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

# Same event key as TEST001 in the quality test; correct its speed.
records = [
    {"vehicle_id": "TEST001", "timestamp": "2026-12-09T01:30:00Z",
     "latitude": 30.4278, "longitude": -9.5981, "speed": 75.0},
    # A new observation from the same vehicle must be inserted separately.
    {"vehicle_id": "TEST001", "timestamp": "2026-12-09T01:35:00Z",
     "latitude": 30.4300, "longitude": -9.5950, "speed": 80.0},
]

key = "tests/quality/bronze/date=2026-12-09/upsert_fixture.jsonl"
body = ("\n".join(json.dumps(record) for record in records) + "\n").encode("utf-8")
s3.put_object(Bucket="fleet", Key=key, Body=body,
              ContentType="application/x-ndjson")
print("Upsert fixture uploaded: fleet/" + key)
print("Input: 2 events (1 correction, 1 new observation)")
print("Expected Silver snapshot: 3 events; TEST002 remains unchanged.")

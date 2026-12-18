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

# Two conflicting versions of an existing event, plus one unrelated new event.
records = [
    {"vehicle_id": "TEST001", "timestamp": "2026-12-09T01:30:00Z",
     "latitude": 30.4278, "longitude": -9.5981, "speed": 90.0},
    {"vehicle_id": "TEST001", "timestamp": "2026-12-09T01:30:00Z",
     "latitude": 30.4278, "longitude": -9.5981, "speed": 110.0},
    {"vehicle_id": "TEST003", "timestamp": "2026-12-09T01:40:00Z",
     "latitude": 30.4400, "longitude": -9.5800, "speed": 45.0},
]
key = "tests/quality/bronze/date=2026-12-09/conflict_fixture.jsonl"
body = ("\n".join(json.dumps(record) for record in records) + "\n").encode("utf-8")
s3.put_object(Bucket="fleet", Key=key, Body=body,
              ContentType="application/x-ndjson")
print("Conflict fixture uploaded: fleet/" + key)
print("Input: 3 records; 1 conflicting event key.")
print("Expected: entire batch rejected, Silver snapshot unchanged.")

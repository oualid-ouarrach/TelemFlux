import os
import json
import uuid
import boto3
from botocore.config import Config

# 1. Connect to MinIO
s3 = boto3.client(
    "s3",
    endpoint_url="http://127.0.0.1:19000",
    aws_access_key_id=os.environ["MINIO_ROOT_USER"],
    aws_secret_access_key=os.environ["MINIO_ROOT_PASSWORD"],
    config=Config(s3={"addressing_style": "path"})
)

# 2. Simulate four vehicle positions
records = [
    {"vehicle_id": "V001", "timestamp": "2026-12-09T01:30:00Z",
     "latitude": 30.4278, "longitude": -9.5981, "speed": 65.0},

    {"vehicle_id": "V002", "timestamp": "2026-12-09T01:30:00Z",
     "latitude": 30.4400, "longitude": -9.5800, "speed": 95.0},

    {"vehicle_id": "V003", "timestamp": "2026-12-09T01:30:00Z",
     "latitude": 30.4200, "longitude": -9.5900, "speed": 0.0},

    {"vehicle_id": "V004", "timestamp": "2026-12-09T01:30:00Z",
     "latitude": 30.5100, "longitude": -9.5900, "speed": 50.0}
]

# 3. Convert records into JSONL format
jsonl = "\n".join(json.dumps(record) for record in records) + "\n"

# 4. Generate a unique batch filename
key = f"bronze/positions/date=2026-12-09/batch_{uuid.uuid4().hex}.jsonl"

# 5. Upload the entire batch
s3.put_object(
    Bucket="fleet",
    Key=key,
    Body=jsonl.encode("utf-8"),
    ContentType="application/x-ndjson"
)

print("Batch uploaded successfully!")
print("Number of GPS records:", len(records))
print("Storage path: fleet/" + key)

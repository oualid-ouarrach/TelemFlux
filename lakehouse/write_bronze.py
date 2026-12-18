import os
import json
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

# 2. Simulate a GPS message
gps = {
    "vehicle_id": "V002",
    "timestamp": "2026-12-09T01:30:00Z",
    "latitude": 30.4400,
    "longitude": -9.5800,
    "speed": 95.0
}

# 3. Convert the message to JSON bytes
data = json.dumps(gps).encode("utf-8")

# 4. Upload directly to Bronze
s3.put_object(
    Bucket="fleet",
    Key="bronze/gps_v002.json",
    Body=data,
    ContentType="application/json"
)

print("GPS message uploaded successfully!")
print("Location: fleet/bronze/gps_v002.json")

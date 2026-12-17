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

bucket = "fleet"
prefix = "bronze/positions/date=2026-12-09/"

# 2. Find JSONL batches in Bronze
paginator = s3.get_paginator("list_objects_v2")

total_records = 0
total_batches = 0

for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
    for obj in page.get("Contents", []):
        key = obj["Key"]

        if not key.endswith(".jsonl"):
            continue

        # 3. Download the batch
        response = s3.get_object(Bucket=bucket, Key=key)
        content = response["Body"].read().decode("utf-8")

        total_batches += 1
        print("\nReading batch:", key)

        # 4. Read each GPS record
        for line in content.splitlines():
            if not line.strip():
                continue

            gps = json.loads(line)

            print(
                f"Vehicle: {gps['vehicle_id']} | "
                f"Speed: {gps['speed']} km/h"
            )
            total_records += 1

print("\nTotal batches:", total_batches)
print("Total GPS records:", total_records)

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

# 2. Identify the stored GPS file
bucket = "fleet"
key = "bronze/gps_v001.json"

# 3. Download and read the object
response = s3.get_object(Bucket=bucket, Key=key)
raw_data = response["Body"].read()

# 4. Convert JSON into a Python dictionary
gps = json.loads(raw_data.decode("utf-8"))

# 5. Display the result
print("Connected to MinIO successfully!")
print("Bucket:", bucket)
print("Object:", key)
print("\nGPS data:")
print(json.dumps(gps, indent=2, ensure_ascii=False))

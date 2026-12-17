from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType
)

gps_schema = StructType([
    StructField("vehicle_id", StringType(), False),
    StructField("timestamp", StringType(), False),
    StructField("latitude", DoubleType(), False),
    StructField("longitude", DoubleType(), False),
    StructField("speed", DoubleType(), False)
])

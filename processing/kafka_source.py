def read_kafka_stream(
    spark,
    bootstrap_servers="kafka:29092",
    topic="positions",
    starting_offsets="latest"
):
    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
        .load()
        .selectExpr("CAST(value AS STRING) AS value")
    )

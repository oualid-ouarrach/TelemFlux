"""Daily observed GPS segment distance; independent Gold Hudi table."""
import argparse
from datetime import date
from uuid import uuid4

from pyspark.sql import SparkSession, Window, functions as F
from persist_gold import persist_and_verify

SILVER = 's3a://fleet/silver/positions'
GOLD = 's3a://fleet/gold/vehicle_distance_daily'
DAY = '2026-12-09'
RADIUS_KM = 6371.0088


def calculate(events, day):
    events = events.filter(F.col('date') == day).select(
        'date', 'vehicle_id', 'timestamp', 'latitude', 'longitude')
    if not events.take(1):
        raise RuntimeError(f'No GPS observations for {day}')
    if events.groupBy('vehicle_id', 'timestamp').count().filter('count > 1').take(1):
        raise RuntimeError('Duplicate event keys in Silver')
    valid = (F.col('vehicle_id').isNotNull() & F.col('timestamp').isNotNull() &
             F.col('latitude').between(-90.0, 90.0) &
             F.col('longitude').between(-180.0, 180.0))
    if events.filter(~F.coalesce(valid, F.lit(False))).take(1):
        raise RuntimeError('Invalid coordinates or keys in Silver')
    w = Window.partitionBy('date', 'vehicle_id').orderBy('timestamp')
    e = (events.withColumn('prev_lat', F.lag('latitude').over(w))
         .withColumn('prev_lon', F.lag('longitude').over(w)))
    lat1, lat2 = F.radians('prev_lat'), F.radians('latitude')
    dlat = lat2 - lat1
    dlon = F.radians('longitude') - F.radians('prev_lon')
    a = F.pow(F.sin(dlat / 2), 2) + F.cos(lat1) * F.cos(lat2) * F.pow(F.sin(dlon / 2), 2)
    clamped = F.least(F.lit(1.0), F.greatest(F.lit(0.0), a))
    # Spark least/greatest skip nulls, so explicitly exclude first observations.
    e = e.withColumn('segment_km', F.when(F.col('prev_lat').isNotNull(),
                         2 * RADIUS_KM * F.asin(F.sqrt(clamped))))
    return (e.groupBy('date', 'vehicle_id').agg(
        F.count('*').alias('gps_records'),
        F.count('segment_km').alias('distance_segments'),
        F.round(F.sum('segment_km'), 3).alias('observed_distance_km'))
        .withColumn('distance_status', F.when(F.col('distance_segments') == 0,
                    'INSUFFICIENT_OBSERVATIONS').otherwise('ESTIMATED')))


def run(spark, day, silver, gold):
    result = calculate(spark.read.format('hudi').load(silver), day).cache()
    try:
        result.orderBy('vehicle_id').show(truncate=False)
        persist_and_verify(spark, result, gold, 'vehicle_distance_daily', 'vehicle_id', day)
    finally:
        result.unpersist()


def test(spark):
    root = f's3a://fleet/tests/distance/run_{uuid4().hex}'
    silver, gold = root + '/silver', root + '/gold/vehicle_distance_daily'
    print('Isolated test root:', root)
    data = [
        ('TEST001', DAY+'T01:10:00Z', 0., 0.02),
        ('TEST001', DAY+'T01:00:00Z', 0., 0.),
        ('TEST001', DAY+'T01:05:00Z', 0., 0.01),
        ('TEST002', DAY+'T01:00:00Z', 30., -9.),
        ('TEST002', DAY+'T01:05:00Z', 30., -9.),
        ('TEST003', DAY+'T01:00:00Z', 30., -9.),
        ('TEST001', '2026-12-10T01:00:00Z', 0., 1.),
        ('TEST004', DAY+'T01:00:00Z', 0., 179.99),
        ('TEST004', DAY+'T01:05:00Z', 0., -179.99),
    ]
    frame = (spark.createDataFrame(data, 'vehicle_id string, ts string, latitude double, longitude double')
             .withColumn('timestamp', F.to_timestamp('ts'))
             .withColumn('date', F.date_format('timestamp','yyyy-MM-dd'))
             .withColumn('speed', F.lit(0.0))
             .withColumn('event_id', F.sha2(F.to_json(F.struct(F.col('vehicle_id'),
                     F.unix_micros('timestamp').alias('timestamp_us'))), 256)).drop('ts'))
    opts = {'hoodie.table.name':'gps_positions', 'hoodie.datasource.write.table.type':'COPY_ON_WRITE',
            'hoodie.datasource.write.operation':'upsert','hoodie.datasource.write.recordkey.field':'event_id',
            'hoodie.datasource.write.partitionpath.field':'date',
            'hoodie.datasource.write.keygenerator.class':'org.apache.hudi.keygen.SimpleKeyGenerator',
            'hoodie.datasource.write.hive_style_partitioning':'true',
            'hoodie.write.record.merge.mode':'COMMIT_TIME_ORDERING',
            'hoodie.insert.shuffle.parallelism':'2','hoodie.upsert.shuffle.parallelism':'2'}
    frame.write.format('hudi').options(**opts).mode('append').save(silver)
    expected = {'TEST001':(3,2,2.224,'ESTIMATED'), 'TEST002':(2,1,0.0,'ESTIMATED'),
                'TEST003':(1,0,None,'INSUFFICIENT_OBSERVATIONS'), 'TEST004':(2,1,2.224,'ESTIMATED')}
    for attempt in (1,2):
        run(spark, DAY, silver, gold)
        rows = spark.read.format('hudi').load(gold).filter(F.col('date') == DAY).collect()
        actual = {r.vehicle_id:(r.gps_records,r.distance_segments,r.observed_distance_km,r.distance_status) for r in rows}
        if len(rows) != len(expected) or actual != expected:
            raise RuntimeError(f'Distance test FAILED: {actual!r} != {expected!r}')
        print(f'Distance verification run {attempt}: PASSED')
    print('Chronological ordering, stationary coordinates, single observation, UTC date isolation, antimeridian and identical replay: PASSED')
    print('Main tables untouched. Test data retained at:', root)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--date', default=DAY)
    parser.add_argument('--test', action='store_true', help='Use only a fresh isolated test root')
    args = parser.parse_args()
    day = date.fromisoformat(args.date).isoformat()
    spark = (SparkSession.builder.appName('TelemFlux-Gold-Distance')
             .config('spark.hadoop.fs.s3a.endpoint','http://telemflux-minio:9000')
             .config('spark.hadoop.fs.s3a.path.style.access','true')
             .config('spark.hadoop.fs.s3a.connection.ssl.enabled','false')
             .config('spark.hadoop.fs.s3a.aws.credentials.provider','com.amazonaws.auth.EnvironmentVariableCredentialsProvider')
             .config('spark.sql.session.timeZone','UTC')
             .config('spark.sql.shuffle.partitions','4').getOrCreate())
    try:
        spark.sparkContext.setLogLevel('WARN')
        if args.test:
            test(spark)
        else:
            run(spark, day, SILVER, GOLD)
    finally:
        spark.stop()


if __name__ == '__main__':
    main()

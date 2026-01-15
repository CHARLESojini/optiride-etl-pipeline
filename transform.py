from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp, monotonically_increasing_id, date_trunc
from pyspark.sql import Row
import json, os, yaml
from logger import get_logger

logger = get_logger('Transfrom')

def transform():
    with open("./config.yaml", 'r') as f:
        config = yaml.safe_load(f)

    raw_dir = config['storage']['raw']
    processed_dir = config['storage']['processed']

    logger.info("Initializing processed staging area")
    os.makedirs(processed_dir, exist_ok=True)

    logger.info("Spark initialization......")
    spark = SparkSession.builder.appName("Optiride").config("spark.hadoop.io.native.lib.available", "false").getOrCreate()

    with open(os.path.join(raw_dir, "bike_raw.json"), 'r') as f:
        bike_data = json.load(f)
    
    with open(os.path.join(raw_dir, "weather_raw.json"), 'r') as f:
        weather_data = json.load(f)

    stations = bike_data['network']['stations']
    station_data = []
    for station in stations:
        station_id = station.get('id')
        station_name = station.get('name')
        latitude = station.get('latitude')
        longitude = station.get('longitude')
        address = station_name
        timestamp = station.get('timestamp')
        free_bikes = station.get('free_bikes')
        has_bikes = station.get('extra', {}).get('has_ebikes')
        slots = station.get('extra', {}).get('slots')

        data = {
            'station_id': station_id,
            'station_name': station_name,
            'latitude': latitude,
            'longitude': longitude,
            'address': address,
            'timestamp': timestamp,
            'free_bikes': free_bikes,
            'has_bikes': has_bikes,
            'slots': slots
        }
        station_data.append(data)
    df_bikes = spark.createDataFrame(station_data)

    df_dim_station = df_bikes.select(
        col('station_id'),
        col('station_name'),
        col('latitude'),
        col('longitude'),
        col('address'),
        col('has_bikes'),
        col('slots')
    ).dropDuplicates(['station_id'])

    timestamp_format = "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX'Z'"

    # FIX: Truncate bike timestamps to the hour to match weather timestamps
    df_fact_bikes = df_bikes.select(
        col('station_id'),
        to_timestamp(col('timestamp'), timestamp_format).alias('original_timestamp'),
        col('free_bikes'),
        col('slots'),
        col('has_bikes')
    ).withColumn('timestamp', date_trunc('hour', col('original_timestamp'))).select(
        'station_id',
        'timestamp',
        'free_bikes',
        'slots',
        'has_bikes'
    )

    weather_timestamp_format = "yyyy-MM-dd'T'HH:mm"

    hourly = weather_data['hourly']
    df_weather = spark.createDataFrame(
        zip(
            hourly['time'],
            hourly['temperature_2m'],
            hourly['precipitation'],
            hourly['wind_speed_10m'],
            hourly['cloudcover'],
            hourly['relativehumidity_2m']
        ),
        schema=['time', 'temperature', 'precipitation', 'wind_speed', 'cloud_cover', 'humidity']
    ).withColumn('timestamp', to_timestamp('time', weather_timestamp_format))

    df_dim_weather = df_weather.withColumn('weather_id', monotonically_increasing_id()).select(
        'weather_id',
        'timestamp',
        'temperature',
        'precipitation',
        'wind_speed',
        'cloud_cover',
        'humidity'

    )

    # Join on hourly timestamps - should now match!
    df_fact = df_fact_bikes.join(
        df_dim_weather,
        on='timestamp',
        how='left'
    ).select(
        'station_id', 'timestamp', 'free_bikes', 'slots', 'has_bikes', 'weather_id'
    )

    # Log join success
    null_weather_count = df_fact.filter(col('weather_id').isNull()).count()
    logger.info(f"Fact table rows: {df_fact.count()}")
    logger.info(f"Rows with NULL weather_id: {null_weather_count}")

    logger.info("Saving files as Parquets")
    df_dim_station.write.mode('overwrite').parquet(os.path.join(processed_dir, 'dim_station'))
    df_dim_weather.write.mode('overwrite').parquet(os.path.join(processed_dir, 'dim_weather'))
    df_fact.write.mode('overwrite').parquet(os.path.join(processed_dir, 'fact_bike_weather'))

    logger.info("Transformation phase completed moving to loading phase")

if __name__ == '__main__':
    transform()

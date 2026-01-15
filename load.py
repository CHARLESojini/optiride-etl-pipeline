import os
import yaml
import psycopg2
from pyspark.sql import SparkSession
from logger import get_logger

logger = get_logger('Load')



# STEP 1: CONFIGURATION

def get_config():
    """Read config from config.yaml"""
    with open("./config.yaml", 'r') as f:
        return yaml.safe_load(f)


# STEP 2: INITIALIZE SPARK


def get_spark():
    """
    Create Spark session with PostgreSQL JDBC driver.
    """
    spark = (
        SparkSession.builder
        .appName("Optiride-Load")
        .config("spark.jars", "/Users/chimaojini/Downloads/postgresql-42.6.0.jar")
        .config("spark.hadoop.io.native.lib.available", "false")
        .getOrCreate()
    )
    return spark



# STEP 3: CREATE TABLES (Using psycopg2)


def create_tables(config):
    """
    Create database tables if they don't exist.
    
    We use psycopg2 for DDL (CREATE TABLE) because:
    - Spark JDBC can only INSERT/UPDATE data
    - We need psycopg2 to create schemas and tables first
    """
    logger.info("Creating database tables...")
    
    db = config['database']
    conn = psycopg2.connect(
        host=db['host'],
        port=db['port'],
        dbname=db['dbname'],
        user=db['user'],
        password=db['password']
    )
    cursor = conn.cursor()
    
    # Create schema
    cursor.execute("CREATE SCHEMA IF NOT EXISTS optiride;")
    
    # DROP existing tables first to avoid conflicts
    logger.info("Dropping existing tables if they exist...")
    cursor.execute("DROP TABLE IF EXISTS optiride.fact_bike_weather CASCADE;")
    cursor.execute("DROP TABLE IF EXISTS optiride.dim_weather CASCADE;")
    cursor.execute("DROP TABLE IF EXISTS optiride.dim_station CASCADE;")
    
    # Table 1: dim_station
    cursor.execute("""
        CREATE TABLE optiride.dim_station (
            station_id VARCHAR(100) PRIMARY KEY,
            station_name VARCHAR(255),
            latitude DOUBLE PRECISION,
            longitude DOUBLE PRECISION,
            address VARCHAR(255),
            has_bikes BOOLEAN,
            slots INTEGER
        );
    """)
    logger.info("dim_station table created")
    
    # Table 2: dim_weather
    cursor.execute("""
        CREATE TABLE optiride.dim_weather (
            weather_id BIGINT PRIMARY KEY,
            timestamp TIMESTAMP,
            temperature DOUBLE PRECISION,
            precipitation DOUBLE PRECISION,
            wind_speed DOUBLE PRECISION,
            cloud_cover DOUBLE PRECISION,
            humidity DOUBLE PRECISION
        );
    """)
    logger.info("dim_weather table created")
    
    # Table 3: fact_bike_weather
    cursor.execute("""
        CREATE TABLE optiride.fact_bike_weather (
            id SERIAL PRIMARY KEY,
            station_id VARCHAR(100),
            timestamp TIMESTAMP,
            free_bikes INTEGER,
            slots INTEGER,
            has_bikes BOOLEAN,
            weather_id BIGINT,
            FOREIGN KEY (station_id) REFERENCES optiride.dim_station(station_id),
            FOREIGN KEY (weather_id) REFERENCES optiride.dim_weather(weather_id)
        );
    """)
    logger.info("fact_bike_weather table created")
    
    conn.commit()
    cursor.close()
    conn.close()


# STEP 4: LOAD DATA WITH SPARK


def get_jdbc_url(config):
    """Build JDBC connection URL"""
    db = config['database']
    return f"jdbc:postgresql://{db['host']}:{db['port']}/{db['dbname']}"


def get_jdbc_properties(config):
    """Get JDBC connection properties"""
    db = config['database']
    return {
        "user": db['user'],
        "password": db['password'],
        "driver": "org.postgresql.Driver"
    }


def load_table(spark, df, table_name, jdbc_url, jdbc_properties, mode="append"):
    """
    Load a DataFrame to PostgreSQL using Spark JDBC.
    
    Args:
        spark: SparkSession
        df: DataFrame to load
        table_name: Target table (e.g., "optiride.dim_station")
        jdbc_url: JDBC connection URL
        jdbc_properties: Connection properties (user, password, driver)
        mode: "append" (add to existing) - we use append since tables are freshly created
    """
    logger.info(f"Loading {table_name}...")
    
    # Count rows
    row_count = df.count()
    
    # Write to PostgreSQL using append mode since tables are empty
    df.write \
        .mode(mode) \
        .jdbc(url=jdbc_url, table=table_name, properties=jdbc_properties)
    
    logger.info(f"✓ Loaded {row_count} rows to {table_name}")



# STEP 5: MAIN FUNCTION


def load():

    logger.info("STARTING LOAD PHASE (PySpark)")

    
    # Get config
    config = get_config()
    processed_dir = config['storage']['processed']
    
    # Create tables first (this will drop and recreate)
    create_tables(config)
    
    # Initialize Spark
    logger.info("Initializing Spark...")
    spark = get_spark()
    logger.info("✓ Spark ready")
    
    # Get JDBC connection details
    jdbc_url = get_jdbc_url(config)
    jdbc_properties = get_jdbc_properties(config)
    
    # Read Parquet Files
    logger.info("Reading Parquet files...")
    
    df_station = spark.read.parquet(os.path.join(processed_dir, 'dim_station'))
    logger.info(f"  dim_station: {df_station.count()} rows")
    
    df_weather = spark.read.parquet(os.path.join(processed_dir, 'dim_weather'))
    logger.info(f"  dim_weather: {df_weather.count()} rows")
    
    df_fact = spark.read.parquet(os.path.join(processed_dir, 'fact_bike_weather'))
    logger.info(f"  fact_bike_weather: {df_fact.count()} rows")
    
    # Load to PostgreSQL
    logger.info("Loading to PostgreSQL...")
    
    # Load dimension tables first (using append since tables are freshly created)
    load_table(spark, df_station, "optiride.dim_station", jdbc_url, jdbc_properties, mode="append")
    load_table(spark, df_weather, "optiride.dim_weather", jdbc_url, jdbc_properties, mode="append")
    
    # Load fact table (using append)
    load_table(spark, df_fact, "optiride.fact_bike_weather", jdbc_url, jdbc_properties, mode="append")
    
    # Stop Spark
    spark.stop()
    

    logger.info("LOAD PHASE COMPLETE!")



# RUN


if __name__ == '__main__':
    load()

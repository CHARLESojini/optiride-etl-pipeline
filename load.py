# You are going to implement the loading into th database yourslf and also implemnting the automation using Airflow(use the resources availiable on the internet to avheive this)

def loading():
    df_dim_station = spark.read.parquet(os.path.join(processed_dir, 'dim_station'))
    df_dim_weather = spark.read.parquet(os.path.join(processed_dir, 'dim_weather'))
    df_fact = spark.read.parquet(os.path.join(processed_dir, 'fact_bike_weather'))
    # Implement your loading logic here
    pass
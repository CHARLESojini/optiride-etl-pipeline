import json
import os

import requests
import yaml

from logger import get_logger

logger = get_logger("Extract")

logger.info("Collecting url for API")
BIKE_API = "https://api.citybik.es/v2/networks/citi-bike-nyc"
WEATHER_API = "https://api.open-meteo.com/v1/forecast?latitude=40.7143&longitude=-74.006&hourly=temperature_2m,precipitation,wind_speed_10m,cloudcover,relativehumidity_2m"

def extract():
    with open("./config.yaml", 'r') as f:
        config = yaml.safe_load(f)

    logger.info('Initializing raw staging area')
    raw_dir = config['storage']['raw']

    os.makedirs(raw_dir, exist_ok=True)

    logger.info("Extracting data from Apis")
    bike_data = requests.get(BIKE_API).json()
    weather_data = requests.get(WEATHER_API).json()

    with open(os.path.join(raw_dir, "bike_raw.json"), 'w') as f:
        json.dump(bike_data, f, indent=4)
    
    with open(os.path.join(raw_dir, "weather_raw.json"), 'w') as f:
        json.dump(weather_data, f, indent=4)

    logger.info('Extraction Phase completed moving onto Transformation.')

if __name__ == '__main__':
    extract()
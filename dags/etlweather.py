from airflow import DAG
from airflow.providers.http.hooks.http import HttpHook # This is http request to pull the data from API
from airflow.providers.postgres.hooks.postgres import PostgresHook # this is for pushing data into postgre SQL

from airflow.decorators import dag, task
from datetime import datetime, timedelta
import requests
import json

# Latitude and longitude of London area
LATITUDE = "51.5074"
LONGITUDE = "-0.1278"

POSTGRESS_CONN_ID = "postgres_default"
API_CONN_ID = "open_meteo_api"

default_args = {
    "owner" : "Saeed Rafieepour",
    "start_date" : datetime.now() - timedelta(days=1)
}

with DAG (
    dag_id = "weather_etl_pipeline",
    default_args = default_args,
    schedule = "@daily",
    catchup = False
) as dag:
    
    @task
    def extract_weather_data():
        # Extract weather data from open-meteo API using airflow connection
        # since we need to connect to API to extract the data, we need an HTTP hook
        # the Hook gets the connection details from the airflow
        http_hook = HttpHook(

            http_conn_id = API_CONN_ID,method ="GET" 
        )

        # Build the API endpoint
        # ## https://api.open-meteo.com/v1/forecast?latitude=51.5074&longitude=-0.1278&current_weather=true
        endpoint = f'/v1/forecast?latitude={LATITUDE}&longitude={LONGITUDE}&current_weather=true'

        response = http_hook.run(endpoint)

        if response.status_code == 200:
            return response.json()
        else:
            raise Exception (f'Failed to fetch the weather data: {response.status_code}')

    @task
    def transform_weather_data(weather_data):
        """Transform the extracted weather data."""
        current_weather = weather_data['current_weather']
        transformed_data = {
            'latitude': LATITUDE,
            'longitude': LONGITUDE,
            'temperature': current_weather['temperature'],
            'windspeed': current_weather['windspeed'],
            'winddirection': current_weather['winddirection'],
            'weathercode': current_weather['weathercode']
        }
        return transformed_data 
    @task
    def load_weather_data(transformed_data):
        """Load transformed data into PostgreSQL."""
        pg_hook = PostgresHook(postgres_conn_id=POSTGRESS_CONN_ID)
        conn = pg_hook.get_conn()
        cursor = conn.cursor()

        # Create table if it doesn't exist
        cursor.execute("""
        CREATE TABLE IF NOT EXISTS weather_data (
            latitude FLOAT,
            longitude FLOAT,
            temperature FLOAT,
            windspeed FLOAT,
            winddirection FLOAT,
            weathercode INT,
            timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        """)

        # Insert transformed data into the table
        cursor.execute("""
        INSERT INTO weather_data (latitude, longitude, temperature, windspeed, winddirection, weathercode)
        VALUES (%s, %s, %s, %s, %s, %s)
        """, (
            transformed_data['latitude'],
            transformed_data['longitude'],
            transformed_data['temperature'],
            transformed_data['windspeed'],
            transformed_data['winddirection'],
            transformed_data['weathercode']
        ))

        conn.commit()
        cursor.close()
    weather_data = extract_weather_data()
    transformed_data = transform_weather_data(weather_data)
    load_weather_data(transformed_data)

from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import requests
import json
import logging

logger = logging.getLogger(__name__)

default_args = {
    'owner': 'admin',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

CITIES = ['paris', 'rome', 'london']

def fetch_weather(**context):
    """Fetch current weather data from wttr.in API for the specified city."""

    responses = {}

    for city in CITIES:

        try:
            response = requests.get(
                f"https://wttr.in/{city}",
                params={"format": "j1"},
                timeout=10
            )
            response.raise_for_status()
            
            data = response.json()
            
            if "current_condition" not in data or not data["current_condition"]:
                raise ValueError("Invalid weather data structure from API")
            temp = data["current_condition"][0]["temp_C"]
            desc = data["current_condition"][0]["weatherDesc"][0]["value"]
            responses[city] = {'temp': temp, 'desc': desc}
            logger.info(f'City: {city} - Temperature: {temp}°C, Description: {desc}')
        except requests.exceptions.RequestException as e:
            logger.error(f"Failed to fetch weather data for {city}: {e}")
            raise
        except (KeyError, IndexError, ValueError) as e:
            logger.error(f"Failed to parse weather data for {city}: {e}")
            raise

    context['ti'].xcom_push(key=f'weather_data', value=responses)


def process_weather(ti, **kwargs):
    """Clean and validate the global dictionary."""

    raw_data = ti.xcom_pull(task_ids='fetch_weather', key='weather_data')
    
    if not raw_data:
        raise ValueError("No data found to process")

    clean_data_list = []

    # On boucle sur le dictionnaire pour nettoyer les données
    for city, weather in raw_data.items():
        temp_float = float(weather['temp'])
        
        if -50 <= temp_float <= 60:
            clean_data_list.append({
                "city": city,
                "temperature": temp_float,
                "description": weather['desc'],
                "timestamp": datetime.utcnow().isoformat()
            })
        else:
            logger.warning(f"⚠ Unusual temperature for {city}: {temp_float}")

    logger.info(f"✓ Processed {len(clean_data_list)} cities successfully.")
    ti.xcom_push(key='clean_data', value=clean_data_list)
    
    return clean_data_list

def store_weather(ti, **kwargs):
    """Store the final list to a single JSON file."""
    final_data = ti.xcom_pull(task_ids='process_weather', key='clean_data')
    
    if not final_data:
        raise ValueError("No data found to store")
        
    output_file = "/tmp/all_weather_data.json"
    with open(output_file, 'w') as f:
        json.dump(final_data, f, indent=2)
        
    logger.info(f"✓ All weather data successfully saved to {output_file}")


with DAG(
    dag_id='Tp_METEO',
    default_args=default_args,
    description='--',
    schedule=None,   
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=['TP2', 'weather']
) as dag:
        
    t_fetch = PythonOperator(
        task_id=f'fetch_weather',
        python_callable=fetch_weather,
    )

    t_process = PythonOperator(
        task_id=f'process_weather',
        python_callable=process_weather,
    )
    
    t_store = PythonOperator(
        task_id=f'store_weather',
        python_callable=store_weather,
    )

    t_fetch >> t_process >> t_store
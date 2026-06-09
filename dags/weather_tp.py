import os
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.models.param import Param
from datetime import datetime, timedelta
import requests
import ast
import json
import logging


logger = logging.getLogger(__name__)


default_args = {
    'owner': 'admin',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

def initialize_database():
    """
    Checks if the required tables exist in the database.
    If not, reads the bdd.sql script and executes it to create the schema.
    """
    hook = PostgresHook(postgres_conn_id='postgres_default')
    
    # Tables to check
    required_tables = ['weather_data', 'ingestion_log']
    
    check_query = """
        SELECT table_name 
        FROM information_schema.tables 
        WHERE table_schema = 'public' AND table_name = ANY(%s);
    """
    
    # Initialize variables for the finally block
    conn = None
    cursor = None
    
    try:
        conn = hook.get_conn()
        cursor = conn.cursor()
        
        cursor.execute(check_query, (required_tables,))
        existing_tables = [row[0] for row in cursor.fetchall()]
        
        if len(existing_tables) < len(required_tables):
            logger.info("Required tables missing. Initializing database from script...")
            
            script_path = os.path.join(os.path.dirname(__file__), 'bdd.sql')
            
            if os.path.exists(script_path):
                with open(script_path, 'r') as f:
                    sql_script = f.read()
                
                cursor.execute(sql_script)
                conn.commit()
                logger.info("Database tables created successfully.")
            else:
                logger.error(f"Error: SQL script not found at {script_path}")
                raise FileNotFoundError(f"Missing {script_path}")
        else:
            logger.info("Database tables already exist. Skipping initialization.")
            
    except Exception as e:
        logger.error(f"An error occurred during database initialization: {e}")
        if conn:
            conn.rollback()
        raise
    finally:
        if cursor:
            cursor.close()
        if conn:
            conn.close()

CITIES = [
    {"name": "Paris", "lat": 48.8566, "lon": 2.3522},
    {"name": "Lyon", "lat": 45.7640, "lon": 4.8357},
    {"name": "Marseille", "lat": 43.2965, "lon": 5.3698},
    {"name": "Toulouse", "lat": 43.6047, "lon": 1.4442},
]

def fetch_weather(city_name, lat, lon, ti, **kwargs):
    """Fetch current weather data from Open-Meteo API."""
    try:
        url = f"https://api.open-meteo.com/v1/meteofrance"
        params = {
            "latitude": lat,
            "longitude": lon,
            "current_weather": "true"
        }
        response = requests.get(url, params=params, timeout=10)
        response.raise_for_status()
        
        raw_data = response.json()
        logger.info(f"Raw data for {city_name}: {raw_data}")

        current_weather = raw_data.get("current_weather")
        if not current_weather:
            raise ValueError(f"No 'current_weather' found for {city_name}")

        ti.xcom_push(key=f'raw_weather_{city_name}', value=current_weather)
        logger.info(f"Successfully fetched raw data for {city_name}")
        
    except requests.exceptions.RequestException as e:
        logger.error(f"API Error for {city_name}: {e}")
        raise


def fetch_cities_weather(ti, **kwargs):
    """Fetch weather data for all cities, robust against malformed UI strings."""
    cities = kwargs['params'].get('cities', [])

    if isinstance(cities, str):
        try:
            cities = json.loads(cities)
        except Exception:
            try:
                cities = ast.literal_eval(cities)
            except Exception as e:
                logger.error(f"Could not parse cities parameter string: {e}")
                return

    for city in cities:
        try:
            if isinstance(city, str):
                city = ast.literal_eval(city)
            
            if not isinstance(city, dict):
                logger.error(f"Skipping invalid city item (not a dictionary): {city}")
                continue

            fetch_weather(city['name'], city['lat'], city['lon'], ti)
            
        except Exception as e:
            city_display = city['name'] if isinstance(city, dict) and 'name' in city else str(city)
            logger.error(f"Error fetching weather data for {city_display}: {e}")


def process_weather(ti, **kwargs):
    """Clean and validate the weather data from XComs with matching safety nets."""
    clean_data_list = []
    cities = kwargs['params'].get('cities', [])
    
    if isinstance(cities, str):
        try:
            cities = json.loads(cities)
        except Exception:
            try:
                cities = ast.literal_eval(cities)
            except Exception as e:
                logger.error(f"Could not parse cities string in processing: {e}")
                return []
    
    for city in cities:
        try:
            if isinstance(city, str):
                city = ast.literal_eval(city)
                
            if not isinstance(city, dict):
                continue
                
            city_name = city['name']
            raw_weather = ti.xcom_pull(task_ids='fetch_cities_weather', key=f'raw_weather_{city_name}')
            
            if not raw_weather:
                logger.warning(f"No data found for {city_name}. Skipping.")
                continue
                
            temp_float = float(raw_weather['temperature'])
            weather_code = raw_weather['weathercode']
            
            if -50 <= temp_float <= 60:
                clean_data_list.append({
                    "city": city_name,
                    "temperature": temp_float,
                    "weather_code": weather_code,
                    "wind_speed": float(raw_weather['windspeed']),
                    "timestamp": datetime.utcnow().isoformat()
                })
            else:
                logger.warning(f"Unusual temperature for {city_name}: {temp_float}")
                
        except Exception as e:
            logger.error(f"Error processing city element: {e}")

    logger.info(f"Processed {len(clean_data_list)} cities successfully.")
    ti.xcom_push(key='clean_data', value=clean_data_list)
    return clean_data_list

def store_weather(ti, **kwargs):
    """Store the final list to PostgreSQL and log the ingestion status."""
    run_id = kwargs['run_id']
    start_time = datetime.utcnow()

    # FIX: Pulling from correct task_id ('process_weather')
    clean_data = ti.xcom_pull(task_ids='process_weather', key='clean_data')

    if not clean_data:
        logger.warning("No clean data found to store.")
        return

    # FIX: Using standard built-in connection id
    hook = PostgresHook(postgres_conn_id='postgres_default')
    conn = hook.get_conn()
    cursor = conn.cursor()
    records_inserted = 0
        
    try:
        # FIX: Match table name (weather_data) and column name (timestamp) from your SQL
        insert_query = """
            INSERT INTO weather_data (city, temperature, weather_code, wind_speed, timestamp)
            VALUES (%s, %s, %s, %s, %s);
        """
        for record in clean_data:
            cursor.execute(insert_query, (
                record['city'], 
                record['temperature'], 
                record['weather_code'], 
                record['wind_speed'],
                record['timestamp']
            ))
            records_inserted += 1

        end_time = datetime.utcnow()

        audit_query = """
            INSERT INTO ingestion_log (run_id, execution_date, records_inserted, status, start_time, end_time)
            VALUES (%s, %s, %s, %s, %s, %s);
        """
        cursor.execute(audit_query, (
            run_id, 
            datetime.utcnow(), 
            records_inserted, 
            'SUCCESS',
            start_time,
            end_time
        ))

        conn.commit()
        logger.info(f"Successfully inserted {records_inserted} rows and logged audit tracking.")

    except Exception as e:
        conn.rollback()
        logger.error(f"PostgreSQL Error: {e}")
        raise
    finally:
        cursor.close()
        conn.close()


with DAG(
    dag_id='Tp_METEO',
    default_args=default_args,
    description='ETL pipeline for weather metrics with ingestion tracking',
    schedule=None,   
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=['TP2', 'weather'],
    params={
        'cities': Param(
            CITIES, 
            type="array", 
            description="List of cities to fetch weather data for"
        )
    },
) as dag:
    
    run_initialization = PythonOperator(
            task_id='create_tables_if_missing',
            python_callable=initialize_database
    )
        
    t_fetch = PythonOperator(
        task_id='fetch_cities_weather',
        python_callable=fetch_cities_weather,
    )

    t_process = PythonOperator(
        task_id='process_weather',
        python_callable=process_weather,
    )
    
    t_store = PythonOperator(
        task_id='store_weather',
        python_callable=store_weather,
    )

    t_fetch >> t_process >> t_store
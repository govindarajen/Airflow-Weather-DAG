import os
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.models.param import Param
from datetime import datetime, timedelta, timezone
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
# .--------------------------------------------------------------.
TEMP_MIN = -50.0
TEMP_MAX = 60.0
WIND_SPEED_MIN = 0.0
WEATHER_CODE_MIN = 0
WEATHER_CODE_MAX = 99
CITIES = [
    {"name": "Paris", "lat": 48.8566, "lon": 2.3522},
    {"name": "Lyon", "lat": 45.7640, "lon": 4.8357},
    {"name": "Marseille", "lat": 43.2965, "lon": 5.3698},
    {"name": "Toulouse", "lat": 43.6047, "lon": 1.4442},
]

OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"
# .--------------------------------------------------------------.

def initialize_database():
    hook = PostgresHook(postgres_conn_id='postgres_default')
    conn = hook.get_conn()
    cursor = conn.cursor()

    try:
        sql_statements = """
        CREATE TABLE IF NOT EXISTS weather_data (
            id SERIAL PRIMARY KEY,
            city VARCHAR(255) NOT NULL,
            temperature FLOAT NOT NULL,
            weather_code INT NOT NULL,
            wind_speed FLOAT NOT NULL,
            timestamp TIMESTAMP NOT NULL,
            run_id VARCHAR(255) NOT NULL DEFAULT gen_random_uuid()::varchar
        );

        CREATE TABLE IF NOT EXISTS raw_weather_archive (
            id SERIAL PRIMARY KEY,
            run_id VARCHAR(255) NOT NULL,
            city VARCHAR(255) NOT NULL,
            raw_payload JSONB NOT NULL,
            execution_date TIMESTAMP NOT NULL,
            archived_at TIMESTAMP DEFAULT NOW()
        );

        CREATE TABLE IF NOT EXISTS ingestion_log (
            id SERIAL PRIMARY KEY,
            run_id VARCHAR(255) NOT NULL,
            execution_date TIMESTAMP NOT NULL,
            records_inserted INT NOT NULL DEFAULT 0,
            status VARCHAR(50) NOT NULL,
            start_time TIMESTAMP NOT NULL,
            end_time TIMESTAMP NOT NULL,
            error_message TEXT,
            CONSTRAINT uq_ingestion_run_id UNIQUE (run_id)
        );

        CREATE TABLE IF NOT EXISTS quality_anomalies (
            id SERIAL PRIMARY KEY,
            run_id VARCHAR(255) NOT NULL,
            execution_date TIMESTAMP NOT NULL,
            city VARCHAR(255) NOT NULL,
            reason TEXT NOT NULL,
            detected_at TIMESTAMP NOT NULL DEFAULT NOW()
        );

        CREATE INDEX IF NOT EXISTS idx_raw_archive_run_id ON raw_weather_archive (run_id);
        CREATE INDEX IF NOT EXISTS idx_raw_archive_city   ON raw_weather_archive (city);
        CREATE INDEX IF NOT EXISTS idx_quality_anomalies_run_id ON quality_anomalies (run_id);

        -- Database Patches
        ALTER TABLE weather_data ADD COLUMN IF NOT EXISTS run_id VARCHAR(255) DEFAULT gen_random_uuid()::varchar;
        ALTER TABLE weather_data DROP CONSTRAINT IF EXISTS uq_weather_city_run;
        ALTER TABLE weather_data ADD CONSTRAINT uq_weather_city_run UNIQUE (city, run_id);

        ALTER TABLE ingestion_log ADD COLUMN IF NOT EXISTS error_message TEXT;
        ALTER TABLE ingestion_log DROP CONSTRAINT IF EXISTS uq_ingestion_run_id;
        ALTER TABLE ingestion_log ADD CONSTRAINT uq_ingestion_run_id UNIQUE (run_id);
        """
        cursor.execute(sql_statements)
        conn.commit()

        logger.info("Database schema initialized and patched successfully.")

    except Exception as e:
        conn.rollback()
        logger.error(f"An error occurred during database initialization: {e}")
        raise
    finally:
        cursor.close()
        conn.close()


def fetch_city_weather(city_name: str, lat: float, lon: float):

    
    params = {
        "latitude": lat,
        "longitude": lon,
        "current_weather": "true",
    }

    response = requests.get(OPEN_METEO_URL, params=params)
    response.raise_for_status()

    raw_data = response.json()
    current_weather = raw_data.get("current_weather")

    if not current_weather:
        raise ValueError(
            f"Open-Meteo response for '{city_name}' contains no 'current_weather' field. "
            f"Response keys: {list(raw_data.keys())}"
        )

    logger.info(
        "Fetched weather for %s (%.4f, %.4f): %.1f°C, wind %s m/s, code %s",
        city_name, lat, lon,
        current_weather.get("temperature"),
        current_weather.get("windspeed"),
        current_weather.get("weathercode"),
    )

    return current_weather

def archive_raw_weather(
        run_id: str,
        city_name: str,
        raw_payload: str,
        execution_date: str,
) -> None:
    hook = PostgresHook(postgres_conn_id='postgres_default')
    conn = hook.get_conn()
    cursor = conn.cursor()

    try:
        insert_sql = """
            INSERT INTO raw_weather_archive (run_id, city, raw_payload, execution_date)
            VALUES (%s, %s, %s, %s);
        """
        cursor.execute(insert_sql, (
            run_id,
            city_name,
            json.dumps(raw_payload),
            execution_date,
        ))
        conn.commit()
        logger.info("Archived raw payload for %s (run %s)", city_name, run_id)
    except Exception:
        conn.rollback()
        logger.exception("Failed to archive raw payload for %s", city_name)
        raise
    finally:
        cursor.close()
        conn.close()
    


def fetch_and_archive_weather(ti, **kwargs):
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
            
    run_id = kwargs['run_id']
    logical_date = kwargs.get('logical_date', datetime.now(timezone.utc))
    execution_date = logical_date.isoformat()
    raw_results = []

    for city in cities:
        try:
            city_name = city["name"]
            lat = city["lat"]
            lon = city["lon"]
        except (KeyError, TypeError):
            logger.warning("Skipping malformed city entry: %s", city)
            continue

        try:
            raw = fetch_city_weather(city_name, lat, lon)

            # Push to XCom for downstream tasks
            ti.xcom_push(key=f"raw_weather_{city_name}", value=raw)

            # Archive immediately
            archive_raw_weather(run_id, city_name, raw, execution_date)

            raw_results.append({"city": city_name, "raw": raw})
        except Exception:
            logger.exception("Failed to fetch/archive for %s", city_name)
            # Continue with other cities rather than failing the whole DAG

    ti.xcom_push(key="raw_results", value=raw_results)
    logger.info("Fetched and archived data for %d city/cities", len(raw_results))
    return raw_results


def transform_weather_record(city_name: str, raw: str):

    try:
        temperature = float(raw["temperature"])
    except (KeyError, ValueError, TypeError):
        logger.warning("City '%s': missing or invalid 'temperature' field", city_name)
        return None

    if not (TEMP_MIN <= temperature <= TEMP_MAX):
        logger.warning(
            "City '%s': temperature %.1f°C outside acceptable range [%.0f, %.0f]",
            city_name, temperature, TEMP_MIN, TEMP_MAX,
        )
        return None

    try:
        wind_speed = float(raw["windspeed"])
    except (KeyError, ValueError, TypeError):
        logger.warning("City '%s': missing or invalid 'windspeed' field", city_name)
        return None

    if wind_speed < 0:
        logger.warning("City '%s': negative wind speed %.2f", city_name, wind_speed)
        return None

    try:
        weather_code = int(raw["weathercode"])
    except (KeyError, ValueError, TypeError):
        logger.warning("City '%s': missing or invalid 'weathercode' field", city_name)
        return None

    return {
        "city": city_name,
        "temperature": temperature,
        "weather_code": weather_code,
        "wind_speed": wind_speed,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }

def process_weather(ti, **kwargs):
    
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
        city_name = city["name"]
        raw = ti.xcom_pull(key=f"raw_weather_{city_name}", task_ids='fetch_and_archive_weather')
        clean = transform_weather_record(city_name, raw)
        if clean:
            clean_data_list.append(clean)
    
    ti.xcom_push(key='clean_data', value=clean_data_list)

    return clean_data_list


def quality_decision_function(ti, **kwargs) -> str:
    clean_data = ti.xcom_pull(
        task_ids="process_weather", key="clean_data"
    ) or []

    if not clean_data:
        logger.warning("No clean data available for quality check. Blocking load.")
        return "log_failure"
    else:
        for record in clean_data:
            if record["temperature"] < TEMP_MIN or record["temperature"] > TEMP_MAX:
                logger.warning(
                    "Record for city '%s' has temperature %.1f°C outside acceptable range. Blocking load.",
                    record["city"], record["temperature"]
                )
                return "log_failure"
            if record["wind_speed"] < WIND_SPEED_MIN:
                logger.warning(
                    "Record for city '%s' has negative wind speed %.2f. Blocking load.",
                    record["city"], record["wind_speed"]
                )
                return "log_failure"
            if record["weather_code"] < WEATHER_CODE_MIN or record["weather_code"] > WEATHER_CODE_MAX:
                logger.warning(
                    "Record for city '%s' has weather code %d outside acceptable range. Blocking load.",
                    record["city"], record["weather_code"]
                )
                return "log_failure"
    return "store_weather"

def check_quality_and_decide(ti, **kwargs):
    decision = quality_decision_function(ti, **kwargs)
    ti.xcom_push(key="quality_decision", value=decision)
    logger.info("Quality decision: %s", decision)
    return decision



def store_weather(ti, **kwargs):
    """Store the final list to PostgreSQL and log the ingestion status."""
    run_id = kwargs['run_id']
    start_time = datetime.utcnow()

    clean_data = ti.xcom_pull(task_ids='process_weather', key='clean_data')

    if not clean_data:
        logger.warning("No clean data found to store.")
        return

    hook = PostgresHook(postgres_conn_id='postgres_default')
    conn = hook.get_conn()
    cursor = conn.cursor()
    inserted = 0

    try:
        insert_query = """
            INSERT INTO weather_data (city, temperature, weather_code, wind_speed, timestamp, run_id)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (city, run_id) DO NOTHING;
        """

        for record in clean_data:
            cursor.execute(insert_query, (
                record["city"],
                record["temperature"],
                record["weather_code"],
                record["wind_speed"],
                record["timestamp"],
                run_id,
            ))
            if cursor.rowcount > 0:
                inserted += 1

        conn.commit()
        logger.info(
            "Upsert complete: %d new rows inserted (out of %d clean_data)",
            inserted, len(clean_data),
        )
        return inserted
    except Exception:
        conn.rollback()
        logger.exception("PostgreSQL upsert failed")
        raise
    finally:
        ti.xcom_push(key="records_inserted", value=inserted)
        ti.xcom_push(key="load_start_time", value=start_time)
        ti.xcom_push(key="load_end_time", value=datetime.utcnow())

        cursor.close()
        conn.close()

def log_success_task(**kwargs) -> None:
    """
    Write a SUCCESS entry to ingestion_log.
    """
    run_id = kwargs["run_id"]
    execution_date = datetime.now(timezone.utc).isoformat()
    records_inserted = kwargs["ti"].xcom_pull(
        task_ids="store_weather", key="records_inserted"
    ) or 0
    start_time = kwargs["ti"].xcom_pull(
        task_ids="store_weather", key="load_start_time"
    ) or datetime.now(timezone.utc).isoformat()
    end_time = datetime.now(timezone.utc).isoformat()
    error_message = None
    status = "SUCCESS"

    hook = PostgresHook(postgres_conn_id='postgres_default')
    conn = hook.get_conn()
    cursor = conn.cursor()

    try:
        audit_sql = """
            INSERT INTO ingestion_log
                (run_id, execution_date, records_inserted, status, start_time, end_time, error_message)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (run_id) DO NOTHING;
        """
        cursor.execute(audit_sql, (
            run_id,
            execution_date,
            records_inserted,
            status,
            start_time,
            end_time,
            error_message,
        ))
        conn.commit()
        logger.info(
            "Ingestion log written: run_id=%s status=%s records=%d",
            run_id, status, records_inserted,
        )
    except Exception:
        conn.rollback()
        logger.exception("Failed to write ingestion log")
        raise
    finally:
        cursor.close()
        conn.close()


def log_failure_task(**kwargs):
    run_id = kwargs["run_id"]
    execution_date = datetime.now(timezone.utc).isoformat()
    records_inserted = kwargs["ti"].xcom_pull(
        task_ids="store_weather", key="records_inserted"
    ) or 0
    start_time = kwargs["ti"].xcom_pull(
        task_ids="store_weather", key="load_start_time"
    ) or datetime.now(timezone.utc).isoformat()
    end_time = datetime.now(timezone.utc).isoformat()
    error_message = "Quality checks failed. Data not loaded."
    status = "FAILURE"

    hook = PostgresHook(postgres_conn_id='postgres_default')
    conn = hook.get_conn()
    cursor = conn.cursor()

    try:
        audit_sql = """
            INSERT INTO ingestion_log
                (run_id, execution_date, records_inserted, status, start_time, end_time, error_message)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (run_id) DO NOTHING;
        """
        cursor.execute(audit_sql, (
            run_id,
            execution_date,
            records_inserted,
            status,
            start_time,
            end_time,
            error_message,
        ))
        conn.commit()
        logger.info(
            "Ingestion log written: run_id=%s status=%s records=%d",
            run_id, status, records_inserted,
        )
    except Exception:
        conn.rollback()
        logger.exception("Failed to write ingestion log")
        raise
    finally:
        cursor.close()
        conn.close()

with DAG(
    dag_id='fetch_process_store_weather',
    default_args=default_args,
    description='tp_5',
    schedule=None,   
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=['TP5', 'weather'],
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
        
    t_fetch_and_archive = PythonOperator(
        task_id='fetch_and_archive_weather',
        python_callable=fetch_and_archive_weather,
    )

    t_process = PythonOperator(
        task_id='process_weather',
        python_callable=process_weather,
    )

    t_check_quality = PythonOperator(
        task_id='check_quality_and_decide',
        python_callable=check_quality_and_decide,
    )
    
    t_store = PythonOperator(
        task_id='store_weather',
        python_callable=store_weather,
    )

    t_log_success = PythonOperator(
        task_id="log_success",
        python_callable=log_success_task,
    )

    t_log_failure = PythonOperator(
        task_id="log_failure",
        python_callable=log_failure_task,
    )
    


    run_initialization >> t_fetch_and_archive >> t_process >> t_check_quality 
    
    
    t_check_quality >> t_store >> t_log_success

    t_check_quality >> t_log_failure
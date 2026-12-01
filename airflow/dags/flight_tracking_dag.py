import os
from datetime import datetime, timedelta import requests 
import psycopg2 from airflow.sdk import dag, task, 
get_current_context OPEN_SKY_URL = (
    "https://opensky-network.org/api/states/all"
    "?lamin=18.8&lomin=72.6&lamax=19.4&lomax=73.2"
)
DB_CONFIG = {
    "host": os.environ["DB_HOST"],
    "database": os.environ["DB_NAME"],
    "user": os.environ["DB_USER"],
    "password": os.environ["DB_PASSWORD"]
}
dag(
    dag_id="flight_tracking_etl",
    schedule="*/5 * * * *",
    start_date=datetime(2026, 9, 19),
    catchup=False,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
    },
    tags=["flight", "opensky", "etl"],
)
def flight_tracking_etl():
    @task
    def extract_flight_data():
        context = get_current_context()
        run_id = context["dag_run"].run_id
        print("=" * 60)
        print("EXTRACT TASK STARTED")
        print("Airflow Run ID:", run_id)
        print("=" * 60)
        response = requests.get(OPEN_SKY_URL, timeout=30)
        print("OpenSky API Status:", response.status_code)
        if response.status_code == 429:
            retry_after = response.headers.get(
                "X-Rate-Limit-Retry-After-Seconds",
                "unknown"
            )
            raise Exception(
                f"OpenSky API rate limit reached. "
                f"Retry after: {retry_after} seconds."
            )
        response.raise_for_status()
        data = response.json()
        states = data.get("states", [])
        print("Total records extracted:", len(states))
        connection = psycopg2.connect(**DB_CONFIG)
        cursor = connection.cursor()
        # Prevent duplicate records if this task is retried
        cursor.execute(
            """
            DELETE FROM etl_run_records
            WHERE run_id = %s AND stage = 'EXTRACT'
            """,
            (run_id,)
        )
        observed_at = datetime.fromtimestamp(data["time"])
        for flight in states:
            cursor.execute(
                """
                INSERT INTO etl_run_records (
                    run_id,
                    stage,
                    icao24,
                    callsign,
                    origin_country,
                    longitude,
                    latitude,
                    altitude,
                    velocity,
                    heading,
                    vertical_rate,
                    on_ground,
                    observed_at
                )
                VALUES (
                    %s, %s, %s, %s, %s, %s, %s,
                    %s, %s, %s, %s, %s, %s
                )
                """,
                (
                    run_id,
                    "EXTRACT",
                    flight[0],
                    flight[1].strip() if flight[1] else None,
                    flight[2],
                    flight[5],
                    flight[6],
                    flight[7],
                    flight[9],
                    flight[10],
                    flight[11],
                    flight[8],
                    observed_at
                )
            )
        connection.commit()
        cursor.close()
        connection.close()
        print("Extract records saved:", len(states))
        print("EXTRACT TASK COMPLETED")
        return data

    @task
    def transform_flight_data(data):
        context = get_current_context()
        run_id = context["dag_run"].run_id
        print("=" * 60)
        print("TRANSFORM TASK STARTED")
        print("Airflow Run ID:", run_id)
        print("=" * 60)
        states = data.get("states", [])
        observed_at = datetime.fromtimestamp(data["time"])
        transformed = []
        for flight in states:
            transformed.append({
                "icao24": flight[0],
                "callsign": flight[1].strip() if flight[1] else None,
                "origin_country": flight[2],
                "longitude": flight[5],
                "latitude": flight[6],
                "altitude": flight[7],
                "velocity": flight[9],
                "heading": flight[10],
                "vertical_rate": flight[11],
                "on_ground": flight[8],
                "observed_at": observed_at
            })
        print("Total records transformed:", len(transformed))
        connection = psycopg2.connect(**DB_CONFIG)
        cursor = connection.cursor()
        # Prevent duplicate records if task is retried
        cursor.execute(
            """
            DELETE FROM etl_run_records
            WHERE run_id = %s AND stage = 'TRANSFORM'
            """,
            (run_id,)
        )
        for flight in transformed:
            cursor.execute(
                """
                INSERT INTO etl_run_records (
                    run_id,
                    stage,
                    icao24,
                    callsign,
                    origin_country,
                    longitude,
                    latitude,
                    altitude,
                    velocity,
                    heading,
                    vertical_rate,
                    on_ground,
                    observed_at
                )
                VALUES (
                    %s, %s, %s, %s, %s, %s, %s,
                    %s, %s, %s, %s, %s, %s
                )
                """,
                (
                    run_id,
                    "TRANSFORM",
                    flight["icao24"],
                    flight["callsign"],
                    flight["origin_country"],
                    flight["longitude"],
                    flight["latitude"],
                    flight["altitude"],
                    flight["velocity"],
                    flight["heading"],
                    flight["vertical_rate"],
                    flight["on_ground"],
                    flight["observed_at"]
                )
            )
        connection.commit()
        cursor.close()
        connection.close()
        print("Transform records saved:", len(transformed))
        print("TRANSFORM TASK COMPLETED")
        return transformed

    @task
    def load_to_postgresql(flights):
        context = get_current_context()
        run_id = context["dag_run"].run_id
        print("=" * 60)
        print("LOAD TASK STARTED")
        print("Airflow Run ID:", run_id)
        print("=" * 60)
        connection = psycopg2.connect(**DB_CONFIG)
        cursor = connection.cursor()
        # Prevent duplicate records if task is retried
        cursor.execute(
            """
            DELETE FROM etl_run_records
            WHERE run_id = %s AND stage = 'LOAD'
            """,
            (run_id,)
        )
        for flight in flights:
            # Save LOAD-stage copy for Streamlit
            cursor.execute(
                """
                INSERT INTO etl_run_records (
                    run_id,
                    stage,
                    icao24,
                    callsign,
                    origin_country,
                    longitude,
                    latitude,
                    altitude,
                    velocity,
                    heading,
                    vertical_rate,
                    on_ground,
                    observed_at
                )
                VALUES (
                    %s, %s, %s, %s, %s, %s, %s, %s,
                    %s, %s, %s, %s, %s
                )
                """,
                (
                    run_id,
                    "LOAD",
                    flight["icao24"],
                    flight["callsign"],
                    flight["origin_country"],
                    flight["longitude"],
                    flight["latitude"],
                    flight["altitude"],
                    flight["velocity"],
                    flight["heading"],
                    flight["vertical_rate"],
                    flight["on_ground"],
                    flight["observed_at"]
                )
            )
            # Load into main flight_data table
            cursor.execute(
                """
                INSERT INTO flight_data (
                    icao24,
                    callsign,
                    origin_country,
                    longitude,
                    latitude,
                    altitude,
                    velocity,
                    heading,
                    vertical_rate,
                    on_ground,
                    observed_at
                )
                VALUES (
                    %s, %s, %s, %s, %s, %s,
                    %s, %s, %s, %s, %s
                )
                """,
                (
                    flight["icao24"],
                    flight["callsign"],
                    flight["origin_country"],
                    flight["longitude"],
                    flight["latitude"],
                    flight["altitude"],
                    flight["velocity"],
                    flight["heading"],
                    flight["vertical_rate"],
                    flight["on_ground"],
                    flight["observed_at"]
                )
            )
        connection.commit()
        print("Total records loaded:", len(flights))
        print("LOAD TASK COMPLETED")
        cursor.close()
        connection.close()
        return len(flights)
    
    extracted_data = extract_flight_data()
    transformed_data = transform_flight_data(extracted_data)
    load_to_postgresql(transformed_data)

flight_tracking_etl()

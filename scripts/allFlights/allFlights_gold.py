
from airflow.providers.postgres.hooks.postgres import PostgresHook


def run_gold_transform(**context):

    pg_hook = PostgresHook(
        postgres_conn_id="opensky_postgres"
    )

    conn = pg_hook.get_conn()

    insert_sql = """
        INSERT INTO gold.fact_flights (
            aircraft_icao24,
            flight_callsign,
            first_seen,
            last_seen,
            departure_airport_icao,
            arrival_airport_icao,
            departure_airport_in_dim,
            arrival_airport_in_dim,
            ingestion_timestamp,
            airline_icao
        )

        SELECT
            f.aircraft_icao24,
            f.flight_callsign,
            f.first_seen,
            f.last_seen,
            f.departure_airport_icao,
            f.arrival_airport_icao,

            CASE
                WHEN f.departure_airport_icao IS NULL
                    THEN NULL
                WHEN EXISTS (
                    SELECT 1
                    FROM gold.dim_airports d
                    WHERE d.airport_icao =
                          f.departure_airport_icao
                )
                    THEN TRUE
                ELSE FALSE
            END,

            CASE
                WHEN f.arrival_airport_icao IS NULL
                    THEN NULL
                WHEN EXISTS (
                    SELECT 1
                    FROM gold.dim_airports d
                    WHERE d.airport_icao =
                          f.arrival_airport_icao
                )
                    THEN TRUE
                ELSE FALSE
            END,

            NOW(),

            f.airline_icao

        FROM silver.flights_silver f

        ON CONFLICT (
            aircraft_icao24,
            first_seen,
            last_seen
        )
        DO NOTHING;
    """

    update_metadata_sql = """
    INSERT INTO gold.etl_metadata (
        pipeline_name,
        last_successful_load
    )
    VALUES (
        'flight_ops',
        NOW()
    )
    ON CONFLICT (pipeline_name)
    DO UPDATE SET
        last_successful_load = EXCLUDED.last_successful_load;
"""

    try:
        with conn.cursor() as cursor:

            cursor.execute(insert_sql)

            inserted_count = cursor.rowcount

            cursor.execute(update_metadata_sql)

        conn.commit()

    except Exception:
        conn.rollback()
        raise

    finally:
        conn.close()

    print(
        f"Successfully inserted {inserted_count} flights"
    )

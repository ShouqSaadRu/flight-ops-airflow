
import json
import pandas as pd
from datetime import datetime, timezone

from airflow.providers.postgres.hooks.postgres import PostgresHook

def run_silver_transform(**context):

    bronze_file = context["ti"].xcom_pull(
        key="allFlights_bronze_file",
        task_ids="bronze_ingest"
    )

    if not bronze_file:
        raise ValueError("Bronze file not found in XCom")

    with open(bronze_file) as f:
        raw = json.load(f)

    if isinstance(raw, list):
        flights = raw
    elif isinstance(raw, dict):
        flights = raw.get("flights", [])
    else:
        raise ValueError("Unexpected Bronze JSON format")

    if not flights:
        print("No flights found")
        return

    columns = [
        "icao24",
        "firstSeen",
        "estDepartureAirport",
        "lastSeen",
        "estArrivalAirport",
        "callsign",
        "estDepartureAirportHorizDistance",
        "estDepartureAirportVertDistance",
        "estArrivalAirportHorizDistance",
        "estArrivalAirportVertDistance",
        "departureAirportCandidatesCount",
        "arrivalAirportCandidatesCount"
    ]

    df = pd.DataFrame(flights, columns=columns)

    initial_count = len(df)

    df["icao24"] = (
        df["icao24"]
        .astype("string")
        .str.strip()
        .str.lower()
    )

    df = df.dropna(subset=["icao24"])
    df = df[df["icao24"] != ""]

    duplicate_mask = df.duplicated(
        subset=["icao24"],
        keep=False
    )

    duplicate_icao_count = df.loc[
        duplicate_mask, "icao24"
    ].nunique()

    duplicate_rows_count = int(duplicate_mask.sum())

    df = df.loc[~duplicate_mask].copy()

    print(
        f"Duplicate aircraft IDs found: {duplicate_icao_count}"
    )
    print(
        f"Rows removed due to duplicate ICAO24: {duplicate_rows_count}"
    )

    df["firstSeen"] = pd.to_datetime(
        df["firstSeen"],
        unit="s",
        utc=True)

    df["lastSeen"] = pd.to_datetime(
        df["lastSeen"],
        unit="s",
        utc=True)


    df = df.dropna(
        subset=["firstSeen", "lastSeen"]
    )

    df = df[
        df["lastSeen"] >= df["firstSeen"]
    ].copy()

    df["callsign"] = (
        df["callsign"]
        .astype("string")
        .str.strip()
        .str.upper()
        .replace("", pd.NA)
    )

    integer_columns = [
        "estDepartureAirportHorizDistance",
        "estDepartureAirportVertDistance",
        "estArrivalAirportHorizDistance",
        "estArrivalAirportVertDistance",
        "departureAirportCandidatesCount",
        "arrivalAirportCandidatesCount"
    ]

    for col in integer_columns:
        df[col] = pd.to_numeric(
            df[col], errors="coerce"
        ).astype("Int64")

    df = df.rename(columns={
        "firstSeen": "first_seen",
        "estDepartureAirport": "est_departure_airport",
        "lastSeen": "last_seen",
        "estArrivalAirport": "est_arrival_airport",
        "estDepartureAirportHorizDistance":
            "est_departure_airport_horiz_distance",
        "estDepartureAirportVertDistance":
            "est_departure_airport_vert_distance",
        "estArrivalAirportHorizDistance":
            "est_arrival_airport_horiz_distance",
        "estArrivalAirportVertDistance":
            "est_arrival_airport_vert_distance",
        "departureAirportCandidatesCount":
            "departure_airport_candidates_count",
        "arrivalAirportCandidatesCount":
            "arrival_airport_candidates_count"
    })

    df = df.astype(object).where(
        pd.notna(df), None
    )

    rows = list(df.itertuples(index=False, name=None))

    if not rows:
        print("No valid flights to load")
        return

    pg_hook = PostgresHook(
        postgres_conn_id="opensky_postgres"
    )

    conn = pg_hook.get_conn()

    insert_sql = """
        INSERT INTO silver.flights_silver (
            icao24,
            first_seen,
            est_departure_airport,
            last_seen,
            est_arrival_airport,
            callsign,
            est_departure_airport_horiz_distance,
            est_departure_airport_vert_distance,
            est_arrival_airport_horiz_distance,
            est_arrival_airport_vert_distance,
            departure_airport_candidates_count,
            arrival_airport_candidates_count
        )
        VALUES (
            %s, %s, %s, %s, %s, %s,
            %s, %s, %s, %s, %s, %s
        )
        ON CONFLICT (icao24, first_seen)
        DO NOTHING
    """

    try:
        with conn.cursor() as cursor:
            cursor.executemany(insert_sql, rows)

            inserted_count = cursor.rowcount

        conn.commit()

    except Exception:
        conn.rollback()
        raise

    finally:
        conn.close()

    print(f"Initial records: {initial_count}")
    print(f"Records after cleaning: {len(rows)}")
    print(f"Successfully inserted: {inserted_count}")
    print(f"Duplicate ICAO24 aircraft removed: {duplicate_icao_count}")

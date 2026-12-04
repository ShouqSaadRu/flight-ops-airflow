
import json
import pandas as pd

from airflow.providers.postgres.hooks.postgres import PostgresHook


def run_silver_transform(**context):

 
    bronze_file = context["ti"].xcom_pull(
        key="allFlights_bronze_file",
        task_ids="bronze_ingest"
    )

    if not bronze_file:
        raise ValueError("Bronze file not found in XCom")

   
    with open(bronze_file, encoding="utf-8") as f:
        raw = json.load(f)

    if not isinstance(raw, list):
        raise ValueError("Invalid flights Bronze format")

    if not raw:
        print("No flights found in Bronze file")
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

    df = pd.DataFrame(raw).reindex(columns=columns)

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

    duplicate_count = df.loc[
        duplicate_mask, "icao24"
    ].nunique()

    removed_count = int(duplicate_mask.sum())

    df = df.loc[~duplicate_mask].copy()

    df["firstSeen"] = pd.to_datetime(
        df["firstSeen"],
        unit="s",
        utc=True,
        errors="coerce"
    )

    df["lastSeen"] = pd.to_datetime(
        df["lastSeen"],
        unit="s",
        utc=True,
        errors="coerce"
    )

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

    df["airline_icao"] = (
    df["callsign"]
    .str[:3]
    .replace("", pd.NA)
)
    
    airport_columns = [
        "estDepartureAirport",
        "estArrivalAirport"
    ]

    for col in airport_columns:
        df[col] = (
            df[col]
            .astype("string")
            .str.strip()
            .str.upper()
            .replace("", pd.NA)
            .fillna("ZZZZ")
        )

    df["airline_icao"] = (
        df["airline_icao"]
        .astype("string")
        .str.strip()
        .str.upper()
        .replace("", pd.NA)
        .fillna("UNK")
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
        "icao24": "aircraft_icao24",
        "firstSeen": "first_seen",
        "estDepartureAirport": "departure_airport_icao",
        "lastSeen": "last_seen",
        "estArrivalAirport": "arrival_airport_icao",
        "callsign": "flight_callsign",
        "estDepartureAirportHorizDistance":
            "departure_airport_horiz_distance",
        "estDepartureAirportVertDistance":
            "departure_airport_vert_distance",
        "estArrivalAirportHorizDistance":
            "arrival_airport_horiz_distance",
        "estArrivalAirportVertDistance":
            "arrival_airport_vert_distance",
        "departureAirportCandidatesCount":
            "departure_airport_candidates_count",
        "arrivalAirportCandidatesCount":
            "arrival_airport_candidates_count"
    })
    final_columns = [
    "aircraft_icao24",
    "first_seen",
    "departure_airport_icao",
    "last_seen",
    "arrival_airport_icao",
    "flight_callsign",
    "airline_icao",
    "departure_airport_horiz_distance",
    "departure_airport_vert_distance",
    "arrival_airport_horiz_distance",
    "arrival_airport_vert_distance",
    "departure_airport_candidates_count",
    "arrival_airport_candidates_count"
]

    df = df[final_columns]

    df = df.astype(object).where(
        pd.notna(df), None
    )

    rows = list(df.itertuples(index=False, name=None))

    if not rows:
        print("No valid flights after transformation")
        return

    pg_hook = PostgresHook(
        postgres_conn_id="opensky_postgres"
    )

    conn = pg_hook.get_conn()

    insert_sql = """
        INSERT INTO silver.flights_silver (
    aircraft_icao24,
    first_seen,
    departure_airport_icao,
    last_seen,
    arrival_airport_icao,
    flight_callsign,
    airline_icao,
    departure_airport_horiz_distance,
    departure_airport_vert_distance,
    arrival_airport_horiz_distance,
    arrival_airport_vert_distance,
    departure_airport_candidates_count,
    arrival_airport_candidates_count
)
VALUES (
    %s, %s, %s, %s, %s, %s, %s,
    %s, %s, %s, %s, %s, %s
)
ON CONFLICT (aircraft_icao24, first_seen)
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
    print(f"Duplicate ICAO24 values: {duplicate_count}")
    print(f"Rows removed due to duplicates: {removed_count}")
    print(f"Records after cleaning: {len(rows)}")
    print(f"Successfully inserted: {inserted_count}")

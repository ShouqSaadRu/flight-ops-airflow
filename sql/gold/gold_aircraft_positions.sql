CREATE SCHEMA IF NOT EXISTS gold;

CREATE TABLE IF NOT EXISTS gold.gold_aircraft_positions (
    icao24              VARCHAR(6) PRIMARY KEY,
    callsign            VARCHAR(8),
    origin_country      TEXT,
    snapshot_time       TIMESTAMPTZ,
    time_position       TIMESTAMPTZ,
    last_contact        TIMESTAMPTZ,
    longitude           DOUBLE PRECISION,
    latitude            DOUBLE PRECISION,
    baro_altitude       DOUBLE PRECISION,
    geo_altitude        DOUBLE PRECISION,
    on_ground           BOOLEAN,
    velocity            DOUBLE PRECISION,
    true_track          DOUBLE PRECISION,
    vertical_rate       DOUBLE PRECISION,
    squawk              VARCHAR(4),
    spi                 BOOLEAN,
    position_source     INTEGER
);

-- Replace the previous snapshot's positions
TRUNCATE TABLE gold.gold_aircraft_positions;

WITH latest_snapshot AS (
    SELECT MAX(snapshot_time) AS snapshot_time
    FROM public.aircraft_states
),

ranked_aircraft AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY icao24
            ORDER BY
                time_position DESC NULLS LAST,
                last_contact DESC NULLS LAST,
                id DESC
        ) AS rn

    FROM public.aircraft_states

    WHERE snapshot_time = (
        SELECT snapshot_time
        FROM latest_snapshot
    )
)

INSERT INTO gold.gold_aircraft_positions (
    icao24,
    callsign,
    origin_country,
    snapshot_time,
    time_position,
    last_contact,
    longitude,
    latitude,
    baro_altitude,
    geo_altitude,
    on_ground,
    velocity,
    true_track,
    vertical_rate,
    squawk,
    spi,
    position_source
)

SELECT
    icao24,
    callsign,
    origin_country,
    snapshot_time,
    time_position,
    last_contact,
    longitude,
    latitude,
    baro_altitude,
    geo_altitude,
    on_ground,
    velocity,
    true_track,
    vertical_rate,
    squawk,
    spi,
    position_source

FROM ranked_aircraft

WHERE rn = 1
  AND icao24 IS NOT NULL
  AND latitude BETWEEN -90 AND 90
  AND longitude BETWEEN -180 AND 180;
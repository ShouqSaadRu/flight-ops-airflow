CREATE SCHEMA IF NOT EXISTS gold;

CREATE TABLE IF NOT EXISTS gold.gold_flight_overview (
    snapshot_time TIMESTAMPTZ PRIMARY KEY,
    total_aircraft BIGINT,
    airborne_aircraft BIGINT,
    ground_aircraft BIGINT,
    unknown_position_aircraft BIGINT,
    avg_velocity NUMERIC(12,2),
    avg_altitude NUMERIC(12,2)
);

INSERT INTO gold.gold_flight_overview (
    snapshot_time,
    total_aircraft,
    airborne_aircraft,
    ground_aircraft,
    unknown_position_aircraft,
    avg_velocity,
    avg_altitude
)

SELECT
    snapshot_time,

    COUNT(DISTINCT icao24) AS total_aircraft,

    COUNT(DISTINCT icao24) FILTER (
        WHERE on_ground = FALSE
    ) AS airborne_aircraft,

    COUNT(DISTINCT icao24) FILTER (
        WHERE on_ground = TRUE
    ) AS ground_aircraft,

    COUNT(DISTINCT icao24) FILTER (
        WHERE latitude IS NULL OR longitude IS NULL
    ) AS unknown_position_aircraft,

    ROUND(
        AVG(velocity) FILTER (WHERE on_ground = FALSE)::numeric,
        2
    ) AS avg_velocity,

    ROUND(
        AVG(baro_altitude) FILTER (WHERE on_ground = FALSE)::numeric,
        2
    ) AS avg_altitude

FROM public.aircraft_states

GROUP BY snapshot_time

ON CONFLICT (snapshot_time)
DO UPDATE SET
    total_aircraft = EXCLUDED.total_aircraft,
    airborne_aircraft = EXCLUDED.airborne_aircraft,
    ground_aircraft = EXCLUDED.ground_aircraft,
    unknown_position_aircraft = EXCLUDED.unknown_position_aircraft,
    avg_velocity = EXCLUDED.avg_velocity,
    avg_altitude = EXCLUDED.avg_altitude;
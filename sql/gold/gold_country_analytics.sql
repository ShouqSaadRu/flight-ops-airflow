CREATE SCHEMA IF NOT EXISTS gold;

CREATE TABLE IF NOT EXISTS gold.gold_country_analytics (
    snapshot_time               TIMESTAMPTZ NOT NULL,
    origin_country              TEXT NOT NULL,
    total_aircraft              BIGINT,
    airborne_aircraft           BIGINT,
    ground_aircraft             BIGINT,
    unknown_position_aircraft   BIGINT,
    avg_velocity                NUMERIC(12,2),
    avg_altitude                NUMERIC(12,2),

    PRIMARY KEY (snapshot_time, origin_country)
);

WITH ranked_aircraft AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY snapshot_time, icao24
            ORDER BY
                time_position DESC NULLS LAST,
                last_contact DESC NULLS LAST,
                id DESC
        ) AS rn

    FROM public.aircraft_states
    WHERE icao24 IS NOT NULL
),

deduplicated AS (
    SELECT *
    FROM ranked_aircraft
    WHERE rn = 1
),

country_metrics AS (
    SELECT
        snapshot_time,

        COALESCE(origin_country, 'Unknown') AS origin_country,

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
            AVG(velocity) FILTER (
                WHERE on_ground = FALSE
            )::numeric,
            2
        ) AS avg_velocity,

        ROUND(
            AVG(baro_altitude) FILTER (
                WHERE on_ground = FALSE
            )::numeric,
            2
        ) AS avg_altitude

    FROM deduplicated

    GROUP BY
        snapshot_time,
        COALESCE(origin_country, 'Unknown')
)

INSERT INTO gold.gold_country_analytics (
    snapshot_time,
    origin_country,
    total_aircraft,
    airborne_aircraft,
    ground_aircraft,
    unknown_position_aircraft,
    avg_velocity,
    avg_altitude
)

SELECT *
FROM country_metrics

ON CONFLICT (snapshot_time, origin_country)

DO UPDATE SET
    total_aircraft = EXCLUDED.total_aircraft,
    airborne_aircraft = EXCLUDED.airborne_aircraft,
    ground_aircraft = EXCLUDED.ground_aircraft,
    unknown_position_aircraft = EXCLUDED.unknown_position_aircraft,
    avg_velocity = EXCLUDED.avg_velocity,
    avg_altitude = EXCLUDED.avg_altitude;
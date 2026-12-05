
# Flight Ops Data Engineering Project

This Project collects, processes, and transforms aviation data from the OpenSky Network API using Apache Airflow, Python, and PostgreSQL.

The project implements two data pipelines:
- **Flights Pipeline:** Retrieves historical flight information.
- **States Pipeline:** Collects live aircraft state information.

## Architecture

```text
             OpenSky Network API
                      |
             Apache Airflow
                      |
               Bronze Layer
             (Raw JSON Data)
                      |
               Silver Layer
          (Cleaned & Transformed)
                      |
                Gold Layer
                      |
                PostgreSQL
                      |
                 Power BI
          (Interactive Dashboards)
```

## Tech Stack

- **Python** – Data extraction and transformation
- **Apache Airflow** – Workflow orchestration and scheduling
- **Docker Compose** – Local development environment
- **PostgreSQL** – Data storage
- **SQL** – Data transformation and analytical queries
- **OpenSky Network API** – Aviation data source
- **Power BI** – Data visualization (planned)

## Project Structure

```text
flight-ops-airflow/
│
├── dags/
│   ├── allFlights_flight_pipeline.py
│   └── states_flight_pipeline.py
│
├── scripts/
│   ├── client.py
│   ├── allFlights/
│   │   ├── allFlights_bronze_ingest.py
│   │   ├── allFlights_silver_transform.py
│   │   └── allFlights_gold.py
│   │
│   └── states/
│       ├── states_bronze_ingest.py
│       ├── states_silver_transform.py
│       └── states_gold_aggregate.py
│ 
├── EDA/
├── downloads/
│
├── data/
├── config/
├── plugins/
│
├── docker-compose.yml
├── requirements.txt
├── .env.example
└── .gitignore
```

## Data Pipelines

### 1. Flights Pipeline

Retrieves historical flight information using the OpenSky `/flights/all` endpoint.

**Workflow:**
1. Extract flight data from the OpenSky API.
2. Store raw API responses in the Bronze layer.
3. Clean and transform flight records in the Silver layer.
4. Load processed flight records into the Gold layer.

### 2. States Pipeline

Collects aircraft state information from the OpenSky `/states/all` endpoint.

**Workflow:**
1. Retrieve aircraft state vectors.
2. Store raw responses in the Bronze layer.
3. Clean and transform aircraft records in the Silver layer.
4. Generate analytical datasets in the Gold layer.



## Airflow DAG

The Flights pipeline consists of three sequential tasks:

![Airflow DAG](docs/images/airflow_dag_graph.webp)

## Gold Data Model

The Gold layer includes a fact table and three dimension tables, connected through airport, country, and airline identifiers.

![Gold Data Model](docs/images/gold_data_model_erd.webp)

## Power BI Dashboards

The Power BI report contains two pages for exploring flight activity and airport operations.


### 1. Semantic Model

The Gold layer includes a fact table and dimension tables connected through airport, country, and airline identifiers. The model also includes separate departure and arrival airport/country dimensions to support analysis from both perspectives.

![Semantic Model](docs/images/gold_data_model.webp)



### 2. Flight Operations Overview

The overview page presents flight activity over time, airline volumes, country-level distributions, top routes, and high-level KPIs. It includes date, airline, departure country, and arrival country filters.

![Flight Operations Overview](docs/images/flight_operations_overview.webp)

### 3. Airport & Routes

The Airport & Routes page provides a geographic view of airport locations, departure and arrival flight metrics, and the top departure airports.

![Airport and Routes Dashboard](docs/images/airport_and_routes_dashboard.webp)


## Database Screenshots

### Silver Layer – Flights

![Silver Flights](docs/images/silver_flights_table.webp)

### Gold Layer – Fact Flights

![Fact Flights](docs/images/gold_fact_flights_table.webp)

### Airline Code Mapping

Airline ICAO codes are extracted from the first three characters of the flight callsign.

![Airline Code Mapping](docs/images/fact_flights_airline_icao.webp)

### Flight Data Validation

Example of validating a flight callsign against publicly available flight information.

![Flight Validation](docs/images/flight_callsign_validation.webp)

## Time Zone Handling

All flight timestamps are stored in PostgreSQL as `TIMESTAMPTZ` and represent absolute points in time.

DBeaver displays timestamps using the local system time zone, which is **Arabia Standard Time (AST, UTC+3)**, corresponding to Saudi Arabia.

For example, the same flight timestamp can be displayed as:

| Location | Time Zone | Local Time |
|---|---|---|
| Saudi Arabia (DBeaver) | UTC+3 | 8:26 PM |
| UTC | UTC+0 | 5:26 PM |
| Miami / The Bahamas (Google Flight Search) | UTC-5 | 12:26 PM |

The database screenshots show timestamps in Saudi Arabia local time, while the Google flight validation screenshot displays local airport times in Miami and The Bahamas.

The 8-hour difference is expected and does not indicate a data inconsistency.



## Future Work

- Build an interactive Power BI dashboard.


## Data Sources

This project uses the following data sources:

| Source | Data Description | Usage |
|---|---|---|
| [OpenSky Network API](https://opensky-network.org/) | Flight information and live aircraft state vectors | Flights and States pipelines |
| [WAIS](https://wais.world/267-2/) |
| [OurAirports – Airports](https://raw.githubusercontent.com/davidmegginson/ourairports-data/main/airports.csv) | Airport codes, names, locations, and other airport attributes | Airport dimension |
| [OurAirports – Countries](https://davidmegginson.github.io/ourairports-data/countries.csv) | Country codes and country information | Country dimension |
| [OpenFlights – Airlines](https://raw.githubusercontent.com/jpatokal/openflights/master/data/airlines.dat) | Airline names and ICAO/IATA codes | Airline dimension |

**Data source repositories:**
- [OurAirports Data](https://github.com/davidmegginson/ourairports-data)
- [OpenFlights Data](https://github.com/jpatokal/openflights)




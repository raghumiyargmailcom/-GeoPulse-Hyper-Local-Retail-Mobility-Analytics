# GeoPulse: Hyper-Local Retail Mobility Analytics

GeoPulse is a geospatial data engineering and retail analytics pipeline designed to evaluate new store locations and prevent foot-traffic cannibalization using anonymized mobile GPS pings, distributed spatial joins, dbt ELT modeling, and Kepler.gl 3D visualization.

## Architecture Overview

| Layer | Cloud / Production Stack | Local Execution Mirror |
|---|---|---|
| **Data Lakehouse** | Snowflake (`GEOGRAPHY` columns, internal stage, `COPY INTO`) | DuckDB + `spatial` extension (`data/warehouse/geopulse.duckdb`) |
| **Spatial Processing** | PySpark + Apache Sedona (`ST_Buffer`, `ST_Intersects`) | DuckDB UTM Zone 10N (`EPSG:32610`) 500m buffer & join |
| **ELT Modeling** | dbt (`dbt-snowflake`) | dbt (`dbt-duckdb`) |
| **Dashboard (Week 3–4)** | React + Kepler.gl (3D H3 Hexbins & 24h timeline) | Planned in Week 3–4 |
| **Orchestration (Week 4)** | Apache Airflow daily DAG | Planned in Week 4 |

## Project Progress (10 / 20 Commits Completed: Week 1 & Week 2)

### Week 1: Data Synthesis & Spatial Lakehouse Loading
- **Seed Datasets** ([data/seeds/stores.csv](data/seeds/stores.csv), [data/seeds/commercial_zones.geojson](data/seeds/commercial_zones.geojson)):
  - 12 coffee chain locations anchored by existing **Store A (`STR-001`)** on Market St and proposed **Store B (`STR-002`)** on 5th St, plus 7 city commercial zoning polygons.
- **City Mobility GPS Synthesizer** ([src/geopulse/synthesis/generate_pings.py](src/geopulse/synthesis/generate_pings.py)):
  - Generates `1,000,000` anonymized pings (`DeviceID`, `Lat`, `Long`, `Timestamp`) into `data/raw/mobile_pings.parquet` and commits a 10,000-row sample at [data/sample/mobile_pings_sample.csv](data/sample/mobile_pings_sample.csv).
- **Snowflake & Local Lakehouse Loading** ([sql/snowflake/](sql/snowflake/), [src/geopulse/warehouse/load_local.py](src/geopulse/warehouse/load_local.py)):
  - Snowflake DDL utilizing native `GEOGRAPHY` columns (`TO_GEOGRAPHY(ST_MAKEPOINT(long, lat))`) and `COPY INTO` stage ingestion, plus a full local DuckDB Spatial mirror.

### Week 2: 500m Catchment Spatial Joins & dbt Hourly Footfall Modeling
- **Spatial Joins** ([src/geopulse/spatial/sedona_catchment_join.py](src/geopulse/spatial/sedona_catchment_join.py), [src/geopulse/spatial/local_catchment_join.py](src/geopulse/spatial/local_catchment_join.py)):
  - Projects store coordinates to metric `EPSG:32610`, constructs **500-meter catchment area polygons**, and joins them with raw GPS pings via `ST_Intersects`.
- **dbt ELT Models** ([dbt_geopulse/](dbt_geopulse/)):
  - Staging views (`stg_stores`, `stg_raw_pings`, `stg_catchment_hits`), intermediate aggregation (`int_hourly_store_visits`), and analytics mart (`mart_hourly_footfall`) computing `unique_visitors` and `total_pings` per store per hour, plus schema & morning commuter spike data integrity tests.

## Quickstart (Local Run)

```powershell
# 1. Generate 1,000,000 synthetic GPS pings (Week 1)
$env:PYTHONPATH = "src"
python -m geopulse.synthesis.generate_pings

# 2. Load raw datasets into local DuckDB spatial warehouse (Week 1)
python -m geopulse.warehouse.load_local

# 3. Run 500m catchment polygon spatial join (Week 2)
python -m geopulse.spatial.local_catchment_join

# 4. Run & test dbt models (Week 2)
dbt build --project-dir dbt_geopulse --profiles-dir dbt_geopulse

# 5. Run automated pytest verification
pytest -v
```

## Planned Commits 11–20 (Week 3 & Week 4)
- **Week 3 (Commits 11–15)**: Mid-project spatial audit benchmark, dbt device-level cannibalization models (`mart_store_cannibalization`), React + Kepler.gl dashboard scaffold, Snowflake/API connector, interactive heatmap & catchment layers.
- **Week 4 (Commits 16–20)**: Apache Airflow daily orchestration DAG, 3D H3 hexagon aggregation layer, 24-hour animated footfall timeline slider, end-to-end integration tests, final documentation & release polish.

"""Week 1: Local Spatial Warehouse Loader (DuckDB Spatial mirror of Snowflake RAW).

Loads the synthesized mobile GPS pings (`DeviceID`, `Lat`, `Long`, `Timestamp`),
store locations, and commercial zoning polygons into `data/warehouse/geopulse.duckdb`
with native `GEOMETRY` columns (`ST_Point` / GeoJSON `ST_Read`) so the pipeline can
be developed and verified locally before targeting Snowflake.
"""

from __future__ import annotations

import argparse
from pathlib import Path

import duckdb

from geopulse.config import GeoPulseConfig, load_config


def load_local_warehouse(
    pings_parquet: Path | None = None,
    duckdb_path: Path | None = None,
    config: GeoPulseConfig | None = None,
) -> dict[str, int]:
    """Create `raw` schema in DuckDB and load pings, stores, and commercial zones."""
    cfg = config or load_config()
    pq_path = pings_parquet or cfg.path(cfg.raw["synthesis"]["output_parquet"])
    stores_path = cfg.path(cfg.raw["warehouse"]["stores_seed"])
    zones_path = cfg.path(cfg.raw["warehouse"]["zones_seed"])
    db_path = duckdb_path or cfg.path(cfg.raw["warehouse"]["duckdb_path"])

    if not pq_path.exists():
        raise FileNotFoundError(
            f"Missing raw pings Parquet at {pq_path}. Run `python -m geopulse.synthesis.generate_pings` first."
        )

    db_path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(db_path))
    try:
        con.execute("INSTALL spatial;")
        con.execute("LOAD spatial;")
        con.execute("SET geometry_always_xy = true;")
        con.execute("CREATE SCHEMA IF NOT EXISTS raw;")
        con.execute("CREATE SCHEMA IF NOT EXISTS analytics;")

        pq_sql = pq_path.as_posix()
        stores_sql = stores_path.as_posix()
        zones_sql = zones_path.as_posix()

        con.execute(
            f"""
            CREATE OR REPLACE TABLE raw.mobile_pings AS
            SELECT
                DeviceID AS device_id,
                CAST(Lat AS DOUBLE) AS lat,
                CAST(Long AS DOUBLE) AS long,
                CAST(Timestamp AS TIMESTAMP) AS ping_timestamp,
                ST_Point(CAST(Long AS DOUBLE), CAST(Lat AS DOUBLE)) AS ping_geography
            FROM read_parquet('{pq_sql}');
            """
        )

        con.execute(
            f"""
            CREATE OR REPLACE TABLE raw.stores AS
            SELECT
                store_id,
                store_name,
                street_address,
                neighborhood,
                status,
                CAST(latitude AS DOUBLE) AS latitude,
                CAST(longitude AS DOUBLE) AS longitude,
                CAST(opening_hour AS INTEGER) AS opening_hour,
                CAST(closing_hour AS INTEGER) AS closing_hour,
                CAST(catchment_radius_m AS DOUBLE) AS catchment_radius_m,
                ST_Point(CAST(longitude AS DOUBLE), CAST(latitude AS DOUBLE)) AS store_geography
            FROM read_csv_auto('{stores_sql}', header=TRUE);
            """
        )

        con.execute(
            f"""
            CREATE OR REPLACE TABLE raw.commercial_zones AS
            SELECT
                zone_id,
                zone_code,
                zone_name,
                zoning_category,
                geom AS zone_geography
            FROM ST_Read('{zones_sql}');
            """
        )

        pings_count = int(con.execute("SELECT COUNT(*) FROM raw.mobile_pings").fetchone()[0])
        stores_count = int(con.execute("SELECT COUNT(*) FROM raw.stores").fetchone()[0])
        zones_count = int(con.execute("SELECT COUNT(*) FROM raw.commercial_zones").fetchone()[0])

        return {
            "mobile_pings": pings_count,
            "stores": stores_count,
            "commercial_zones": zones_count,
        }
    finally:
        con.close()


def get_warehouse_summary(
    duckdb_path: Path | None = None,
    config: GeoPulseConfig | None = None,
) -> dict[str, object]:
    """Return spatial warehouse row counts, store status breakdown, and time span."""
    cfg = config or load_config()
    db_path = duckdb_path or cfg.path(cfg.raw["warehouse"]["duckdb_path"])
    if not db_path.exists():
        raise FileNotFoundError(f"Warehouse database not found at {db_path}")

    con = duckdb.connect(str(db_path), read_only=True)
    try:
        ping_stats = con.execute(
            """
            SELECT
                COUNT(*) AS total_pings,
                COUNT(DISTINCT device_id) AS unique_devices,
                MIN(ping_timestamp) AS min_timestamp,
                MAX(ping_timestamp) AS max_timestamp
            FROM raw.mobile_pings;
            """
        ).fetchone()
        store_stats = con.execute(
            """
            SELECT
                COUNT(*) AS total_stores,
                SUM(CASE WHEN LOWER(status) = 'existing' THEN 1 ELSE 0 END) AS existing_stores,
                SUM(CASE WHEN LOWER(status) = 'proposed' THEN 1 ELSE 0 END) AS proposed_stores
            FROM raw.stores;
            """
        ).fetchone()
        zones_count = int(con.execute("SELECT COUNT(*) FROM raw.commercial_zones").fetchone()[0])

        return {
            "total_pings": int(ping_stats[0]),
            "unique_devices": int(ping_stats[1]),
            "min_timestamp": str(ping_stats[2]),
            "max_timestamp": str(ping_stats[3]),
            "total_stores": int(store_stats[0]),
            "existing_stores": int(store_stats[1]),
            "proposed_stores": int(store_stats[2]),
            "commercial_zones": zones_count,
        }
    finally:
        con.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Load raw GeoPulse datasets into local DuckDB spatial warehouse.")
    parser.add_argument("--pings-parquet", type=Path, default=None, help="Path to raw mobile_pings.parquet.")
    parser.add_argument("--db-path", type=Path, default=None, help="Path to output DuckDB file.")
    args = parser.parse_args()

    counts = load_local_warehouse(pings_parquet=args.pings_parquet, duckdb_path=args.db_path)
    print(
        f"Loaded local spatial warehouse: {counts['mobile_pings']:,} pings, "
        f"{counts['stores']} stores, {counts['commercial_zones']} commercial zones."
    )


if __name__ == "__main__":
    main()

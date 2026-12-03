"""Week 2: Local DuckDB Spatial Runner for 500m Catchment Polygons & Spatial Joins.

Mirrors the Apache Sedona spatial join locally using DuckDB's SPATIAL extension:
1. Transforms store coordinates from EPSG:4326 to metric EPSG:32610 (UTM 10N).
2. Builds 500-meter buffer polygons (`ST_Buffer(..., 500.0)`) and exports GeoJSON.
3. Intersects `raw.mobile_pings` with each store catchment polygon via `ST_Intersects`.
4. Persists `raw.catchment_hits` inside DuckDB and `data/processed/catchment_hits.parquet`.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import duckdb

from geopulse.config import GeoPulseConfig, load_config


def run_local_catchment_join(
    duckdb_path: Path | None = None,
    output_hits_parquet: Path | None = None,
    output_catchments_geojson: Path | None = None,
    config: GeoPulseConfig | None = None,
) -> dict[str, object]:
    """Compute 500m store catchment polygons and intersect them with raw GPS pings."""
    cfg = config or load_config()
    db_path = duckdb_path or cfg.path(cfg.raw["warehouse"]["duckdb_path"])
    hits_pq = output_hits_parquet or cfg.path(cfg.raw["spatial"]["output_hits_parquet"])
    catchments_gj = output_catchments_geojson or cfg.path(cfg.raw["spatial"]["output_catchments_geojson"])
    crs_storage = cfg.raw["project"]["crs_storage"]
    crs_metric = cfg.raw["project"]["crs_metric"]

    if not db_path.exists():
        raise FileNotFoundError(
            f"Missing local warehouse at {db_path}. Run `python -m geopulse.warehouse.load_local` first."
        )

    hits_pq.parent.mkdir(parents=True, exist_ok=True)
    catchments_gj.parent.mkdir(parents=True, exist_ok=True)

    con = duckdb.connect(str(db_path))
    try:
        con.execute("INSTALL spatial;")
        con.execute("LOAD spatial;")
        con.execute("SET geometry_always_xy = true;")

        # Materialize 500m catchment polygons using UTM Zone 10N metric projection
        con.execute(
            f"""
            CREATE OR REPLACE TABLE raw.store_catchments AS
            SELECT
                store_id,
                store_name,
                status,
                neighborhood,
                catchment_radius_m,
                store_geography,
                ST_Transform(
                    ST_Buffer(
                        ST_Transform(store_geography, '{crs_storage}', '{crs_metric}', always_xy := true),
                        catchment_radius_m
                    ),
                    '{crs_metric}',
                    '{crs_storage}',
                    always_xy := true
                ) AS catchment_polygon
            FROM raw.stores;
            """
        )

        # Export catchment polygons as GeoJSON for inspection & Week 3 Kepler.gl map layers
        rows = con.execute(
            """
            SELECT
                store_id,
                store_name,
                status,
                neighborhood,
                catchment_radius_m,
                ST_AsGeoJSON(catchment_polygon) AS geojson_geom
            FROM raw.store_catchments
            ORDER BY store_id;
            """
        ).fetchall()

        features = [
            {
                "type": "Feature",
                "properties": {
                    "store_id": r[0],
                    "store_name": r[1],
                    "status": r[2],
                    "neighborhood": r[3],
                    "catchment_radius_m": float(r[4]),
                },
                "geometry": json.loads(r[5]),
            }
            for r in rows
        ]
        catchments_gj.write_text(
            json.dumps({"type": "FeatureCollection", "features": features}, indent=2),
            encoding="utf-8",
        )

        # Spatial intersection join between 500m catchment polygons and mobile GPS pings
        con.execute(
            """
            CREATE OR REPLACE TABLE raw.catchment_hits AS
            SELECT
                p.device_id,
                c.store_id,
                p.ping_timestamp,
                p.lat,
                p.long,
                ROUND(
                    ST_Distance_Sphere(
                        ST_Point(p.long, p.lat),
                        c.store_geography
                    ),
                    2
                ) AS distance_meters
            FROM raw.mobile_pings AS p
            INNER JOIN raw.store_catchments AS c
                ON ST_Intersects(c.catchment_polygon, p.ping_geography);
            """
        )

        hits_sql = hits_pq.as_posix()
        con.execute(f"COPY raw.catchment_hits TO '{hits_sql}' (FORMAT PARQUET, COMPRESSION SNAPPY);")

        hit_count = int(con.execute("SELECT COUNT(*) FROM raw.catchment_hits").fetchone()[0])
        unique_devices = int(con.execute("SELECT COUNT(DISTINCT device_id) FROM raw.catchment_hits").fetchone()[0])
        per_store = con.execute(
            """
            SELECT store_id, COUNT(*) AS pings, COUNT(DISTINCT device_id) AS unique_devices
            FROM raw.catchment_hits
            GROUP BY store_id
            ORDER BY unique_devices DESC;
            """
        ).fetchall()

        return {
            "total_hits": hit_count,
            "unique_devices_in_catchments": unique_devices,
            "catchments_geojson": str(catchments_gj),
            "hits_parquet": str(hits_pq),
            "per_store_summary": [
                {"store_id": r[0], "pings": int(r[1]), "unique_devices": int(r[2])}
                for r in per_store
            ],
        }
    finally:
        con.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Run local DuckDB 500m catchment spatial join.")
    parser.add_argument("--db-path", type=Path, default=None, help="Path to DuckDB warehouse.")
    args = parser.parse_args()

    result = run_local_catchment_join(duckdb_path=args.db_path)
    print(
        f"Spatial join complete: {result['total_hits']:,} catchment hits across "
        f"{result['unique_devices_in_catchments']:,} unique devices -> {result['hits_parquet']}"
    )


if __name__ == "__main__":
    main()

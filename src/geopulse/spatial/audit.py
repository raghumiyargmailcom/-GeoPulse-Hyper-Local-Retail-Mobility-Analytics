"""Mid-Project Spatial Audit: validates catchment join scale and diurnal traffic spikes.

Queries the local DuckDB warehouse after Week 2 spatial joins and dbt modeling
to verify:
1. Total raw pings vs. 500m catchment intersection throughput and hit rate.
2. Morning commuter vs. evening peak footfall ratios by store and neighborhood.
3. Initial Store A vs. Store B (5th Street) overlapping unique device count.
"""

from __future__ import annotations

import argparse
from pathlib import Path

import duckdb

from geopulse.config import GeoPulseConfig, load_config


def run_spatial_audit(
    duckdb_path: Path | None = None,
    config: GeoPulseConfig | None = None,
) -> dict[str, object]:
    """Run mid-project spatial integrity and diurnal traffic checks."""
    cfg = config or load_config()
    db_path = duckdb_path or cfg.path(cfg.raw["warehouse"]["duckdb_path"])
    if not db_path.exists():
        raise FileNotFoundError(f"Warehouse database not found at {db_path}")

    con = duckdb.connect(str(db_path), read_only=True)
    try:
        raw_pings = int(con.execute("SELECT COUNT(*) FROM raw.mobile_pings").fetchone()[0])
        catchment_hits = int(con.execute("SELECT COUNT(*) FROM raw.catchment_hits").fetchone()[0])
        hit_rate_pct = round((catchment_hits / raw_pings) * 100.0, 2) if raw_pings else 0.0

        daypart_rows = con.execute(
            """
            SELECT
                h.store_id,
                s.store_name,
                s.neighborhood,
                COUNT(DISTINCT CASE
                    WHEN EXTRACT(HOUR FROM h.ping_timestamp) BETWEEN 6 AND 10 THEN h.device_id
                END) AS morning_unique_devices,
                COUNT(DISTINCT CASE
                    WHEN EXTRACT(HOUR FROM h.ping_timestamp) BETWEEN 17 AND 21 THEN h.device_id
                END) AS evening_unique_devices
            FROM raw.catchment_hits AS h
            INNER JOIN raw.stores AS s
                ON h.store_id = s.store_id
            GROUP BY h.store_id, s.store_name, s.neighborhood
            ORDER BY morning_unique_devices DESC;
            """
        ).fetchall()

        overlap_row = con.execute(
            """
            WITH store_a AS (
                SELECT DISTINCT device_id
                FROM raw.catchment_hits
                WHERE store_id = 'STR-001'
            ),
            store_b AS (
                SELECT DISTINCT device_id
                FROM raw.catchment_hits
                WHERE store_id = 'STR-002'
            )
            SELECT
                (SELECT COUNT(*) FROM store_a) AS store_a_devices,
                (SELECT COUNT(*) FROM store_b) AS store_b_devices,
                (SELECT COUNT(*) FROM store_a INNER JOIN store_b USING (device_id)) AS shared_devices;
            """
        ).fetchone()

        store_a_devices = int(overlap_row[0])
        store_b_devices = int(overlap_row[1])
        shared_devices = int(overlap_row[2])
        overlap_pct = round((shared_devices / store_a_devices) * 100.0, 2) if store_a_devices else 0.0

        return {
            "raw_pings": raw_pings,
            "catchment_hits": catchment_hits,
            "hit_rate_pct": hit_rate_pct,
            "store_a_devices": store_a_devices,
            "store_b_devices": store_b_devices,
            "shared_a_b_devices": shared_devices,
            "store_a_overlap_pct": overlap_pct,
            "store_dayparts": [
                {
                    "store_id": r[0],
                    "store_name": r[1],
                    "neighborhood": r[2],
                    "morning_unique_devices": int(r[3]),
                    "evening_unique_devices": int(r[4]),
                }
                for r in daypart_rows
            ],
        }
    finally:
        con.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Run GeoPulse Mid-Project Spatial Audit.")
    parser.add_argument("--db-path", type=Path, default=None, help="Path to DuckDB warehouse.")
    args = parser.parse_args()

    audit = run_spatial_audit(duckdb_path=args.db_path)
    print(
        f"Spatial Audit: {audit['catchment_hits']:,} hits / {audit['raw_pings']:,} pings "
        f"({audit['hit_rate_pct']}%) | Store A/B overlap: {audit['shared_a_b_devices']:,} "
        f"({audit['store_a_overlap_pct']}% of Store A visitors)"
    )


if __name__ == "__main__":
    main()

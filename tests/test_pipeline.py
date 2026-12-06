"""End-to-end verification tests for GeoPulse Week 1 & Week 2 modules."""

from __future__ import annotations

import json
from pathlib import Path

import duckdb
import pyarrow.parquet as pq

from geopulse.config import load_config
from geopulse.spatial.audit import run_spatial_audit
from geopulse.spatial.local_catchment_join import run_local_catchment_join
from geopulse.synthesis.generate_pings import generate_mobile_pings
from geopulse.warehouse.load_local import get_warehouse_summary, load_local_warehouse


def test_synthesis_generates_expected_schema_and_bounds(tmp_path: Path) -> None:
    cfg = load_config()
    out_pq = tmp_path / "pings.parquet"
    out_csv = tmp_path / "sample.csv"

    stats = generate_mobile_pings(
        num_pings=5000,
        output_parquet=out_pq,
        output_sample_csv=out_csv,
        seed=123,
        config=cfg,
    )

    assert stats["total_pings"] == 5000
    assert out_pq.exists()
    assert out_csv.exists()

    df = pq.read_table(out_pq).to_pandas()
    assert list(df.columns) == ["DeviceID", "Lat", "Long", "Timestamp"]
    assert df["Lat"].between(cfg.bbox["min_lat"], cfg.bbox["max_lat"]).all()
    assert df["Long"].between(cfg.bbox["min_lon"], cfg.bbox["max_lon"]).all()
    assert df["DeviceID"].str.startswith("DEV-").all()


def test_warehouse_load_and_500m_catchment_spatial_join(tmp_path: Path) -> None:
    cfg = load_config()
    pings_pq = tmp_path / "pings.parquet"
    sample_csv = tmp_path / "sample.csv"
    db_path = tmp_path / "test_geopulse.duckdb"
    hits_pq = tmp_path / "hits.parquet"
    catchments_gj = tmp_path / "catchments.geojson"

    generate_mobile_pings(
        num_pings=15000,
        output_parquet=pings_pq,
        output_sample_csv=sample_csv,
        seed=42,
        config=cfg,
    )

    load_counts = load_local_warehouse(pings_parquet=pings_pq, duckdb_path=db_path, config=cfg)
    assert load_counts["mobile_pings"] == 15000
    assert load_counts["stores"] == 12
    assert load_counts["commercial_zones"] == 7

    summary = get_warehouse_summary(duckdb_path=db_path, config=cfg)
    assert summary["total_pings"] == 15000
    assert summary["existing_stores"] == 8
    assert summary["proposed_stores"] == 4
    assert summary["commercial_zones"] == 7

    join_result = run_local_catchment_join(
        duckdb_path=db_path,
        output_hits_parquet=hits_pq,
        output_catchments_geojson=catchments_gj,
        config=cfg,
    )
    assert join_result["total_hits"] > 0
    assert hits_pq.exists()
    assert catchments_gj.exists()

    geojson = json.loads(catchments_gj.read_text(encoding="utf-8"))
    assert len(geojson["features"]) == 12

    con = duckdb.connect(str(db_path))
    try:
        max_dist = con.execute("SELECT MAX(distance_meters) FROM raw.catchment_hits").fetchone()[0]
        assert max_dist <= 510.0  # 500m UTM buffer vs geodesic sphere tolerance
    finally:
        con.close()

    audit = run_spatial_audit(duckdb_path=db_path, config=cfg)
    assert audit["raw_pings"] == 15000
    assert audit["catchment_hits"] > 0
    assert audit["shared_a_b_devices"] > 0
    assert len(audit["store_dayparts"]) > 0

"""Week 2: Distributed Spatial Joins with PySpark & Apache Sedona.

Draws 500-meter catchment area polygons around target store locations using
metric projection (EPSG:4326 -> EPSG:32610 UTM 10N) and executes a distributed
spatial join against millions of anonymized mobile GPS pings without OOM.

Run on Spark / Dataproc / EMR with Sedona jars:
    spark-submit \
      --packages org.apache.sedona:sedona-spark-shaded-3.5_2.12:1.6.1,org.datasyslab:geotools-wrapper:1.6.1-28.2 \
      src/geopulse/spatial/sedona_catchment_join.py
"""

from __future__ import annotations

import argparse
from pathlib import Path

from geopulse.config import GeoPulseConfig, load_config


def build_sedona_spark_session(app_name: str = "GeoPulse-Sedona-Catchment-Join"):
    """Initialize a memory-safe PySpark + Apache Sedona session."""
    from pyspark.sql import SparkSession
    from sedona.spark import SedonaContext

    config = (
        SedonaContext.builder()
        .appName(app_name)
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.kryo.registrator", "org.apache.sedona.core.serde.SedonaKryoRegistrator")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.shuffle.partitions", "200")
        .config("sedona.global.index", "true")
        .config("sedona.global.indexType", "QUADTREE")
        .config("sedona.join.gridtype", "KDBTREE")
        .getOrCreate()
    )
    return SedonaContext.create(config)


def run_sedona_catchment_join(
    pings_path: Path | None = None,
    stores_path: Path | None = None,
    output_hits_path: Path | None = None,
    catchment_radius_m: float | None = None,
    repartition_count: int = 64,
    config: GeoPulseConfig | None = None,
) -> None:
    """Execute distributed 500m catchment polygon buffer and spatial intersection join."""
    cfg = config or load_config()
    pings_pq = pings_path or cfg.path(cfg.raw["synthesis"]["output_parquet"])
    stores_csv = stores_path or cfg.path(cfg.raw["warehouse"]["stores_seed"])
    out_pq = output_hits_path or cfg.path(cfg.raw["spatial"]["output_hits_parquet"])
    radius = catchment_radius_m if catchment_radius_m is not None else cfg.catchment_radius_meters
    crs_storage = cfg.raw["project"]["crs_storage"]
    crs_metric = cfg.raw["project"]["crs_metric"]

    spark = build_sedona_spark_session()
    try:
        pings_df = (
            spark.read.parquet(str(pings_pq))
            .repartition(repartition_count)
            .selectExpr(
                "DeviceID AS device_id",
                "CAST(Lat AS DOUBLE) AS lat",
                "CAST(Long AS DOUBLE) AS long",
                "CAST(Timestamp AS TIMESTAMP) AS ping_timestamp",
                "ST_Point(CAST(Long AS DOUBLE), CAST(Lat AS DOUBLE)) AS ping_geom",
            )
        )
        pings_df.createOrReplaceTempView("raw_pings")

        stores_df = (
            spark.read.option("header", "true")
            .option("inferSchema", "true")
            .csv(str(stores_csv))
            .selectExpr(
                "store_id",
                "store_name",
                "status",
                "neighborhood",
                "CAST(latitude AS DOUBLE) AS latitude",
                "CAST(longitude AS DOUBLE) AS longitude",
                f"COALESCE(CAST(catchment_radius_m AS DOUBLE), {radius}) AS catchment_radius_m",
                "ST_Point(CAST(longitude AS DOUBLE), CAST(latitude AS DOUBLE)) AS store_geom",
            )
        )
        stores_df.createOrReplaceTempView("raw_stores")

        # Draw 500-meter catchment polygons in metric CRS (UTM 10N) and transform back to WGS84
        catchments_df = spark.sql(
            f"""
            SELECT
                store_id,
                store_name,
                status,
                neighborhood,
                catchment_radius_m,
                store_geom,
                ST_Transform(
                    ST_Buffer(
                        ST_Transform(store_geom, '{crs_storage}', '{crs_metric}'),
                        catchment_radius_m
                    ),
                    '{crs_metric}',
                    '{crs_storage}'
                ) AS catchment_polygon
            FROM raw_stores
            """
        )
        catchments_df.createOrReplaceTempView("store_catchments")

        # Broadcast spatial index on store catchments for memory-safe join over millions of pings
        hits_df = spark.sql(
            """
            SELECT /*+ BROADCAST(c) */
                p.device_id,
                c.store_id,
                p.ping_timestamp,
                p.lat,
                p.long,
                ROUND(ST_DistanceSphere(c.store_geom, p.ping_geom), 2) AS distance_meters
            FROM raw_pings AS p
            INNER JOIN store_catchments AS c
                ON ST_Intersects(c.catchment_polygon, p.ping_geom)
            """
        )

        out_pq.parent.mkdir(parents=True, exist_ok=True)
        hits_df.write.mode("overwrite").parquet(str(out_pq))
    finally:
        spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description="Run Apache Sedona 500m store catchment spatial join.")
    parser.add_argument("--pings", type=Path, default=None, help="Input mobile_pings.parquet path.")
    parser.add_argument("--stores", type=Path, default=None, help="Input stores.csv path.")
    parser.add_argument("--output", type=Path, default=None, help="Output catchment_hits.parquet path.")
    parser.add_argument("--radius", type=float, default=None, help="Catchment radius in meters.")
    parser.add_argument("--partitions", type=int, default=64, help="Repartition count for raw pings.")
    args = parser.parse_args()

    run_sedona_catchment_join(
        pings_path=args.pings,
        stores_path=args.stores,
        output_hits_path=args.output,
        catchment_radius_m=args.radius,
        repartition_count=args.partitions,
    )


if __name__ == "__main__":
    main()

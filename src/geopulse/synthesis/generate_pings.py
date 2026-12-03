"""Week 1: Massive mock mobile GPS ping dataset synthesis mimicking city movement.

Generates anonymized mobile device pings (`DeviceID`, `Lat`, `Long`, `Timestamp`)
across San Francisco commercial corridors with realistic diurnal traffic patterns:
- Morning commuter wave (07:00-10:00) along 5th St -> Market St (Store B & Store A overlap)
- Lunch & office peak (11:30-14:00) in Financial District, Embarcadero, and SoMa
- Evening neighborhood leisure spike (17:30-21:00) in Mission, Hayes Valley, and North Beach
- City-wide background pedestrian/transit movement
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from geopulse.config import GeoPulseConfig, load_config


@dataclass(frozen=True)
class MobilityCluster:
    """Spatial-temporal activity cluster representing a city movement pattern."""

    name: str
    lat: float
    lon: float
    spread_lat: float
    spread_lon: float
    peak_hour: float
    hour_std: float
    weight: float
    device_pool_start: int
    device_pool_size: int


def _build_city_clusters(stores_df: pd.DataFrame, unique_devices: int) -> list[MobilityCluster]:
    """Define realistic urban mobility clusters anchored to the retail network."""
    by_id = stores_df.set_index("store_id")

    # Shared commuter device pool between Store A and Store B (~30% overlap on 5th St corridor)
    commuter_pool = max(1000, int(unique_devices * 0.22))
    fidi_pool = max(1000, int(unique_devices * 0.20))
    evening_pool = max(1000, int(unique_devices * 0.25))
    soma_pool = max(800, int(unique_devices * 0.15))

    return [
        # Morning commuters walking 5th St past Store B toward Store A on Market St
        MobilityCluster(
            name="morning_corridor_store_a",
            lat=float(by_id.loc["STR-001", "latitude"]),
            lon=float(by_id.loc["STR-001", "longitude"]),
            spread_lat=0.0022,
            spread_lon=0.0025,
            peak_hour=8.5,
            hour_std=1.2,
            weight=0.18,
            device_pool_start=0,
            device_pool_size=commuter_pool,
        ),
        MobilityCluster(
            name="morning_corridor_store_b_5th_st",
            lat=float(by_id.loc["STR-002", "latitude"]),
            lon=float(by_id.loc["STR-002", "longitude"]),
            spread_lat=0.0020,
            spread_lon=0.0022,
            peak_hour=8.3,
            hour_std=1.1,
            weight=0.14,
            # Heavy overlap with Store A commuter pool to model ~30% cannibalization
            device_pool_start=int(commuter_pool * 0.35),
            device_pool_size=commuter_pool,
        ),
        # Financial District & Embarcadero office peak (morning + lunch)
        MobilityCluster(
            name="fidi_morning_office",
            lat=float(by_id.loc["STR-004", "latitude"]),
            lon=float(by_id.loc["STR-004", "longitude"]),
            spread_lat=0.0024,
            spread_lon=0.0028,
            peak_hour=9.0,
            hour_std=1.4,
            weight=0.11,
            device_pool_start=commuter_pool,
            device_pool_size=fidi_pool,
        ),
        MobilityCluster(
            name="embarcadero_ferry_arrival",
            lat=float(by_id.loc["STR-003", "latitude"]),
            lon=float(by_id.loc["STR-003", "longitude"]),
            spread_lat=0.0022,
            spread_lon=0.0026,
            peak_hour=8.2,
            hour_std=1.3,
            weight=0.09,
            device_pool_start=commuter_pool // 2,
            device_pool_size=fidi_pool,
        ),
        # Midday SoMa & Civic Center
        MobilityCluster(
            name="soma_tech_lunch",
            lat=float(by_id.loc["STR-007", "latitude"]),
            lon=float(by_id.loc["STR-007", "longitude"]),
            spread_lat=0.0025,
            spread_lon=0.0030,
            peak_hour=12.5,
            hour_std=1.8,
            weight=0.09,
            device_pool_start=commuter_pool + fidi_pool,
            device_pool_size=soma_pool,
        ),
        MobilityCluster(
            name="civic_center_daytime",
            lat=float(by_id.loc["STR-008", "latitude"]),
            lon=float(by_id.loc["STR-008", "longitude"]),
            spread_lat=0.0025,
            spread_lon=0.0028,
            peak_hour=13.0,
            hour_std=2.2,
            weight=0.07,
            device_pool_start=commuter_pool + fidi_pool,
            device_pool_size=soma_pool,
        ),
        # Evening neighborhood spikes (Mission, Hayes Valley, North Beach, Potrero)
        MobilityCluster(
            name="mission_evening_footfall",
            lat=float(by_id.loc["STR-006", "latitude"]),
            lon=float(by_id.loc["STR-006", "longitude"]),
            spread_lat=0.0028,
            spread_lon=0.0028,
            peak_hour=18.5,
            hour_std=2.0,
            weight=0.09,
            device_pool_start=commuter_pool + fidi_pool + soma_pool,
            device_pool_size=evening_pool,
        ),
        MobilityCluster(
            name="hayes_valley_evening",
            lat=float(by_id.loc["STR-005", "latitude"]),
            lon=float(by_id.loc["STR-005", "longitude"]),
            spread_lat=0.0022,
            spread_lon=0.0024,
            peak_hour=17.8,
            hour_std=2.1,
            weight=0.06,
            device_pool_start=commuter_pool + fidi_pool + soma_pool,
            device_pool_size=evening_pool,
        ),
        MobilityCluster(
            name="north_beach_evening",
            lat=float(by_id.loc["STR-011", "latitude"]),
            lon=float(by_id.loc["STR-011", "longitude"]),
            spread_lat=0.0024,
            spread_lon=0.0026,
            peak_hour=19.0,
            hour_std=1.9,
            weight=0.05,
            device_pool_start=commuter_pool + fidi_pool + soma_pool,
            device_pool_size=evening_pool,
        ),
        MobilityCluster(
            name="potrero_neighborhood",
            lat=float(by_id.loc["STR-010", "latitude"]),
            lon=float(by_id.loc["STR-010", "longitude"]),
            spread_lat=0.0022,
            spread_lon=0.0025,
            peak_hour=10.5,
            hour_std=3.2,
            weight=0.03,
            device_pool_start=0,
            device_pool_size=unique_devices,
        ),
    ]


def generate_mobile_pings(
    num_pings: int | None = None,
    output_parquet: Path | None = None,
    output_sample_csv: Path | None = None,
    seed: int | None = None,
    config: GeoPulseConfig | None = None,
) -> dict[str, object]:
    """Generate anonymized mobile GPS pings (`DeviceID`, `Lat`, `Long`, `Timestamp`).

    Returns summary metadata about the generated files and row counts.
    """
    cfg = config or load_config()
    total = num_pings if num_pings is not None else cfg.total_pings
    rng = np.random.default_rng(seed if seed is not None else cfg.seed)

    stores_path = cfg.path(cfg.raw["warehouse"]["stores_seed"])
    stores_df = pd.read_csv(stores_path)

    out_pq = output_parquet or cfg.path(cfg.raw["synthesis"]["output_parquet"])
    out_csv = output_sample_csv or cfg.path(cfg.raw["synthesis"]["output_csv_sample"])
    out_pq.parent.mkdir(parents=True, exist_ok=True)
    out_csv.parent.mkdir(parents=True, exist_ok=True)

    clusters = _build_city_clusters(stores_df, cfg.unique_devices)
    cluster_weight_sum = sum(c.weight for c in clusters)
    background_weight = max(0.05, 1.0 - cluster_weight_sum)

    counts = [int(total * c.weight) for c in clusters]
    background_count = total - sum(counts)

    bbox = cfg.bbox
    start_ts = np.datetime64(cfg.start_date, "s")
    num_days = cfg.num_days

    lat_parts: list[np.ndarray] = []
    lon_parts: list[np.ndarray] = []
    ts_parts: list[np.ndarray] = []
    dev_parts: list[np.ndarray] = []

    for cluster, n in zip(clusters, counts, strict=True):
        if n <= 0:
            continue
        lats = rng.normal(cluster.lat, cluster.spread_lat, size=n)
        lons = rng.normal(cluster.lon, cluster.spread_lon, size=n)
        lats = np.clip(lats, bbox["min_lat"], bbox["max_lat"])
        lons = np.clip(lons, bbox["min_lon"], bbox["max_lon"])

        days = rng.integers(0, num_days, size=n)
        hours = np.mod(rng.normal(cluster.peak_hour, cluster.hour_std, size=n), 24.0)
        secs = (days * 86400 + hours * 3600 + rng.integers(0, 60, size=n)).astype("timedelta64[s]")
        timestamps = start_ts + secs

        dev_ids = (cluster.device_pool_start + rng.integers(0, cluster.device_pool_size, size=n)) % cfg.unique_devices

        lat_parts.append(np.round(lats, 6))
        lon_parts.append(np.round(lons, 6))
        ts_parts.append(timestamps)
        dev_parts.append(dev_ids)

    if background_count > 0:
        bg_lats = rng.uniform(bbox["min_lat"], bbox["max_lat"], size=background_count)
        bg_lons = rng.uniform(bbox["min_lon"], bbox["max_lon"], size=background_count)
        bg_secs = rng.integers(0, num_days * 86400, size=background_count).astype("timedelta64[s]")
        bg_devs = rng.integers(0, cfg.unique_devices, size=background_count)

        lat_parts.append(np.round(bg_lats, 6))
        lon_parts.append(np.round(bg_lons, 6))
        ts_parts.append(start_ts + bg_secs)
        dev_parts.append(bg_devs)

    all_lats = np.concatenate(lat_parts)
    all_lons = np.concatenate(lon_parts)
    all_ts = np.concatenate(ts_parts)
    all_devs = np.concatenate(dev_parts)

    # Shuffle deterministically so raw files mirror unordered streaming arrival
    perm = rng.permutation(len(all_lats))
    all_lats = all_lats[perm]
    all_lons = all_lons[perm]
    all_ts = all_ts[perm]
    all_devs = all_devs[perm]

    device_strings = np.char.add("DEV-", np.char.zfill(all_devs.astype(str), 6))

    table = pa.table(
        {
            "DeviceID": pa.array(device_strings, type=pa.string()),
            "Lat": pa.array(all_lats, type=pa.float64()),
            "Long": pa.array(all_lons, type=pa.float64()),
            "Timestamp": pa.array(all_ts, type=pa.timestamp("s")),
        }
    )
    pq.write_table(table, out_pq, compression="snappy")

    sample_n = min(cfg.sample_pings, len(all_lats))
    sample_df = table.slice(0, sample_n).to_pandas()
    sample_df["Timestamp"] = sample_df["Timestamp"].dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    sample_df.to_csv(out_csv, index=False)

    return {
        "total_pings": len(all_lats),
        "unique_devices_sampled": int(len(np.unique(all_devs))),
        "background_weight": round(background_weight, 4),
        "output_parquet": str(out_pq),
        "output_sample_csv": str(out_csv),
        "parquet_size_mb": round(out_pq.stat().st_size / (1024 * 1024), 2),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate GeoPulse synthetic mobile GPS pings.")
    parser.add_argument("--num-pings", type=int, default=None, help="Total pings to generate.")
    parser.add_argument("--seed", type=int, default=None, help="Random seed.")
    args = parser.parse_args()

    stats = generate_mobile_pings(num_pings=args.num_pings, seed=args.seed)
    print(
        f"Generated {stats['total_pings']:,} pings ({stats['unique_devices_sampled']:,} unique devices) -> "
        f"{stats['output_parquet']} ({stats['parquet_size_mb']} MB) & sample {stats['output_sample_csv']}"
    )


if __name__ == "__main__":
    main()

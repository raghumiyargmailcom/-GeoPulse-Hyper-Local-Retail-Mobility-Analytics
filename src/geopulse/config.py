"""Configuration loader for GeoPulse."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_CONFIG_PATH = PROJECT_ROOT / "config" / "geopulse.yaml"


@dataclass(frozen=True)
class GeoPulseConfig:
    """Typed wrapper around ``config/geopulse.yaml``."""

    raw: dict[str, Any]
    root: Path = PROJECT_ROOT

    @property
    def total_pings(self) -> int:
        return int(self.raw["synthesis"]["total_pings"])

    @property
    def sample_pings(self) -> int:
        return int(self.raw["synthesis"]["sample_pings"])

    @property
    def unique_devices(self) -> int:
        return int(self.raw["synthesis"]["unique_devices"])

    @property
    def seed(self) -> int:
        return int(self.raw["synthesis"]["seed"])

    @property
    def start_date(self) -> str:
        return str(self.raw["synthesis"]["start_date"])

    @property
    def num_days(self) -> int:
        return int(self.raw["synthesis"]["num_days"])

    @property
    def bbox(self) -> dict[str, float]:
        return {k: float(v) for k, v in self.raw["synthesis"]["bounding_box"].items()}

    @property
    def catchment_radius_meters(self) -> float:
        return float(self.raw["spatial"]["catchment_radius_meters"])

    def path(self, rel_path: str) -> Path:
        return self.root / rel_path


def load_config(config_path: Path | None = None) -> GeoPulseConfig:
    """Load YAML configuration from disk."""
    target = config_path or DEFAULT_CONFIG_PATH
    with target.open("r", encoding="utf-8") as fh:
        data = yaml.safe_load(fh)
    return GeoPulseConfig(raw=data)

"""Configuration loading and table naming."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

_UNIT_DIVISORS = {"GIB": 1024**3, "GB": 1_000_000_000}
MIB = 1024**2


@dataclass(frozen=True)
class Config:
    raw: dict[str, Any]

    def __getitem__(self, key: str) -> Any:
        return self.raw[key]

    @property
    def thr(self) -> dict[str, Any]:
        return self.raw["thresholds"]

    @property
    def unit_divisor(self) -> int:
        unit = str(self.raw["volume_unit"]).upper()
        if unit not in _UNIT_DIVISORS:
            raise ValueError(f"volume_unit must be GiB or GB, got {self.raw['volume_unit']!r}")
        return _UNIT_DIVISORS[unit]

    def table(self, layer: str, name: str) -> str:
        """Fully qualified Unity Catalog name, e.g. fraudvision_dev.silver.daily_usage."""
        return f"{self.raw['catalog']}.{self.raw['schemas'][layer]}.{name}"


def load_config(path: str | Path, catalog: str | None = None) -> Config:
    with open(path, encoding="utf-8") as fh:
        raw = yaml.safe_load(fh)
    if catalog and catalog != raw["catalog"]:
        old, raw["catalog"] = raw["catalog"], catalog
        # keep volume paths consistent with the catalog override
        src = raw["source"]
        for key in ("path", "checkpoint_path"):
            src[key] = src[key].replace(f"/Volumes/{old}/", f"/Volumes/{catalog}/")
    return Config(raw)

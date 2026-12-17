"""Package (offer) names. The data stores codes such as C_2070000076; people read names."""

from __future__ import annotations

import re

import pandas as pd

_PREFIX = re.compile(r"^POP_(?:PO|SO_[A-Z])_SLT_")


def pretty(raw: str) -> str:
    """POP_PO_SLT_FIBRE_WebFamilyPlus -> 'FIBRE WebFamilyPlus'; POP_SO_A_SLT_Extra_GB -> 'Extra GB'."""
    text = _PREFIX.sub("", str(raw)).replace("_", " ").strip()
    return text or str(raw)


class OfferNames:
    """Two-way code <-> display name lookup. Unknown values pass through unchanged."""

    def __init__(self, pairs: pd.DataFrame | None = None) -> None:
        self._name: dict[str, str] = {}
        self._code: dict[str, str] = {}
        if pairs is None or pairs.empty:
            return
        for code, raw in sorted(zip(pairs["offer_code"].astype(str), pairs["offer_name"].astype(str))):
            name = pretty(raw)
            if name in self._code:  # two codes with the same readable name: keep them apart
                name = f"{name} ({code})"
            self._name[code], self._code[name] = name, code

    def name(self, code):
        return self._name.get(code, code) if isinstance(code, str) else code

    def code(self, name: str) -> str:
        return self._code.get(name, name)

    def codes(self, names) -> tuple[str, ...]:
        return tuple(self.code(n) for n in names)

    def rename(self, df: pd.DataFrame, *columns: str) -> pd.DataFrame:
        if not self._name or df.empty:
            return df
        out = df.copy()
        for col in columns:
            if col in out.columns:
                out[col] = out[col].map(self.name)
        return out

    def __len__(self) -> int:
        return len(self._name)

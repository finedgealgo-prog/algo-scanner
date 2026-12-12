"""Sector filter for backtests. Same sector source as EOD scoring (stocks list `industry`)."""
from __future__ import annotations

from typing import Any


def symbols_in_sectors(symbols: list[str], sectors: Any) -> list[str]:
    """Keep the symbols that belong to the selected sectors. Nothing selected = all sectors."""
    from scanner.service import _load_meta, _normalize_list_payload

    selected = _normalize_list_payload(sectors)
    if not selected:
        return list(symbols)
    meta = _load_meta([], selected, symbols_override=[str(s).strip() for s in symbols])
    keep = set() if meta.empty else set(meta["symbol"])
    result = [s for s in symbols if str(s).strip() in keep]
    if not result:
        raise ValueError("No stocks in the selected universe belong to the selected sector(s).")
    return result


def add_sectors(portfolio: Any) -> Any:
    """Puts each holding's sector on a portfolio detail response ("investments")."""
    from features.mongo_data import MongoData
    from scanner.service import STOCKS_COLLECTION

    rows = portfolio.get("investments") if isinstance(portfolio, dict) else None
    if not rows:
        return portfolio
    symbols = list({str(r.get("symbol") or "").strip() for r in rows})
    found = MongoData()._db[STOCKS_COLLECTION].find({"symbol": {"$in": symbols}}, {"_id": 0, "symbol": 1, "industry": 1})
    sector = {str(s.get("symbol")).strip(): str(s.get("industry") or "").strip() for s in found}
    for row in rows:
        row["sector"] = sector.get(str(row.get("symbol") or "").strip()) or row.get("sector") or ""
    return portfolio

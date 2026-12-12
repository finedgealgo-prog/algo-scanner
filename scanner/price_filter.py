"""
price_filter.py
───────────────
A strategy's stock price filter (min / max share price). It is part of the strategy:
the same bounds apply when scoring, at every rebalance of a backtest, and at every
live rebalance of a saved portfolio.

It limits what can be BOUGHT. A stock already held is not sold because its price left
the range; it is sold only when its rank falls past the exit rank.

Settings: price_filter_status (the on/off switch) with min_price / stock_price_min and
max_price / stock_price_max. 0 or empty means that side has no limit.
"""

from __future__ import annotations

from typing import Any


def _positive(*values: Any) -> float | None:
    for value in values:
        try:
            number = float(value)
        except (TypeError, ValueError):
            continue
        if number > 0:
            return number
    return None


def price_bounds(settings: dict[str, Any], require_enabled: bool = False) -> tuple[float | None, float | None]:
    """(min_price, max_price); None = no limit on that side.

    Switch off → no limits. Switch not sent (older callers) → the bounds apply as sent,
    unless require_enabled: saved portfolios only filter when the switch was saved as on.
    """
    status = settings.get("price_filter_status")
    if status is False or (require_enabled and status is not True):
        return None, None
    return (
        _positive(settings.get("min_price"), settings.get("stock_price_min")),
        _positive(settings.get("max_price"), settings.get("stock_price_max")),
    )


def rank_with_price_filter(
    rows: list[dict[str, Any]],
    min_price: float | None,
    max_price: float | None,
    held: set[str],
) -> list[dict[str, Any]]:
    """Re-rank scored stocks for a rebalance: keep those priced in range, plus every held
    stock whatever its price. `rows` need symbol, last_price and rank."""
    if min_price is None and max_price is None:
        return rows

    def eligible(row: dict[str, Any]) -> bool:
        if str(row.get("symbol") or "").strip() in held:
            return True
        price = float(row.get("last_price") or 0)
        return (min_price is None or price >= min_price) and (max_price is None or price <= max_price)

    pool = sorted((row for row in rows if eligible(row)), key=lambda row: row.get("rank") or 0)
    return [{**row, "rank": rank} for rank, row in enumerate(pool, start=1)]

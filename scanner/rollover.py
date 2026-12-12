"""
rollover.py
───────────
"Stock rollover": when a stock that should be bought costs more than its share of the
cash (not even 1 share), its slot passes to the next ranked stock that is affordable:
rank 11, 12, 13 … down the ranking until every slot is filled. (Stocks past the exit rank are
tried only after the ones inside it, and would be sold again at the next rebalance.)
"""

from __future__ import annotations

from typing import Any, Callable, Collection


def roll_over(
    candidates: list[Any],
    ranked: list[Any],
    cash: float,
    price_of: Callable[[Any], float | None],
    held: Collection[Any],
) -> list[Any]:
    """The symbols to buy instead of `candidates`, same count.

    candidates: what would be bought without rollover, best first
    ranked:     every ranked symbol, best first (rank order puts the ones inside the exit rank first)
    Each slot gets cash / len(candidates), exactly as without rollover. If not enough
    affordable stocks exist, the remaining slots keep their original (unbuyable) candidate.
    """
    need = len(candidates)
    if not need or cash <= 0:
        return candidates
    slot = cash / need

    def affordable(symbol: Any) -> bool:
        price = price_of(symbol)
        return bool(price) and 0 < price <= slot

    pool = candidates + [s for s in ranked if s not in candidates and s not in held]
    chosen = [s for s in pool if affordable(s)][:need]
    chosen += [s for s in candidates if s not in chosen][: need - len(chosen)]
    return chosen

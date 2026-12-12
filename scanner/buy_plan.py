"""
buy_plan.py
───────────
How cash is split across new stocks. The ONE place for this rule: the EOD Score page, the backtest
and the live Rebalance button all buy the same way.

  1. every candidate gets the same budget (cash / number of candidates) and buys whole shares
  2. cash left over from those budgets buys ONE share of a candidate whose own budget fell short,
     in rank order, while the leftover covers it. (With "reuse leftover cash" on it buys as many
     shares as the leftover allows.)
  3. a candidate that still cannot be bought is skipped.

With Stock Rollover on, scanner/rollover.py first swaps candidates whose single share is dearer than
their budget for the next ranked stocks that fit, so fewer end up skipped.
"""
from __future__ import annotations

from typing import Any, Callable, Sequence


def plan_buys(
    candidates: Sequence[Any],
    price_of: Callable[[Any], float | None],
    cash: float,
    *,
    reuse_leftover: bool = False,
    cost: float = 1.0,
    flat: float = 0.0,
) -> tuple[list[tuple[Any, int, float]], list[tuple[Any, float]]]:
    """(bought, skipped). bought = [(candidate, quantity, price)] in the order they are bought,
    skipped = [(candidate, price)] for those that could not be bought.

    cost: what 1 rupee of shares costs once percentage charges are added (1.0 = no charges)
    flat: rupees every order costs whatever its size (brokerage and the GST on it)
    """
    if not candidates or cash <= 0:
        return [], []
    budget = cash / len(candidates)
    bought: list[tuple[Any, int, float]] = []
    skipped: list[tuple[Any, float]] = []
    leftover = 0.0
    for item in candidates:
        price = price_of(item)
        if not price or price <= 0:
            continue  # no price: it cannot be bought and is not counted as a short budget
        qty = int(max(budget - flat, 0) // (price * cost))
        if qty > 0:
            bought.append((item, qty, float(price)))
            leftover += budget - qty * price * cost - flat
        else:
            skipped.append((item, float(price)))
            leftover += budget
    still_skipped: list[tuple[Any, float]] = []
    for item, price in skipped:
        if leftover < price * cost + flat:
            still_skipped.append((item, price))
            continue
        qty = int(max(leftover - flat, 0) // (price * cost)) if reuse_leftover else 1
        bought.append((item, qty, price))
        leftover -= qty * price * cost + flat
    return bought, still_skipped


def skip_reason(price: float, budget: float, leftover: float | None = None, rollover: bool = False) -> str:
    """Why a stock was not bought, in words the portfolio page can show."""
    if not price or price <= 0:
        return "No price is available for this stock, so it cannot be bought."
    cash = f" The cash left after buying the other stocks is ₹{leftover:,.2f}, which is also less than one share." if leftover is not None else ""
    fix = (" Stock Rollover is on, but there are not enough affordable stocks in the ranking to replace it."
           if rollover else " Turn on Stock Rollover to buy the next ranked stock instead.")
    return f"One share costs ₹{price:,.2f}, but each stock's budget is only ₹{budget:,.2f}.{cash}{fix}"

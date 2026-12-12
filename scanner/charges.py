"""
Trading costs for a backtest, worked out the way Zerodha Kite bills equity delivery on NSE.
Rates from https://zerodha.com/charges (checked December 2026).

The user sets brokerage (rupees per order; Kite delivery is 0) and slippage. Everything else
is fixed by the government, the exchange or the depository:

  STT                 0.1%      buy and sell     (not charged on a gold ETF)
  NSE transaction     0.00307%  buy and sell
  SEBI                Rs 10 per crore, buy and sell
  Stamp duty          0.015%    buy
  GST                 18% of brokerage + transaction charge + SEBI
  DP charge           Rs 15.34  per stock sold, whatever the quantity (GST included)

Capital gains tax is NOT included: it depends on the investor's yearly total.
"""
from __future__ import annotations

from typing import Any

STT = 0.001
EXCHANGE = 0.0000307
SEBI = 0.000001
STAMP_DUTY = 0.00015
GST = 0.18
DP_CHARGE = 15.34

PARTS = ("brokerage", "stt", "exchange", "sebi", "stamp_duty", "gst", "dp", "slippage")


def charge_settings(payload: dict[str, Any]) -> dict[str, float] | None:
    """The user's cost settings, or None when charges are switched off."""
    if not payload.get("charges_status"):
        return None
    out = {}
    for name, limit in (("brokerage_per_order", 1000), ("slippage_percent", 5)):
        value = payload.get(name)
        value = float(0 if value in (None, "") else value)
        if not 0 <= value <= limit:
            raise ValueError(f"{name.replace('_', ' ')} must be between 0 and {limit}.")
        out[name] = value
    return out


def trade_charges(settings: dict[str, float] | None, value: float, buying: bool,
                  is_etf: bool = False) -> dict[str, float]:
    """Rupees of each cost on one order worth `value`. Empty when charges are off."""
    if settings is None:
        return {}
    brokerage = settings.get("brokerage_per_order", 0.0)
    exchange = value * EXCHANGE
    sebi = value * SEBI
    return {
        "brokerage": brokerage,
        "stt": 0.0 if is_etf else value * STT,
        "exchange": exchange,
        "sebi": sebi,
        "stamp_duty": value * STAMP_DUTY if buying else 0.0,
        "gst": GST * (brokerage + exchange + sebi),
        "dp": 0.0 if buying else DP_CHARGE,
        "slippage": value * settings.get("slippage_percent", 0.0) / 100,
    }


def buy_cost_factor(settings: dict[str, float] | None, is_etf: bool = False) -> float:
    """What 1 rupee of shares costs once the percentage charges on a buy are added."""
    if settings is None:
        return 1.0
    without_brokerage = {**settings, "brokerage_per_order": 0.0}
    return 1.0 + sum(trade_charges(without_brokerage, 1.0, True, is_etf).values())


def buy_flat_cost(settings: dict[str, float] | None) -> float:
    """Rupees every buy order costs whatever its size: brokerage and the GST on it."""
    return 0.0 if settings is None else settings.get("brokerage_per_order", 0.0) * (1 + GST)

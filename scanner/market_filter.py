"""
Market regime filter: one indicator on an index, on weekly or monthly candles.

A candle's signal is only known once the candle has closed, so it takes effect on the first
trading day of the NEXT week / month. Using it any earlier would let a backtest see the future.
"""
from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd

TIMEFRAMES = {"weekly": ("W-MON", pd.Timedelta(days=7)), "monthly": ("MS", pd.offsets.MonthBegin(1))}

DEFAULTS: dict[str, dict[str, float]] = {
    "supertrend": {"atr_period": 1, "multiplier": 2.5},
    "ma": {"period": 30},
    "rsi": {"period": 14, "level": 50},
    "macd": {"fast": 12, "slow": 26, "signal": 9},
}
WHOLE_NUMBERS = {"atr_period", "period", "fast", "slow", "signal"}


def clean_params(indicator: str, params: dict[str, Any] | None) -> dict[str, float]:
    """The indicator's values, defaults filled in. Raises ValueError on anything unusable."""
    if indicator not in DEFAULTS:
        raise ValueError(f"Unsupported market filter indicator: {indicator}")
    out = {}
    for name, default in DEFAULTS[indicator].items():
        raw = (params or {}).get(name)
        try:
            value = float(default if raw in (None, "") else raw)
        except (TypeError, ValueError):
            raise ValueError(f"Market filter {name} must be a number.") from None
        if not 0 < value <= 500:
            raise ValueError(f"Market filter {name} must be between 0 and 500.")
        if name in WHOLE_NUMBERS:
            if value != int(value):
                raise ValueError(f"Market filter {name} must be a whole number.")
            value = int(value)
        out[name] = value
    if indicator == "macd" and out["fast"] >= out["slow"]:
        raise ValueError("Market filter MACD fast must be smaller than slow.")
    if indicator == "rsi" and out["level"] >= 100:
        raise ValueError("Market filter RSI level must be below 100.")
    return out


def candles(daily: pd.DataFrame, timeframe: str) -> pd.DataFrame:
    """Weekly / monthly candles, each labelled with the first date of its period."""
    rule = TIMEFRAMES[timeframe][0]
    return daily.resample(rule, label="left", closed="left").agg(
        {"i_open_price": "first", "i_high_price": "max", "i_low_price": "min", "i_close_price": "last"}
    ).dropna()


def candle_signals(daily: pd.DataFrame, indicator: str, timeframe: str, p: dict[str, float]) -> pd.Series:
    """"Buy" / "Sell" for every candle that has enough history behind it."""
    bars = candles(daily, timeframe)
    close = bars["i_close_price"]

    if indicator == "supertrend":
        from scanner.backtest_engine import compute_weekly_supertrend_fast
        rule = TIMEFRAMES[timeframe][0]
        result = compute_weekly_supertrend_fast(daily, p["atr_period"], p["multiplier"], rule=rule)
        return result["signal"]

    if indicator == "ma":
        average = close.rolling(p["period"]).mean()
        up, ready = close > average, average.notna()
    elif indicator == "rsi":
        change = close.diff()
        # Wilder's smoothing, the usual RSI
        smooth = {"alpha": 1 / p["period"], "adjust": False, "min_periods": p["period"]}
        gain = change.clip(lower=0).ewm(**smooth).mean()
        loss = (-change.clip(upper=0)).ewm(**smooth).mean()
        rsi = 100 - 100 / (1 + gain / loss)
        up, ready = rsi >= p["level"], rsi.notna()
    else:
        line = close.ewm(span=p["fast"], adjust=False).mean() - close.ewm(span=p["slow"], adjust=False).mean()
        up = line > line.ewm(span=p["signal"], adjust=False).mean()
        ready = pd.Series(np.arange(len(close)) >= p["slow"], index=close.index)
    return pd.Series(np.where(up, "Buy", "Sell"), index=close.index)[ready]


def regime_signals(daily: pd.DataFrame, indicator: str, timeframe: str,
                   params: dict[str, Any] | None = None) -> dict[pd.Timestamp, str]:
    """{trading day the decision is taken: "Buy" / "Sell"}"""
    indicator = str(indicator or "supertrend").lower()
    timeframe = str(timeframe or "weekly").lower()
    if timeframe not in TIMEFRAMES:
        raise ValueError(f"Market filter timeframe must be one of {list(TIMEFRAMES)}.")
    if daily.empty:
        return {}
    step = TIMEFRAMES[timeframe][1]
    out: dict[pd.Timestamp, str] = {}
    for start, signal in candle_signals(daily, indicator, timeframe, clean_params(indicator, params)).items():
        position = daily.index.searchsorted(start + step)  # first trading day after the candle closed
        if position < len(daily.index):
            out[daily.index[position]] = signal
    return out

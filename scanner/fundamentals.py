"""
Company fundamentals API, read from the parquet files written by shared/fetch_fundamentals.py
(parquet_data/scanner_fundamentals/by_symbol/<SYMBOL>.parquet). A symbol appears here as soon
as its file exists; a changed file is re-read on its mtime, so no restart is needed.
"""
from __future__ import annotations

from functools import lru_cache
from typing import Any

import pandas as pd
from fastapi import APIRouter, Depends, HTTPException
from features.auth import require_current_user

import parquet_store

DATA_DIR = parquet_store.PARQUET_DIR.parent / "scanner_fundamentals"
SYMBOL_DIR = DATA_DIR / "by_symbol"

# banks and NBFCs file under different tags, so each figure has fallbacks
REVENUE = ("RevenueFromOperations", "InterestEarned", "Income")
PROFIT = ("ProfitLossForPeriod", "ProfitLossForThePeriod", "ProfitLossFromOrdinaryActivitiesAfterTax")
EPS = ("BasicEarningsLossPerShareFromContinuingAndDiscontinuedOperations",
       "BasicEarningsPerShareAfterExtraordinaryItems", "BasicEarningsPerShareBeforeExtraordinaryItems")

router = APIRouter(prefix="/fundamentals", dependencies=[Depends(require_current_user)])


@lru_cache(maxsize=64)
def _read(path: str, mtime: float) -> pd.DataFrame:
    return pd.read_parquet(path)


def _load(path) -> pd.DataFrame:
    return _read(str(path), path.stat().st_mtime)


@lru_cache(maxsize=2000)
def _company_info(path: str, mtime: float) -> dict[str, Any]:
    df = pd.read_parquet(path, columns=["h_symbol", "company_name", "industry", "isin", "period_end"])

    def first(col):
        values = df[col].dropna()
        return str(values.iloc[0]) if len(values) else None

    return {
        "symbol": first("h_symbol"),
        "name": first("company_name"),
        "industry": first("industry"),
        "isin": first("isin"),
        "quarters": int(df["period_end"].nunique()),
        "from": df["period_end"].min().strftime("%Y-%m-%d"),
        "to": df["period_end"].max().strftime("%Y-%m-%d"),
    }


def _extra(name: str, symbol: str) -> pd.DataFrame:
    """Rows for one symbol from a file in DATA_DIR; empty if that file hasn't been built."""
    path = DATA_DIR / f"{name}.parquet"
    if not path.exists():
        return pd.DataFrame()
    df = _load(path)
    return df[df["h_symbol"] == symbol] if len(df) else df


def _with_sector(info: dict[str, Any]) -> dict[str, Any]:
    rows = _extra("company_info", info["symbol"])
    if rows.empty:
        return {**info, "sector": None}
    row = rows.iloc[0]
    return {**info, "sector": row["sector"], "industry": row["industry"] or info["industry"]}


def _day(value) -> str | None:
    return None if pd.isna(value) else value.strftime("%Y-%m-%d")


def _shareholding(symbol: str) -> list[dict[str, Any]]:
    rows = _extra("shareholding", symbol)
    if rows.empty:
        return []
    rows = rows.dropna(subset=["period_end"]).sort_values(["period_end", "announced_date"])
    rows = rows.drop_duplicates("period_end", keep="last")
    return [{"period_end": _day(r.period_end), "promoter_pct": _number(r.promoter_pct), "public_pct": _number(r.public_pct)}
            for r in rows.iloc[::-1].itertuples()]


def _corporate_actions(symbol: str) -> list[dict[str, Any]]:
    rows = _extra("corporate_actions", symbol)
    if rows.empty:
        return []
    return [{"ex_date": _day(r.ex_date), "subject": r.subject}
            for r in rows.sort_values("ex_date", ascending=False).itertuples()]


def _number(value) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if number == number else None


def _pick(values: dict, names) -> float | None:
    for name in names:
        number = _number(values.get(name))
        if number is not None:
            return number
    return None


def _periods(df: pd.DataFrame) -> list[dict[str, Any]]:
    """One entry per quarter, newest first. A later (revised) filing overrides an earlier one."""
    periods = []
    for period_end, group in df.groupby("period_end"):
        group = group.sort_values("announced_date", kind="stable")

        def values_of(contexts):
            rows = group[group["context"].isin(contexts)]
            return dict(zip(rows["field"], rows["value"]))

        values = values_of(["OneD", "OneI"])  # the quarter + balance sheet on its last day
        year_to_date = values_of(["FourD"])   # cash flow is reported this way
        latest = group.iloc[-1]
        periods.append({
            "period_end": period_end.strftime("%Y-%m-%d"),
            "announced_date": None if pd.isna(latest["announced_date"]) else latest["announced_date"].strftime("%Y-%m-%d"),
            "filing_url": latest["xbrl_url"],
            "derived": "derived" in group and bool(group["derived"].eq(True).all()),
            "values": values,
            "year_to_date": year_to_date,
            "revenue": _pick(values, REVENUE),
            "net_profit": _pick(values, PROFIT),
            "eps": _pick(values, EPS),
        })
    return periods[::-1]


def _latest_close(symbol: str) -> tuple[float | None, str | None]:
    rows = parquet_store.load_stock_closes([symbol], "2019-01-01", pd.Timestamp.today())
    if rows.empty:
        return None, None
    last = rows.iloc[-1]
    return _number(last["ch_closing_price"]), last["ch_timestamp"].strftime("%Y-%m-%d")


def _summary(periods: list[dict], price: float | None) -> dict[str, Any]:
    """Headline ratios. Anything that needs data we don't have stays None."""
    latest = periods[0]
    by_date = {p["period_end"]: p for p in periods}

    last_four = periods[:4]
    span = (pd.Timestamp(last_four[0]["period_end"]) - pd.Timestamp(last_four[-1]["period_end"])).days
    profits = [p["net_profit"] for p in last_four]
    ttm_profit = sum(profits) if len(last_four) == 4 and span < 300 and None not in profits else None

    year_ago_date = (pd.Timestamp(latest["period_end"]) - pd.DateOffset(years=1) + pd.offsets.MonthEnd(0))
    year_ago = by_date.get(year_ago_date.strftime("%Y-%m-%d"))

    def growth(key):
        if not year_ago or latest[key] is None or not year_ago[key] or year_ago[key] <= 0:
            return None
        return (latest[key] / year_ago[key] - 1) * 100

    paid_up = _pick(latest["values"], ("PaidUpValueOfEquityShareCapital",))
    face = _pick(latest["values"], ("FaceValueOfEquityShareCapital",))
    shares = paid_up / face if paid_up and face else None
    market_cap = shares * price if shares and price else None

    equity = borrowings = None
    for p in periods:  # balance sheet only comes every half year
        equity = _pick(p["values"], ("Equity",))
        if equity is not None:
            borrowings = _pick(p["values"], ("Borrowings",))
            if borrowings is None:
                parts = [_pick(p["values"], (f,)) for f in ("BorrowingsCurrent", "BorrowingsNoncurrent")]
                if any(x is not None for x in parts):
                    borrowings = sum(x or 0 for x in parts)
            break

    return {
        "market_cap": market_cap,
        "pe": market_cap / ttm_profit if market_cap and ttm_profit and ttm_profit > 0 else None,
        "ttm_profit": ttm_profit,
        "roe": ttm_profit / equity * 100 if ttm_profit is not None and equity and equity > 0 else None,
        "debt_to_equity": borrowings / equity if borrowings is not None and equity and equity > 0 else None,
        "revenue_growth_yoy": growth("revenue"),
        "profit_growth_yoy": growth("net_profit"),
    }


@router.get("/companies")
def fundamentals_companies() -> dict[str, Any]:
    files = sorted(SYMBOL_DIR.glob("*.parquet"))
    return {"status": "success", "items": [_with_sector(_company_info(str(f), f.stat().st_mtime)) for f in files]}


@router.get("/company/{symbol}")
def fundamentals_company(symbol: str, basis: str = "") -> dict[str, Any]:
    # match against the files on disk rather than building a path from user input
    path = next((f for f in SYMBOL_DIR.glob("*.parquet") if f.stem == symbol.upper()), None)
    if path is None:
        raise HTTPException(status_code=404, detail=f"No fundamentals stored for {symbol}")
    df = _load(path)
    derived = _extra("derived_quarters", path.stem)  # quarters NSE has no filing for
    if not derived.empty:
        df = pd.concat([df, derived], ignore_index=True)

    # newest first; Consolidated preferred when both are equally current
    newest = df.groupby("consolidated")["period_end"].max()
    bases = sorted(newest.index, key=lambda b: (newest[b], b == "Consolidated"), reverse=True)
    chosen = basis if basis in bases else bases[0]

    periods = _periods(df[df["consolidated"] == chosen])
    price, price_date = _latest_close(path.stem)
    return {
        "status": "success",
        "company": _with_sector(_company_info(str(path), path.stat().st_mtime)),
        "shareholding": _shareholding(path.stem),
        "corporate_actions": _corporate_actions(path.stem),
        "bases": bases,
        "basis": chosen,
        "price": price,
        "price_date": price_date,
        "summary": _summary(periods, price),
        "periods": periods,
    }

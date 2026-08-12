"""
backfill_bees_historical_data.py
─────────────────────────────────
One-off backfill: daily OHLCV history (2018-01-01 -> 2026-08-08) for a fixed
list of Dhan security ids, straight from Dhan's /v2/charts/historical
(via common.historical_data.fetch_dhan_daily_candles, which already handles
rate-limiting/retry through features.broker_gateway.wait_for_dhan_slot), into
MongoDB stock_data.scanner_bees_historical_data.

Security ids/exchange below were resolved from Dhan's own scrip master
(https://images.dhan.co/api-data/api-scrip-master.csv) against the secid
values in the web.dhan.co/Charts URLs this was requested for.

Document shape mirrors scanner/service.py's index-quote docs (i_symbol,
ih_timestamp, i_open_price, ...) rather than the stock-history shape
(h_symbol, ch_timestamp, ...), per explicit request.

Usage:
    python backfill_bees_historical_data.py
"""

from __future__ import annotations

import calendar
from datetime import datetime, timedelta
from typing import Any

from pymongo import ASCENDING, MongoClient, UpdateOne

from common.historical_data import DHAN_HISTORICAL_CHUNK_DAYS, fetch_dhan_daily_candles

MONGO_URI = "mongodb://localhost:27017"
DB_NAME = "stock_data"
COLLECTION = "scanner_bees_historical_data"

FROM_DATE = datetime(2018, 1, 1)
TO_DATE = datetime(2026, 8, 8)

SECURITIES = [
    {"security_id": "8506", "exchange": "NSE", "exchange_segment": "NSE_EQ", "symbol": "midcap150_bees"},
    {"security_id": "10576", "exchange": "NSE", "exchange_segment": "NSE_EQ", "symbol": "nifty_bees"},
    {"security_id": "22832", "exchange": "NSE", "exchange_segment": "NSE_EQ", "symbol": "smallcap_bees"},
    {"security_id": "18284", "exchange": "NSE", "exchange_segment": "NSE_EQ", "symbol": "hngsng_bees"},
]


def _load_dhan_access_token(db) -> str:
    cfg = db["kite_market_config"].find_one({"broker": "dhan"}) or {}
    token = str(cfg.get("access_token") or "").strip()
    if not token:
        raise SystemExit("No Dhan access token found in kite_market_config (broker=dhan) — log in to Dhan first.")
    return token


def _fetch_all_candles(access_token: str, security_id: str, exchange_segment: str) -> list[dict[str, Any]]:
    """Stitches Dhan's <=365-day-per-call /v2/charts/historical windows across
    the full FROM_DATE..TO_DATE span. Loop bound is `< TO_DATE`, not `<=`,
    since Dhan 400s on a zero-width fromDate==toDate request — the same
    boundary case documented in signal_builder/stock_historical/service.py's
    _fetch_dhan_daily_history_chunked.

    A chunk that lands entirely before the security's own listing date 400s
    with DH-907 "no data present" (confirmed by direct testing against
    midcap150_bees/smallcap_bees, both listed well after 2018) — that's
    skipped as an empty chunk rather than aborting the whole fetch, since
    later chunks (once the fund actually existed) are still valid.
    """
    candles: list[dict[str, Any]] = []
    current_from = FROM_DATE
    while current_from < TO_DATE:
        current_to = min(current_from + timedelta(days=DHAN_HISTORICAL_CHUNK_DAYS - 1), TO_DATE)
        try:
            batch = fetch_dhan_daily_candles(access_token, security_id, exchange_segment, "EQUITY", current_from, current_to)
        except Exception as exc:
            if "DH-907" in str(exc):
                print(f"   no data for {current_from:%Y-%m-%d} -> {current_to:%Y-%m-%d} (not listed yet), skipping")
                batch = []
            else:
                raise
        candles.extend(batch)
        if batch:
            print(f"   fetched {len(batch)} candles for {current_from:%Y-%m-%d} -> {current_to:%Y-%m-%d} (total {len(candles)})")
        current_from = current_to + timedelta(days=1)
    candles.sort(key=lambda c: c["date"])
    return candles


def _to_docs(symbol: str, candles: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Index-quote-style doc shape (see scanner/service.py's
    _transform_scanner_daily_index_quote) — i_ch is the percent change vs the
    prior trading day's close (0.0 on the very first record, since there's no
    prior close to compare against), i_previous_close falls back to the same
    day's own close on that same first record.
    """
    docs = []
    previous_close: float | None = None
    for c in candles:
        close = float(c.get("close") or 0)
        change_pct = 0.0
        if previous_close and previous_close > 0:
            change_pct = round(((close - previous_close) / previous_close) * 100.0, 2)
        docs.append({
            "i_symbol": symbol,
            "ih_timestamp": c["date"].strftime("%Y-%m-%d"),
            "i_open_price": float(c.get("open") or 0),
            "i_high_price": float(c.get("high") or 0),
            "i_low_price": float(c.get("low") or 0),
            "i_last_traded_price": close,
            "i_close_price": close,
            "i_previous_close": previous_close if previous_close is not None else close,
            "i_volume": int(c.get("volume") or 0),
            "i_ch": change_pct,
            "i_unix_timestamp": calendar.timegm(c["date"].utctimetuple()),
        })
        previous_close = close
    return docs


def main() -> None:
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    db = client[DB_NAME]
    access_token = _load_dhan_access_token(db)

    col = db[COLLECTION]
    col.drop()
    col.create_index([("i_symbol", ASCENDING), ("ih_timestamp", ASCENDING)], unique=True)

    for sec in SECURITIES:
        print(f"\n{sec['symbol']} ({sec['exchange']}:{sec['security_id']}) ...")
        try:
            candles = _fetch_all_candles(access_token, sec["security_id"], sec["exchange_segment"])
        except Exception as exc:
            print(f"   ERROR fetching {sec['symbol']}: {exc}")
            continue

        docs = _to_docs(sec["symbol"], candles)
        if not docs:
            print("   no candles returned, skipping")
            continue

        ops = [
            UpdateOne({"i_symbol": d["i_symbol"], "ih_timestamp": d["ih_timestamp"]}, {"$set": d}, upsert=True)
            for d in docs
        ]
        result = col.bulk_write(ops, ordered=False)
        print(
            f"   upserted {result.upserted_count}, matched {result.matched_count} "
            f"({len(docs)} candles total, {docs[0]['ih_timestamp']} -> {docs[-1]['ih_timestamp']})"
        )

    print("\nDone.")


if __name__ == "__main__":
    main()

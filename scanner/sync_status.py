"""Per-date view of the scanner data sync, for the admin / sub-admin "Sync Status" page.

For every date: how many stocks (scanner_stock_historical_data) and how many index rows
(scanner_index_historical_data) are saved, against what the universe expects, plus a status:
completed | pending | error | not_synced | holiday.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from typing import Any
from zoneinfo import ZoneInfo

from features.mongo_data import MongoData

IST = ZoneInfo("Asia/Kolkata")
STOCK_DONE_RATIO = 0.95   # a day counts as fully synced at >= 95% of the stocks list (a few are delisted/suspended)
INDEX_DONE_RATIO = 0.9    # old history sometimes lacks one index; a day with >= 90% of the usual indices counts as synced
SYNC_CUTOFF_HOUR = 22     # today is "pending" until 10 PM IST: the daily sync starts 18:00 and retries every 30 min until then


def _holidays(db) -> set[str]:
    return {str(r.get("date")) for r in db["market_holidays"].find({}, {"_id": 0, "date": 1}) if r.get("date")}


def _counts(coll, field: str, since: str) -> dict[str, int]:
    rows = coll.aggregate([
        {"$match": {field: {"$gte": since}}},
        {"$group": {"_id": f"${field}", "n": {"$sum": 1}}},
    ])
    return {str(r["_id"]): int(r["n"]) for r in rows}


_PQ_CACHE: dict[str, Any] = {}


def _parquet_counts(path, col: str) -> dict[str, int] | None:
    """rows per date in a scanner parquet file (what EOD Score / backtests read); None if the file is absent."""
    import os
    if not path.exists():
        return None
    mtime = os.path.getmtime(path)
    hit = _PQ_CACHE.get(str(path))
    if not hit or hit[0] != mtime:
        import pandas as pd
        series = pd.read_parquet(path, columns=[col])[col]
        counts = series.dropna().astype(str).str[:10].value_counts()
        hit = (mtime, {str(k): int(v) for k, v in counts.items()})
        _PQ_CACHE[str(path)] = hit
    return hit[1]


def _typical(counts: dict[str, int], ds: str, fallback: int, _sorted: list[str] | None = None) -> int:
    """what a normal day looks like around ds: median of the 10 trading days before it (the universe grows over the years)."""
    from bisect import bisect_left
    dates = _sorted if _sorted is not None else sorted(counts)
    i = bisect_left(dates, ds)
    vals = sorted(counts[d] for d in dates[max(0, i - 10):i])
    return vals[len(vals) // 2] if vals else fallback


RECENT_DAYS = 14  # a missing day this recent is still flagged; older ones with data on both sides count as holidays


def _gap_inside(sorted_dates: list[str], ds: str) -> bool:
    from bisect import bisect_left
    i = bisect_left(sorted_dates, ds)
    return 0 < i < len(sorted_dates) and (i >= len(sorted_dates) or sorted_dates[i] != ds)


def get_sync_overview(days: int = 30) -> dict[str, Any]:
    from scanner.service import get_scanner_historical_sync_status

    days = max(1, min(int(days), 4000))
    db = MongoData()._db
    now = datetime.now(timezone.utc).astimezone(IST)
    today = now.date()
    since = (today - timedelta(days=days - 1)).isoformat()

    list_stocks = db["scanner_stocks_list"].count_documents({})
    list_index = db["scanner_index_stocks"].count_documents({})
    # Truth = the parquet files (EOD Score and backtests read them; Mongo only keeps the last few days).
    import parquet_store
    stock_all = _parquet_counts(parquet_store.STOCK_PARQUET_PATH, "ch_timestamp")
    index_all = _parquet_counts(parquet_store.INDEX_PARQUET_PATH, "ih_timestamp")
    if stock_all is None:
        stock_all = _counts(db["scanner_stock_historical_data"], "ch_timestamp", "0000-00-00")
    if index_all is None:
        index_all = _counts(db["scanner_index_historical_data"], "ih_timestamp", "0000-00-00")
    stock_n = {d: n for d, n in stock_all.items() if d >= since}
    index_n = {d: n for d, n in index_all.items() if d >= since}
    expected_stocks, expected_index = list_stocks, list_index
    holidays = _holidays(db)

    sync = get_scanner_historical_sync_status()
    last = sync.get("last_result") or {}
    run_start = str(last.get("start_date") or "")
    run_end = str(last.get("end_date") or "")
    last_failed = str(last.get("status") or "") == "error"
    last_msg = str(last.get("message") or "")
    running = bool(sync.get("running"))

    stock_dates, index_dates = sorted(stock_all), sorted(index_all)
    rows: list[dict[str, Any]] = []
    for i in range(days):
        d = today - timedelta(days=i)
        ds = d.isoformat()
        s, x = stock_n.get(ds, 0), index_n.get(ds, 0)
        exp_s = _typical(stock_all, ds, list_stocks, stock_dates)
        exp_x = _typical(index_all, ds, list_index, index_dates)
        need_stocks = max(1, int(exp_s * STOCK_DONE_RATIO))
        need_index = max(1, int(exp_x * INDEX_DONE_RATIO + 0.9999))
        row: dict[str, Any] = {
            "date": ds, "stocks_synced": s, "stocks_expected": exp_s,
            "index_synced": x, "index_expected": exp_x, "message": "",
        }
        if d.weekday() >= 5 or ds in holidays:
            row["status"] = "holiday"
            row["message"] = "Weekend" if d.weekday() >= 5 else "Market holiday"
        elif s == 0 and x == 0 and (today - d).days > RECENT_DAYS and _gap_inside(stock_dates, ds):
            # no row at all, yet the days either side have data: the exchange was shut (market_holidays only holds recent years)
            row["status"] = "holiday"
            row["message"] = "No market data (holiday)"
        elif s >= need_stocks and x >= need_index:
            row["status"] = "completed"
        elif running and (not run_start or run_start <= ds <= (run_end or ds)):
            row["status"] = "pending"
            row["message"] = "Sync running"
        elif d == today and now.hour < SYNC_CUTOFF_HOUR:
            row["status"] = "pending"
            row["message"] = "Waiting for end-of-day data"
        elif last_failed and run_start <= ds <= (run_end or ds):
            row["status"] = "error"
            row["message"] = last_msg or "Last sync failed"
        elif s == 0 and x == 0:
            row["status"] = "not_synced"
        else:
            row["status"] = "error"
            parts = []
            if s < need_stocks:
                parts.append(f"stocks {s}/{exp_s}")
            if x < need_index:
                parts.append(f"index {x}/{exp_x}")
            row["message"] = "Partly synced: " + ", ".join(parts)
        rows.append(row)

    trading = [r for r in rows if r["status"] != "holiday"]
    summary = {k: sum(1 for r in trading if r["status"] == k) for k in ("completed", "pending", "error", "not_synced")}
    return {
        "status": "success",
        "as_of": now.isoformat(timespec="seconds"),
        "running": running,
        "expected_stocks": expected_stocks,
        "expected_index": expected_index,
        "summary": summary,
        "rows": rows,
    }


# ── date range the scanner pages may pick (EOD Score, Backtest) ─────────────────────────────
_RANGE_CACHE: dict[str, Any] = {"mtime": None, "dates": None}
SCANNER_MIN_DATE = "2019-01-01"  # calendars start here; change this one line to move the start date
DAY_OPENS_HOUR = 18  # today's EOD becomes pickable from 6 PM IST, once the daily sync has saved it


def _parquet_dates() -> list[str]:
    """Sorted distinct trading dates in the stock parquet (the file EOD Score / backtests read)."""
    import os
    import parquet_store

    path = parquet_store.STOCK_PARQUET_PATH
    if path.exists():
        mtime = os.path.getmtime(path)
        if _RANGE_CACHE["mtime"] != mtime:
            import pandas as pd
            col = pd.read_parquet(path, columns=["ch_timestamp"])["ch_timestamp"]
            _RANGE_CACHE["dates"] = sorted({str(v)[:10] for v in col.dropna().unique()})
            _RANGE_CACHE["mtime"] = mtime
        return _RANGE_CACHE["dates"] or []
    # no parquet (fresh dev box): fall back to what Mongo holds
    coll = MongoData()._db["scanner_stock_historical_data"]
    return sorted(str(d)[:10] for d in coll.distinct("ch_timestamp"))


def get_data_range() -> dict[str, Any]:
    dates = _parquet_dates()
    now = datetime.now(timezone.utc).astimezone(IST)
    today = now.date().isoformat()
    # never a future date, and today only after 6 PM IST
    dates = [d for d in dates if d < today or (d == today and now.hour >= DAY_OPENS_HOUR)]
    return {
        "status": "success",
        "min_date": SCANNER_MIN_DATE,
        "max_date": dates[-1] if dates else None,
        "as_of": now.isoformat(timespec="seconds"),
    }

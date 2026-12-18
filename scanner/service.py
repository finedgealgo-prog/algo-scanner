from __future__ import annotations

import calendar
import re
import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Any
from xml.etree import ElementTree as ET

import numpy as np
import pandas as pd
from bson import ObjectId
from bson.errors import InvalidId
from pymongo import UpdateOne

from features.mongo_data import MongoData
from features.nse_market_hours import nse_trade_date
from features.kite_broker import get_kite_instance
from features.spot_atm_utils import KITE_INDEX_TOKENS
from features.broker_gateway import dhan_quote_post_blocking as _dhan_quote_post_blocking
from common.historical_data import (
    HISTORICAL_INTERVAL,
    HISTORICAL_CHUNK_DAYS,
    DHAN_HISTORICAL_CHUNK_DAYS,
    DHAN_INTRADAY_CHUNK_DAYS,
    KITE_INTRADAY_RESOLUTION_MAP as _KITE_INTRADAY_RESOLUTION_MAP,
    DHAN_INTRADAY_RESOLUTION_MAP as _DHAN_INTRADAY_RESOLUTION_MAP,
    FEED_API_CALL_COUNTS as _FEED_API_CALL_COUNTS,
    format_day_span as _format_day_span,
    fetch_dhan_daily_candles as _fetch_dhan_daily_candles,
    fetch_dhan_intraday_candles as _fetch_dhan_intraday_candles,
    aggregate_intraday_candles as _aggregate_intraday_candles,
    fetch_dhan_daily_index_candles_cached as _fetch_dhan_daily_index_candles_cached,
    fetch_kite_daily_candles as _fetch_kite_daily_candles,
    fetch_kite_intraday_candles as _fetch_kite_intraday_candles,
)
from scanner.bhavcopy import fetch_cm_bhavcopy, fetch_index_bhavcopy
from scanner import angelone as _angelone
from scanner.corporate_actions import adjustment_multiplier

DEFAULT_FORMULA = "((70% * 6 Month Volatility) + (20% * 3 Month Performance) + (10% * 1 Year Performance)) / 3 Month Volatility"
LOOKBACK_DAYS = 500
KITE_MARKET_CONFIG_ID = "69e18416c3d234dc8c90e6ca"
TRADING_PERIODS = {
    "1M": 21,
    "3M": 63,
    "6M": 126,
    "9M": 189,
    "1Y": 252,
}
FORMULA_TOKEN_MAP = {
    "1 Month Performance": "perf_1M",
    "3 Month Performance": "perf_3M",
    "6 Month Performance": "perf_6M",
    "9 Month Performance": "perf_9M",
    "1 Year Performance": "perf_1Y",
    "1 Month Volatility": "vol_1M",
    "3 Month Volatility": "vol_3M",
    "6 Month Volatility": "vol_6M",
    "9 Month Volatility": "vol_9M",
    "1 Year Volatility": "vol_1Y",
}
PORTFOLIO_COLLECTION = "scanner_portfolio_settings"
PORTFOLIO_MASTER_COLLECTION = "scanner_portfolio"
INVESTMENT_COLLECTION = "scanner_investment_portfolio"
STOCKS_COLLECTION = "scanner_stocks_list"
HISTORY_COLLECTION = "scanner_stock_historical_data"
# The bhavcopy sync writes the stocks list AND every other stock that already has recent history rows,
# so the ~1,100-stock history keeps growing daily instead of dropping to the ~750 on the list.
SYNC_ALL_KNOWN_STOCKS = True
KNOWN_STOCKS_LOOKBACK_DAYS = 45
INDEX_HISTORY_COLLECTION = "scanner_index_historical_data"
INDEX_STOCKS_COLLECTION = "scanner_index_stocks"
MARKET_HOLIDAYS_COLLECTION = "market_holidays"
PORTFOLIO_SUMMARY_CACHE_TTL_SECONDS = 10.0
HISTORICAL_LOOKBACK_BUFFER_DAYS = 10

# Dhan security IDs for indices (used when broker=dhan), verified against
# Dhan's scrip master (https://images.dhan.co/api-data/api-scrip-master.csv), segment IDX_I.
DHAN_INDEX_SECURITY_IDS: dict[str, int] = {
    "NIFTY": 13, "BANKNIFTY": 25, "SENSEX": 51,
    "FINNIFTY": 27, "MIDCPNIFTY": 442,
    "NIFTY100": 17, "NIFTY200": 18, "NIFTY500": 19,
    "NIFTYMIDCAP50": 20, "NIFTYMIDCAP100": 37,
    "NIFTYNXT50": 38, "NIFTYSMLCAP100": 5,
    "INDIA_VIX": 21,
}

# GOLDBEES is an NSE-listed ETF (not a true index) — Dhan exposes it via the
# equity NSE_EQ segment under its own security_id, not the IDX_I index segment.
DHAN_GOLDBEES_SECURITY_ID = "14428"

SCANNER_INDEX_ALIASES: dict[str, tuple[str, str]] = {
    "GOLDBEES": ("GOLDBEES", "gold_bees"),
    "GOLD_BEES": ("GOLDBEES", "gold_bees"),
    "NIFTY": ("NIFTY", "nifty_50"),
    "GOLDBEES-EQ": ("GOLDBEES", "gold_bees"),
    "NIFTY50": ("NIFTY", "nifty_50"),
    "NIFTY 50": ("NIFTY", "nifty_50"),
    "NIFTY_50": ("NIFTY", "nifty_50"),
    "NIFTY500": ("NIFTY500", "nifty_500"),
    "NIFTY 500": ("NIFTY500", "nifty_500"),
    "NIFTY_500": ("NIFTY500", "nifty_500"),
    "NIFTYMIDCAP100": ("NIFTYMIDCAP100", "nifty_midcap_100"),
    "NIFTY MIDCAP100": ("NIFTYMIDCAP100", "nifty_midcap_100"),
    "NIFTY_MIDCAP_100": ("NIFTYMIDCAP100", "nifty_midcap_100"),
    "NIFTY_MIDCAP_50": ("NIFTYMIDCAP50", "nifty_midcap_50"),
    "NIFTYMIDCAP50": ("NIFTYMIDCAP50", "nifty_midcap_50"),
    "NIFTY MIDCAP50": ("NIFTYMIDCAP50", "nifty_midcap_50"),
    "NIFTY100": ("NIFTY100", "nifty_100"),
    "NIFTY 100": ("NIFTY100", "nifty_100"),
    "NIFTY_100": ("NIFTY100", "nifty_100"),
    "NIFTYNXT50": ("NIFTYNXT50", "nifty_next_50"),
    "NIFTY NXT50": ("NIFTYNXT50", "nifty_next_50"),
    "NIFTY_NEXT_50": ("NIFTYNXT50", "nifty_next_50"),
    "NIFTYSMLCAP100": ("NIFTYSMLCAP100", "nifty_smallcap_100"),
    "NIFTY SMLCAP100": ("NIFTYSMLCAP100", "nifty_smallcap_100"),
    "NIFTY_SMALLCAP_50": ("NIFTYSMLCAP100", "nifty_smallcap_50"),
    "NIFTY_SMALLCAP_100": ("NIFTYSMLCAP100", "nifty_smallcap_100"),
    "NIFTY_SMLCAP_100": ("NIFTYSMLCAP100", "nifty_smallcap_100"),
    "NIFTYSMALLCAP100": ("NIFTYSMLCAP100", "nifty_smallcap_100"),
    "NIFTY200": ("NIFTY200", "nifty_200"),
    "NIFTY 200": ("NIFTY200", "nifty_200"),
    "NIFTY_200": ("NIFTY200", "nifty_200"),
    "BANKNIFTY": ("BANKNIFTY", "nifty_bank"),
    "NIFTY BANK": ("BANKNIFTY", "nifty_bank"),
    "NIFTY_BANK": ("BANKNIFTY", "nifty_bank"),
    "FINNIFTY": ("FINNIFTY", "nifty_fin_service"),
    "NIFTY FIN SERVICE": ("FINNIFTY", "nifty_fin_service"),
    "NIFTY_FIN_SERVICE": ("FINNIFTY", "nifty_fin_service"),
    "MIDCPNIFTY": ("MIDCPNIFTY", "nifty_mid_select"),
    "NIFTY MID SELECT": ("MIDCPNIFTY", "nifty_mid_select"),
    "NIFTY_MID_SELECT": ("MIDCPNIFTY", "nifty_mid_select"),
    "SENSEX": ("SENSEX", "sensex"),
    "INDIA VIX": ("INDIA_VIX", "india_vix"),
    "INDIA_VIX": ("INDIA_VIX", "india_vix"),
    "INDIAVIX": ("INDIA_VIX", "india_vix"),
}

DEFAULT_SCANNER_INDEXES: list[dict[str, Any]] = [
    {"lookup_symbol": "GOLDBEES", "raw_symbol": "GOLDBEES-EQ", "normalized_symbol": "gold_bees", "fetch_mode": "nse"},
    {"lookup_symbol": "NIFTY", "raw_symbol": "NIFTY50", "normalized_symbol": "nifty_50", "fetch_mode": "token"},
    {"lookup_symbol": "NIFTY500", "raw_symbol": "NIFTY 500", "normalized_symbol": "nifty_500", "fetch_mode": "nse"},
    {"lookup_symbol": "NIFTYMIDCAP100", "raw_symbol": "NIFTY MIDCAP 100", "normalized_symbol": "nifty_midcap_100", "fetch_mode": "nse"},
    {"lookup_symbol": "NIFTYMIDCAP50", "raw_symbol": "NIFTY MIDCAP 50", "normalized_symbol": "nifty_midcap_50", "fetch_mode": "nse"},
    {"lookup_symbol": "NIFTY100", "raw_symbol": "NIFTY 100", "normalized_symbol": "nifty_100", "fetch_mode": "nse"},
    {"lookup_symbol": "NIFTYNXT50", "raw_symbol": "NIFTY NEXT 50", "normalized_symbol": "nifty_next_50", "fetch_mode": "nse"},
    {"lookup_symbol": "NIFTYSMLCAP100", "raw_symbol": "NIFTY SMLCAP 100", "normalized_symbol": "nifty_smallcap_100", "fetch_mode": "nse"},
    {"lookup_symbol": "NIFTY200", "raw_symbol": "NIFTY 200", "normalized_symbol": "nifty_200", "fetch_mode": "nse"},
    {"lookup_symbol": "BANKNIFTY", "raw_symbol": "BANKNIFTY", "normalized_symbol": "nifty_bank", "fetch_mode": "token"},
    {"lookup_symbol": "FINNIFTY", "raw_symbol": "FINNIFTY", "normalized_symbol": "nifty_fin_service", "fetch_mode": "token"},
    {"lookup_symbol": "MIDCPNIFTY", "raw_symbol": "MIDCPNIFTY", "normalized_symbol": "nifty_mid_select", "fetch_mode": "token"},
    {"lookup_symbol": "SENSEX", "raw_symbol": "SENSEX", "normalized_symbol": "sensex", "fetch_mode": "token"},
    {"lookup_symbol": "INDIA_VIX", "raw_symbol": "INDIA VIX", "normalized_symbol": "india_vix", "fetch_mode": "token"},
]

# Scanner index i_symbol (normalized_symbol) → "Index Name" in NSE's
# ind_close_all_*.csv, uppercased. ETF rows (gold_bees, nifty_bees, ...) aren't
# here — they're looked up by ticker in the CM bhavcopy instead.
BHAVCOPY_INDEX_NAMES: dict[str, str] = {
    "nifty_50": "NIFTY 50",
    "nifty_next_50": "NIFTY NEXT 50",
    "nifty_100": "NIFTY 100",
    "nifty_200": "NIFTY 200",
    "nifty_500": "NIFTY 500",
    "nifty_midcap_50": "NIFTY MIDCAP 50",
    "nifty_midcap_100": "NIFTY MIDCAP 100",
    "nifty_midcap_150": "NIFTY MIDCAP 150",
    "nifty_smallcap_50": "NIFTY SMALLCAP 50",
    "nifty_smallcap_100": "NIFTY SMALLCAP 100",
    "nifty_smallcap_250": "NIFTY SMALLCAP 250",
    "nifty_large_midcap_250": "NIFTY LARGEMIDCAP 250",
    "nifty_microcap_50": "NIFTY MICROCAP 250",
    "nifty_total_market": "NIFTY TOTAL MARKET",
    "nifty_bank": "NIFTY BANK",
    "nifty_fin_service": "NIFTY FINANCIAL SERVICES",
    "nifty_mid_select": "NIFTY MIDCAP SELECT",
    "india_vix": "INDIA VIX",
}

# scanner_stocks_list symbol → current NSE ticker, for companies NSE renamed
# after the list was built (same ISIN in old vs new bhavcopy).
BHAVCOPY_SYMBOL_ALIASES: dict[str, str] = {
    "HEG": "HEGAM",
    "ICICIPRULI": "ICICILIFE",
    "MAHSCOOTER": "BAJAJNIV",   # NSE rename, Oct 2026 (same ISIN INE288A)
}

NSE_MARKET_HOLIDAYS: dict[int, list[dict[str, str]]] = {
    2026: [
        {"date": "2026-01-26", "description": "Republic Day"},
        {"date": "2026-03-03", "description": "Holi"},
        {"date": "2026-03-26", "description": "Shri Ram Navami"},
        {"date": "2026-03-31", "description": "Shri Mahavir Jayanti"},
        {"date": "2026-04-03", "description": "Good Friday"},
        {"date": "2026-04-14", "description": "Dr. Baba Saheb Ambedkar Jayanti"},
        {"date": "2026-05-01", "description": "Maharashtra Day"},
        {"date": "2026-05-28", "description": "Bakri Id"},
        {"date": "2026-06-26", "description": "Muharram"},
        {"date": "2026-09-14", "description": "Ganesh Chaturthi"},
        {"date": "2026-10-02", "description": "Mahatma Gandhi Jayanti"},
        {"date": "2026-10-20", "description": "Dussehra"},
        {"date": "2026-11-10", "description": "Diwali-Balipratipada"},
        {"date": "2026-11-24", "description": "Prakash Gurpurb Sri Guru Nanak Dev"},
        {"date": "2026-12-25", "description": "Christmas"},
    ],
}

_portfolio_summary_cache: dict[str, tuple[float, list[dict[str, Any]]]] = {}
_equity_last_good_ltp: dict[str, float] = {}
_index_history_chunk_cache: dict[str, tuple[float, dict[str, Any]]] = {}
_INDEX_HISTORY_CACHE_TTL_SECONDS = 20.0
_historical_sync_stop_requested = False
_historical_sync_running = False
_historical_sync_thread: threading.Thread | None = None
_historical_sync_last_result: dict[str, Any] | None = None
_historical_sync_lock = threading.Lock()
HISTORICAL_SYNC_SOURCES = ("bhavcopy", "broker", "angelone", "angelone_web")


def _coerce_score_date(raw_value: Any) -> datetime:
    if isinstance(raw_value, datetime):
        return raw_value
    if not raw_value:
        # NSE trading-day concept — IST wall clock, not system clock; naive
        # (not tz-aware) to match the other branches' return shape (raw_value
        # passed through, or datetime.fromisoformat() of a naive string).
        return datetime.now(_IST).replace(tzinfo=None)
    try:
        return datetime.fromisoformat(str(raw_value))
    except Exception:
        return pd.to_datetime(raw_value, errors="coerce").to_pydatetime()


def _safe_float(value: Any, default: float = 0.0) -> float:
    try:
        if isinstance(value, str):
            value = value.strip().replace(",", "").replace("%", "")
        numeric = float(value)
    except (TypeError, ValueError):
        return default
    if np.isnan(numeric) or np.isinf(numeric):
        return default
    return numeric


def _epoch_millis(value: datetime) -> int:
    """Correct epoch-millis for both naive-UTC datetimes (Dhan) and
    tz-aware Asia/Kolkata datetimes (Kite's historical_data SDK) — using
    calendar.timegm on a tz-aware value would silently ignore its tzinfo
    and misread local wall-clock digits as UTC, shifting intraday bars by
    5:30h.
    """
    if value.tzinfo is not None:
        return int(value.timestamp() * 1000)
    return calendar.timegm(value.timetuple()) * 1000


def _serialize_value(value: Any) -> Any:
    if isinstance(value, ObjectId):
        return str(value)
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, list):
        return [_serialize_value(item) for item in value]
    if isinstance(value, dict):
        return {key: _serialize_value(item) for key, item in value.items()}
    return value


def _serialize_doc(document: dict[str, Any]) -> dict[str, Any]:
    return {key: _serialize_value(value) for key, value in document.items()}


def _as_object_id(raw_value: str) -> ObjectId:
    try:
        return ObjectId(str(raw_value).strip())
    except (InvalidId, TypeError) as exc:
        raise ValueError("Invalid portfolio id.") from exc


def _normalize_list_payload(value: Any) -> list[str]:
    if value is None:
        return []
    if isinstance(value, str):
        text = value.strip()
        return [text] if text else []
    if isinstance(value, (list, tuple, set)):
        return [str(item).strip() for item in value if str(item).strip()]
    return [str(value).strip()]


def _normalize_formula(formula: str | None) -> str:
    normalized = str(formula or DEFAULT_FORMULA).strip() or DEFAULT_FORMULA
    normalized = re.sub(r"(\d+(?:\.\d+)?)\s*%", lambda match: str(float(match.group(1)) / 100.0), normalized)
    for label, column in sorted(FORMULA_TOKEN_MAP.items(), key=lambda item: len(item[0]), reverse=True):
        normalized = re.sub(re.escape(label), column, normalized, flags=re.IGNORECASE)
    normalized = re.sub(r"[^A-Za-z0-9_+\-*/(). <>=!&|]", " ", normalized)
    normalized = re.sub(r"\s+", " ", normalized).strip()
    return normalized


def request_stop_scanner_historical_sync() -> dict[str, Any]:
    global _historical_sync_stop_requested
    _historical_sync_stop_requested = True
    return {
        "status": "success",
        "message": "Stop requested. Historical sync will stop after the current symbol completes.",
    }


def get_scanner_historical_sync_status() -> dict[str, Any]:
    return {
        "status": "success",
        "running": bool(_historical_sync_running),
        "stop_requested": bool(_historical_sync_stop_requested),
        "last_result": _historical_sync_last_result,
    }


def _scanner_historical_sync_worker(
    start_date: str, end_date: str, use_universe_list: bool = False, source: str = "bhavcopy"
) -> None:
    global _historical_sync_last_result, _historical_sync_thread
    try:
        result = sync_scanner_historical_data(start_date, end_date, use_universe_list=use_universe_list, source=source)
        _historical_sync_last_result = result
        # EOD Score / backtests / Sync Status read the parquet, so bring it up to date after a manual run too
        try:
            from parquet_append import append_new_days
            append_new_days()
        except Exception as exc:  # the Mongo sync itself succeeded; just say the parquet step failed
            _historical_sync_last_result = {**result, "parquet_error": str(exc)}
    except Exception as exc:
        _historical_sync_last_result = {
            "status": "error",
            "message": str(exc),
            "start_date": start_date,
            "end_date": end_date,
        }
    finally:
        _historical_sync_thread = None


def start_scanner_historical_data_sync(
    start_date: str,
    end_date: str,
    use_universe_list: bool = False,
    source: str = "bhavcopy",
) -> dict[str, Any]:
    global _historical_sync_thread, _historical_sync_last_result
    if source not in HISTORICAL_SYNC_SOURCES:
        raise ValueError(f"source must be one of {', '.join(HISTORICAL_SYNC_SOURCES)}.")
    with _historical_sync_lock:
        if _historical_sync_running or (_historical_sync_thread and _historical_sync_thread.is_alive()):
            raise ValueError("Historical sync is already running.")

        source_label = "universe_list" if use_universe_list else "stocks_list"
        _historical_sync_last_result = {
            "status": "started",
            "message": f"Historical sync started in background (source={source_label}).",
            "start_date": start_date,
            "end_date": end_date,
            "source": source_label,
            "data_source": source,
            "started_at": datetime.utcnow().isoformat(),
        }
        _historical_sync_thread = threading.Thread(
            target=_scanner_historical_sync_worker,
            args=(start_date, end_date, use_universe_list, source),
            daemon=True,
            name="scanner-historical-sync",
        )
        _historical_sync_thread.start()

    return {
        "status": "success",
        "message": f"Historical sync started in background (source={source_label}).",
        "start_date": start_date,
        "end_date": end_date,
        "source": source_label,
        "data_source": source,
        "running": True,
    }


def _load_company_map(symbols: list[str]) -> dict[str, str]:
    if not symbols:
        return {}
    db = MongoData()._db
    rows = list(
        db[STOCKS_COLLECTION].find(
            {"symbol": {"$in": symbols}},
            {"_id": 0, "symbol": 1, "company_name": 1},
        )
    )
    company_map: dict[str, str] = {}
    for row in rows:
        symbol = str(row.get("symbol") or "").strip()
        if symbol:
            company_map[symbol] = str(row.get("company_name") or symbol).strip()
    return company_map


def _load_stock_meta_map(symbols: list[str]) -> dict[str, dict[str, Any]]:
    if not symbols:
        return {}
    db = MongoData()._db
    normalized_symbols = [str(symbol or "").strip() for symbol in symbols if str(symbol or "").strip()]
    rows = list(
        db[STOCKS_COLLECTION].find(
            {"symbol": {"$in": normalized_symbols}},
            {
                "_id": 0,
                "symbol": 1,
                "company_name": 1,
                "token": 1,
                "tokens": 1,
                "instrument_token": 1,
                "exchange_token": 1,
                "code": 1,
            },
        )
    )
    stock_meta_map: dict[str, dict[str, Any]] = {}
    for row in rows:
        symbol = str(row.get("symbol") or "").strip()
        if symbol:
            stock_meta_map[symbol] = row

    return stock_meta_map


def _load_latest_closes(symbols: list[str]) -> dict[str, float]:
    if not symbols:
        return {}
    db = MongoData()._db
    # Strictly BEFORE today — once today's own EOD close lands in this
    # collection (written shortly after market close), an unfiltered "most
    # recent row" query starts returning today's close instead of
    # yesterday's, which collapses every after-hours Day P&L to (ltp - ltp)
    # = 0 since ltp still holds today's closing price at that point. Callers
    # of this (Day P&L, day-change%) mean "change since the previous
    # session's close", not "most recent close on file", so today is always
    # excluded here regardless of market hours.
    today_str = datetime.now(_IST).strftime("%Y-%m-%d")
    rows = list(
        db[HISTORY_COLLECTION].find(
            {"h_symbol": {"$in": symbols}, "ch_timestamp": {"$lt": today_str}},
            {"_id": 0, "h_symbol": 1, "ch_timestamp": 1, "ch_closing_price": 1},
        ).sort([("h_symbol", 1), ("ch_timestamp", -1)])
    )
    close_map: dict[str, float] = {}
    for row in rows:
        symbol = str(row.get("h_symbol") or "").strip()
        if not symbol or symbol in close_map:
            continue
        close_map[symbol] = round(_safe_float(row.get("ch_closing_price")), 2)
    return close_map


def _load_kite_credentials() -> tuple[str, str]:
    db = MongoData()._db
    doc = db["kite_market_config"].find_one(
        {"broker": "kite"},
        {"api_key": 1, "access_token": 1},
    ) or {}
    api_key = str(doc.get("api_key") or "").strip()
    access_token = str(doc.get("access_token") or "").strip()
    return api_key, access_token


def _load_kite_access_token() -> str:
    _, access_token = _load_kite_credentials()
    return access_token


def _build_kite_client_from_config():
    from kiteconnect import KiteConnect  # type: ignore

    api_key, access_token = _load_kite_credentials()
    if not access_token:
        raise ValueError("Kite access token not configured.")
    if not api_key:
        raise ValueError("Kite api key not configured.")

    kite = KiteConnect(api_key=api_key)
    kite.set_access_token(access_token)
    return kite


def _load_dhan_credentials() -> tuple[str, str]:
    """Returns (client_id, access_token) for Dhan from kite_market_config."""
    db = MongoData()._db
    cfg = db["kite_market_config"].find_one({"broker": "dhan", "enabled": True}) or {}
    client_id = str(cfg.get("user_id") or cfg.get("dhan_client_id") or "").strip()
    access_token = str(cfg.get("access_token") or "").strip()
    return client_id, access_token


def _resolve_stock_dhan_security_id(stock: dict[str, Any]) -> tuple[str, str]:
    """Returns (symbol, nse_security_id) for a stock record. NSE only."""
    symbol = str(stock.get("symbol") or stock.get("tradingsymbol") or "").strip().upper()

    def _clean(val: Any) -> str:
        raw = str(val or "").strip()
        try:
            return str(int(float(raw))) if raw else ""
        except (ValueError, TypeError):
            return raw

    nse_id = _clean(stock.get("dhan_security_id"))
    return symbol, nse_id


_index_history_chunk_inflight_lock = threading.Lock()
_index_history_chunk_inflight: dict[str, dict[str, Any]] = {}


def _get_active_market_data_broker() -> str:
    """"kite" or "dhan" — whichever is marked enabled in kite_market_config.

    The chart feed should follow whichever broker the user has actually logged
    into (BrokerLogin page sets this), not a hardcoded choice — Kite and Dhan
    use different instrument-id schemes and have different per-interval date
    range limits, so the right one has to be picked before fetching.
    """
    db = MongoData()._db
    enabled_doc = db["kite_market_config"].find_one({"enabled": True}, {"_id": 0, "broker": 1})
    broker = str((enabled_doc or {}).get("broker") or "").strip().lower()
    return broker if broker in {"kite", "dhan"} else "dhan"


def _parse_ymd_date(value: Any, *, field_name: str) -> datetime:
    raw = str(value or "").strip()
    try:
        return datetime.strptime(raw, "%Y-%m-%d")
    except ValueError as exc:
        raise ValueError(f"Invalid {field_name}. Expected YYYY-MM-DD.") from exc


def _load_market_holiday_dates() -> set[str]:
    db = MongoData()._db
    rows = list(db[MARKET_HOLIDAYS_COLLECTION].find({}, {"_id": 0, "date": 1}))
    return {
        str(row.get("date") or "").strip()
        for row in rows
        if str(row.get("date") or "").strip()
    }


def _resolve_stock_kite_token(stock: dict[str, Any]) -> tuple[str, str]:
    symbol = str(stock.get("symbol") or stock.get("tradingsymbol") or "").strip().upper()
    raw_token = str(
        stock.get("kite_token")
        or stock.get("token")
        or stock.get("tokens")
        or stock.get("instrument_token")
        or stock.get("exchange_token")
        or stock.get("code")
        or ""
    ).strip()
    try:
        token = str(int(float(raw_token))) if raw_token else ""
    except (ValueError, TypeError):
        token = raw_token
    return symbol, token


def _resolve_index_identity(stock: dict[str, Any]) -> tuple[str, str] | None:
    candidates = [
        str(stock.get("symbol") or "").strip(),
        str(stock.get("tradingsymbol") or "").strip(),
        str(stock.get("name") or "").strip(),
    ]
    for candidate in candidates:
        alias = SCANNER_INDEX_ALIASES.get(candidate.upper())
        if alias:
            return alias

    series = str(stock.get("series") or "").strip().lower()
    if series == "index":
        fallback = str(stock.get("symbol") or stock.get("tradingsymbol") or "").strip().upper()
        alias = SCANNER_INDEX_ALIASES.get(fallback)
        if alias:
            return alias
    return None


def _chunkify_strings(items: list[str], size: int):
    for i in range(0, len(items), size):
        yield items[i:i + size]


def _load_kite_cash_instrument_maps(kite) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
    by_exchange_symbol: dict[str, dict[str, Any]] = {}
    by_token: dict[str, dict[str, Any]] = {}

    for exchange in ("NSE", "BSE"):
        try:
            rows = kite.instruments(exchange) or []
        except Exception:
            rows = []
        for row in rows:
            tradingsymbol = str(row.get("tradingsymbol") or "").strip().upper()
            instrument_token = str(row.get("instrument_token") or "").strip()
            if tradingsymbol:
                by_exchange_symbol[f"{exchange}:{tradingsymbol}"] = row
            if instrument_token:
                by_token[instrument_token] = row

    return by_exchange_symbol, by_token


def _load_kite_nse_instrument_map(kite) -> dict[str, dict[str, Any]]:
    instrument_map: dict[str, dict[str, Any]] = {}
    try:
        for inst in kite.instruments("NSE") or []:
            tradingsymbol = str(inst.get("tradingsymbol") or "").strip().upper()
            if tradingsymbol:
                instrument_map[tradingsymbol] = inst
    except Exception:
        return {}
    return instrument_map


def _load_scanner_index_master(db, nse_instrument_map: dict[str, dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """Index/ETF identity + Dhan security id both come straight from
    scanner_index_stocks (symbol, normalized_symbol, dhan_security_id,
    dhan_segment) — a DB row is authoritative on its own, no hardcoded
    SCANNER_INDEX_ALIASES lookup needed to recognize it. DEFAULT_SCANNER_INDEXES
    below is only a safety-net for the handful of legacy indices that predate
    this collection being the source of truth; it carries no Dhan id, so a
    row that falls back to it simply gets skipped by the Dhan branch below
    (dhan_security_id/dhan_segment empty) same as always having been missing.
    """
    index_rows: dict[str, dict[str, Any]] = {}

    rows = list(
        db[INDEX_STOCKS_COLLECTION].find(
            {},
            {
                "_id": 0, "filter_symbol": 1, "name": 1, "symbol": 1, "tradingsymbol": 1,
                "normalized_symbol": 1, "fetch_mode": 1, "dhan_security_id": 1, "dhan_segment": 1,
                "is_bees": 1, "angelone_token": 1, "angelone_exchange": 1,
            },
        )
    )

    for row in rows:
        index_key = str(row.get("symbol") or "").strip().upper()
        normalized_symbol = str(row.get("normalized_symbol") or row.get("filter_symbol") or "").strip().lower()
        if not index_key or not normalized_symbol:
            continue

        raw_symbol = (
            str(row.get("tradingsymbol") or "").strip()
            or str(row.get("symbol") or "").strip()
            or str(row.get("filter_symbol") or "").strip()
            or str(row.get("name") or "").strip()
            or index_key
        )
        fetch_mode = str(row.get("fetch_mode") or "").strip().lower() or ("token" if index_key in KITE_INDEX_TOKENS else "nse")
        if fetch_mode == "nse":
            inst = _resolve_nse_index_instrument(nse_instrument_map, index_key, raw_symbol, normalized_symbol)
            if inst:
                raw_symbol = str(inst.get("tradingsymbol") or raw_symbol).strip()

        index_rows[index_key] = {
            "kite_key": index_key,
            "normalized_symbol": normalized_symbol,
            "raw_symbol": raw_symbol,
            "fetch_mode": fetch_mode,
            "dhan_security_id": str(row.get("dhan_security_id") or "").strip(),
            "dhan_segment": str(row.get("dhan_segment") or "").strip().upper(),
            "name": str(row.get("name") or "").strip(),
            "is_bees": bool(row.get("is_bees")),
            "angelone_token": str(row.get("angelone_token") or "").strip(),
            "angelone_exchange": str(row.get("angelone_exchange") or "").strip().upper(),
        }

    for default_index in DEFAULT_SCANNER_INDEXES:
        lookup_symbol = str(default_index["lookup_symbol"]).strip().upper()
        if lookup_symbol in index_rows:
            continue
        index_rows[lookup_symbol] = {
            "kite_key": lookup_symbol,
            "normalized_symbol": str(default_index["normalized_symbol"]),
            "raw_symbol": str(default_index["raw_symbol"]),
            "fetch_mode": str(default_index["fetch_mode"]),
            "dhan_security_id": "",
            "dhan_segment": "",
        }

    return index_rows


def _resolve_nse_index_instrument(
    nse_instrument_map: dict[str, dict[str, Any]],
    index_key: str,
    raw_symbol: str,
    normalized_symbol: str,
) -> dict[str, Any]:
    candidates = [
        str(raw_symbol or "").strip().upper(),
        str(index_key or "").strip().upper(),
        str(normalized_symbol or "").strip().upper().replace("_", " "),
        str(index_key or "").strip().upper().replace("MIDCAP", " MIDCAP ").replace("SMLCAP", " SMLCAP "),
    ]

    default_index = next(
        (item for item in DEFAULT_SCANNER_INDEXES if str(item.get("lookup_symbol") or "").strip().upper() == str(index_key or "").strip().upper()),
        None,
    )
    if default_index:
        candidates.append(str(default_index.get("raw_symbol") or "").strip().upper())

    normalized_candidates: list[str] = []
    seen: set[str] = set()
    for candidate in candidates:
        cleaned = " ".join(str(candidate or "").split())
        if cleaned and cleaned not in seen:
            normalized_candidates.append(cleaned)
            seen.add(cleaned)

    for candidate in normalized_candidates:
        inst = nse_instrument_map.get(candidate)
        if inst:
            return inst
    return {}


def backfill_index_stocks_kite_tokens() -> dict[str, Any]:
    db = MongoData()._db
    kite = _build_kite_client_from_config()
    nse_instrument_map = _load_kite_nse_instrument_map(kite)
    now = datetime.utcnow()

    rows = list(
        db[INDEX_STOCKS_COLLECTION].find(
            {},
            {"_id": 1, "filter_symbol": 1, "name": 1, "symbol": 1, "tradingsymbol": 1},
        )
    )

    updated = 0
    skipped: list[dict[str, str]] = []

    for row in rows:
        candidates = [
            str(row.get("filter_symbol") or "").strip(),
            str(row.get("symbol") or "").strip(),
            str(row.get("tradingsymbol") or "").strip(),
            str(row.get("name") or "").strip(),
        ]
        index_meta = None
        for candidate in candidates:
            if not candidate:
                continue
            index_meta = _resolve_index_identity({"symbol": candidate, "name": candidate, "tradingsymbol": candidate})
            if index_meta:
                break

        if not index_meta:
            skipped.append(
                {
                    "filter_symbol": str(row.get("filter_symbol") or "").strip() or "-",
                    "reason": "unable_to_resolve_index_symbol",
                }
            )
            continue

        index_key, normalized_symbol = index_meta
        default_index = next(
            (item for item in DEFAULT_SCANNER_INDEXES if str(item.get("lookup_symbol") or "").strip().upper() == index_key),
            None,
        )
        raw_symbol = str(
            row.get("symbol")
            or row.get("tradingsymbol")
            or (default_index or {}).get("raw_symbol")
            or index_key
        ).strip()

        fetch_mode = "token" if index_key in KITE_INDEX_TOKENS else "nse"
        kite_token = ""
        exchange_token = ""
        tradingsymbol = raw_symbol

        if fetch_mode == "token":
            kite_token = str(int(KITE_INDEX_TOKENS.get(index_key) or 0) or "").strip()
        else:
            inst = _resolve_nse_index_instrument(nse_instrument_map, index_key, raw_symbol, normalized_symbol)
            kite_token = str(inst.get("instrument_token") or "").strip()
            exchange_token = str(inst.get("exchange_token") or "").strip()
            tradingsymbol = str(inst.get("tradingsymbol") or raw_symbol).strip()

        db[INDEX_STOCKS_COLLECTION].update_one(
            {"_id": row["_id"]},
            {
                "$set": {
                    "symbol": index_key,
                    "tradingsymbol": tradingsymbol,
                    "normalized_symbol": normalized_symbol,
                    "kite_token": kite_token,
                    "instrument_token": kite_token,
                    "exchange_token": exchange_token,
                    "fetch_mode": fetch_mode,
                    "updated_at": now,
                }
            },
        )
        updated += 1

    return {
        "status": "success",
        "total": len(rows),
        "updated": updated,
        "skipped": skipped,
        "skipped_count": len(skipped),
    }


def _build_scanner_daily_stock_instruments(
    db,
    cash_by_exchange_symbol: dict[str, dict[str, Any]],
    cash_by_token: dict[str, dict[str, Any]],
) -> tuple[list[str], dict[str, dict[str, Any]]]:
    rows = list(
        db[STOCKS_COLLECTION].find(
            {},
            {
                "_id": 0,
                "exchange": 1,
                "symbol": 1,
                "tradingsymbol": 1,
                "kite_token": 1,
                "token": 1,
                "instrument_token": 1,
                "exchange_token": 1,
                "series": 1,
            },
        )
    )
    instruments: list[str] = []
    meta_map: dict[str, dict[str, Any]] = {}
    seen: set[str] = set()
    skipped_no_symbol = 0
    skipped_index_series = 0
    duplicate_count = 0
    resolved_from_token = 0
    resolved_from_symbol = 0

    for row in rows:
        exchange = str(row.get("exchange") or "NSE").strip().upper() or "NSE"
        if exchange not in {"NSE", "BSE"}:
            exchange = "NSE"
        if str(row.get("series") or "").strip().lower() == "index":
            skipped_index_series += 1
            continue
        token = str(
            row.get("kite_token")
            or row.get("token")
            or row.get("instrument_token")
            or row.get("exchange_token")
            or ""
        ).strip()
        inst = cash_by_token.get(token) if token else None
        if inst:
            tradingsymbol = str(inst.get("tradingsymbol") or "").strip().upper()
            exchange = str(inst.get("exchange") or exchange).strip().upper() or exchange
            resolved_from_token += 1
        else:
            input_tradingsymbol = str(row.get("tradingsymbol") or row.get("symbol") or "").strip().upper()
            inst = cash_by_exchange_symbol.get(f"{exchange}:{input_tradingsymbol}") if input_tradingsymbol else None
            tradingsymbol = str((inst or {}).get("tradingsymbol") or input_tradingsymbol).strip().upper()
            if inst:
                exchange = str(inst.get("exchange") or exchange).strip().upper() or exchange
                resolved_from_symbol += 1
        if not tradingsymbol:
            skipped_no_symbol += 1
            continue
        instrument = f"{exchange}:{tradingsymbol}"
        if instrument in seen:
            duplicate_count += 1
            continue
        seen.add(instrument)
        instruments.append(instrument)
        meta_map[instrument] = row

    print(
        f"📘 Stock loader: total_rows={len(rows)} loaded={len(instruments)} "
        f"skipped_index_series={skipped_index_series} skipped_no_symbol={skipped_no_symbol} duplicates={duplicate_count} "
        f"resolved_from_token={resolved_from_token} resolved_from_symbol={resolved_from_symbol}",
        flush=True,
    )
    return instruments, meta_map


def _build_scanner_daily_index_instruments(
    db,
    cash_by_exchange_symbol: dict[str, dict[str, Any]],
    cash_by_token: dict[str, dict[str, Any]],
) -> tuple[list[str], dict[str, dict[str, Any]]]:
    instruments: list[str] = []
    meta_map: dict[str, dict[str, Any]] = {}
    seen: set[str] = set()
    skipped_unresolved = 0
    skipped_no_tradingsymbol = 0
    duplicate_count = 0
    resolved_from_token = 0
    resolved_from_symbol = 0

    rows = list(
        db[INDEX_STOCKS_COLLECTION].find(
            {},
            {"_id": 0, "filter_symbol": 1, "name": 1, "symbol": 1, "tradingsymbol": 1, "kite_token": 1, "exchange": 1},
        )
    )

    for row in rows:
        filter_symbol = str(row.get("filter_symbol") or "").strip().lower()
        index_meta = None
        for candidate in (
            str(row.get("filter_symbol") or "").strip(),
            str(row.get("name") or "").strip(),
            str(row.get("symbol") or "").strip(),
            str(row.get("tradingsymbol") or "").strip(),
        ):
            if not candidate:
                continue
            index_meta = _resolve_index_identity({"symbol": candidate, "name": candidate, "tradingsymbol": candidate})
            if index_meta:
                break
        normalized_symbol = str(index_meta[1]).strip().lower() if index_meta else filter_symbol
        default_index = next(
            (
                item for item in DEFAULT_SCANNER_INDEXES
                if str(item.get("normalized_symbol") or "").strip().lower() == normalized_symbol
            ),
            None,
        )
        if not default_index:
            skipped_unresolved += 1
            continue
        exchange = str(row.get("exchange") or ("BSE" if default_index["lookup_symbol"] == "SENSEX" else "NSE")).strip().upper()
        token = str(row.get("kite_token") or row.get("instrument_token") or row.get("exchange_token") or "").strip()
        inst = cash_by_token.get(token) if token else None
        if inst:
            tradingsymbol = str(inst.get("tradingsymbol") or "").strip()
            exchange = str(inst.get("exchange") or exchange).strip().upper() or exchange
            resolved_from_token += 1
        else:
            base_symbol = str(row.get("tradingsymbol") or default_index.get("raw_symbol") or "").strip()
            inst = cash_by_exchange_symbol.get(f"{exchange}:{base_symbol.upper()}") if base_symbol else None
            tradingsymbol = str((inst or {}).get("tradingsymbol") or base_symbol).strip()
            if inst:
                exchange = str(inst.get("exchange") or exchange).strip().upper() or exchange
                resolved_from_symbol += 1
        if not tradingsymbol:
            skipped_no_tradingsymbol += 1
            continue
        instrument = f"{exchange}:{tradingsymbol}"
        if instrument in seen:
            duplicate_count += 1
            continue
        seen.add(instrument)
        instruments.append(instrument)
        meta_map[instrument] = {
            **row,
            "symbol": row.get("symbol") or default_index.get("lookup_symbol"),
            "tradingsymbol": tradingsymbol,
            "exchange": exchange,
            "normalized_symbol": normalized_symbol,
        }

    print(
        f"📗 Index loader: total_rows={len(rows)} loaded={len(instruments)} "
        f"skipped_unresolved={skipped_unresolved} skipped_no_tradingsymbol={skipped_no_tradingsymbol} duplicates={duplicate_count} "
        f"resolved_from_token={resolved_from_token} resolved_from_symbol={resolved_from_symbol}",
        flush=True,
    )
    return instruments, meta_map


def _fetch_kite_quotes_in_batches(kite, instruments: list[str], *, batch_size: int = 500) -> tuple[dict[str, Any], int, list[dict[str, Any]]]:
    if not instruments:
        return {}, 0, []

    quotes: dict[str, Any] = {}
    total_batches = 0
    missing_info: list[dict[str, Any]] = []
    for idx, batch in enumerate(_chunkify_strings(instruments, batch_size), start=1):
        total_batches = idx
        print(f"📦 Quote batch {idx} ({len(batch)} instruments)", flush=True)
        batch_quotes = kite.quote(batch) or {}
        quotes.update(batch_quotes)
        missing = [instrument for instrument in batch if instrument not in batch_quotes]
        print(f"✅ Quote batch {idx} completed fetched={len(batch_quotes)} missing={len(missing)}", flush=True)
        if missing:
            print(f"⚠️ Missing quotes in batch {idx}: {missing[:20]}", flush=True)
            retry_success = 0
            still_missing: list[str] = []
            for instrument in missing:
                try:
                    single_quote = kite.quote([instrument]) or {}
                except Exception as exc:
                    still_missing.append(instrument)
                    missing_info.append({"instrument": instrument, "reason": f"retry_error:{exc}"})
                    continue
                if instrument in single_quote:
                    quotes[instrument] = single_quote[instrument]
                    retry_success += 1
                else:
                    still_missing.append(instrument)
                    missing_info.append({"instrument": instrument, "reason": "not_returned_by_quote_api"})
            print(
                f"🔁 Quote batch {idx} retry completed retry_success={retry_success} still_missing={len(still_missing)}",
                flush=True,
            )
            if still_missing:
                print(f"❌ Still missing after retry: {still_missing[:20]}", flush=True)
    return quotes, total_batches, missing_info


def _scanner_daily_quote_timestamp(payload: dict[str, Any]) -> datetime:
    dt = payload.get("timestamp") or payload.get("last_trade_time") or datetime.now(timezone.utc)
    return dt if isinstance(dt, datetime) else datetime.now(timezone.utc)


def _transform_scanner_daily_stock_quote(instrument: str, payload: dict[str, Any], meta: dict[str, Any]) -> dict[str, Any]:
    dt = _scanner_daily_quote_timestamp(payload)
    ohlc = payload.get("ohlc") or {}
    symbol = str(meta.get("symbol") or instrument.split(":", 1)[-1]).strip().upper()
    token = str(
        meta.get("kite_token")
        or meta.get("token")
        or meta.get("instrument_token")
        or payload.get("instrument_token")
        or ""
    ).strip()
    return {
        "h_symbol": symbol,
        "ch_timestamp": dt.strftime("%Y-%m-%d"),
        "ch_series": str(meta.get("series") or "EQ").strip() or "EQ",
        "ch_opening_price": ohlc.get("open"),
        "ch_high_price": ohlc.get("high"),
        "ch_low_price": ohlc.get("low"),
        "ch_closing_price": payload.get("last_price"),
        "ch_previous_cls_price": ohlc.get("close"),
        "ch_last_traded_price": payload.get("last_price"),
        "ch_tot_traded_val": payload.get("volume"),
        "ch_52week_high_price": ohlc.get("high"),
        "ch_52week_low_price": ohlc.get("low"),
        "ch_unix_timestamp": calendar.timegm(dt.utctimetuple()),
        "ch_utc_timestamp": dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "h_symbol_token": token,
    }


def _transform_scanner_daily_index_quote(payload: dict[str, Any], meta: dict[str, Any]) -> dict[str, Any]:
    dt = _scanner_daily_quote_timestamp(payload)
    ohlc = payload.get("ohlc") or {}
    last_price = _safe_float(payload.get("last_price"))
    open_price = _safe_float(ohlc.get("open"), last_price)
    high_price = _safe_float(ohlc.get("high"), last_price)
    low_price = _safe_float(ohlc.get("low"), last_price)
    previous_close = _safe_float(ohlc.get("close"), last_price)
    net_change_pct = _safe_float(payload.get("net_change"))
    if previous_close > 0 and last_price > 0:
        net_change_pct = round(((last_price - previous_close) / previous_close) * 100.0, 2)
    else:
        net_change_pct = 0.0
    return {
        "i_symbol": str(meta.get("normalized_symbol") or "").strip(),
        "ih_timestamp": dt.strftime("%Y-%m-%d"),
        "i_open_price": open_price,
        "i_high_price": high_price,
        "i_low_price": low_price,
        "i_last_traded_price": last_price,
        "i_close_price": last_price,
        "i_previous_close": previous_close,
        "i_volume": payload.get("volume") or 0,
        "i_ch": net_change_pct,
        "i_unix_timestamp": calendar.timegm(dt.utctimetuple()),
    }


def _bulk_upsert_scanner_daily_quotes(
    target_col,
    docs: list[dict[str, Any]],
    key_fields: tuple[str, str],
    batch_size: int = 1000,
    fallback_symbol_field: str | None = None,
) -> int:
    if not docs:
        return 0

    total = 0
    skipped_missing_key = 0
    fallback_key_used = 0
    for start in range(0, len(docs), batch_size):
        batch = docs[start:start + batch_size]
        ops: list[UpdateOne] = []
        for doc in batch:
            key_value = doc.get(key_fields[0])
            ts_value = doc.get(key_fields[1])
            if not ts_value:
                skipped_missing_key += 1
                continue
            if key_value:
                query = {key_fields[0]: key_value, key_fields[1]: ts_value}
            elif fallback_symbol_field and doc.get(fallback_symbol_field):
                fallback_key_used += 1
                query = {fallback_symbol_field: doc.get(fallback_symbol_field), key_fields[1]: ts_value}
            else:
                skipped_missing_key += 1
                continue
            ops.append(UpdateOne(query, {"$set": doc}, upsert=True))
        if not ops:
            continue
        result = target_col.bulk_write(ops, ordered=False)
        total += int(result.upserted_count or 0) + int(result.modified_count or 0)
    print(
        f"💾 {target_col.name}: upserts={total} fallback_key_used={fallback_key_used} skipped_missing_key={skipped_missing_key}",
        flush=True,
    )
    return total


def _build_scanner_daily_dhan_stock_instruments(db) -> tuple[list[int], dict[str, dict[str, Any]]]:
    """Dhan equivalent of _build_scanner_daily_stock_instruments — keys the meta
    map by "NSE_EQ:{security_id}" instead of "EXCHANGE:TRADINGSYMBOL" since
    Dhan's quote API addresses instruments by numeric security_id, not symbol."""
    rows = list(
        db[STOCKS_COLLECTION].find(
            {},
            {
                "_id": 0, "symbol": 1, "tradingsymbol": 1, "series": 1,
                "kite_token": 1, "token": 1, "instrument_token": 1,
                "dhan_security_id": 1,
            },
        )
    )
    security_ids: list[int] = []
    meta_map: dict[str, dict[str, Any]] = {}
    seen: set[int] = set()
    skipped_no_id = 0

    for row in rows:
        if str(row.get("series") or "").strip().lower() == "index":
            continue
        raw_id = str(row.get("dhan_security_id") or "").strip()
        try:
            security_id = int(float(raw_id)) if raw_id else 0
        except (ValueError, TypeError):
            security_id = 0
        if not security_id:
            skipped_no_id += 1
            continue
        if security_id in seen:
            continue
        seen.add(security_id)
        security_ids.append(security_id)
        meta_map[f"NSE_EQ:{security_id}"] = row

    print(
        f"📘 Dhan stock loader: total_rows={len(rows)} loaded={len(security_ids)} skipped_no_id={skipped_no_id}",
        flush=True,
    )
    return security_ids, meta_map


def _build_scanner_daily_dhan_index_instruments(db) -> tuple[dict[str, list[int]], dict[str, dict[str, Any]]]:
    """Dhan equivalent of _build_scanner_daily_index_instruments. Returns
    ({segment: [security_id, ...]}, {"segment:security_id": meta}) — segment
    (IDX_I for a true index, NSE_EQ for an equity-listed ETF like GOLDBEES)
    and security_id both come straight from each row's own dhan_segment /
    dhan_security_id in scanner_index_stocks, same as sync_scanner_historical_data's
    Dhan branch — no hardcoded per-symbol dict."""
    index_rows = _load_scanner_index_master(db, {})
    ids_by_segment: dict[str, list[int]] = {}
    meta_map: dict[str, dict[str, Any]] = {}
    skipped_no_id = 0

    for kite_key, index_row in index_rows.items():
        segment = str(index_row.get("dhan_segment") or "").strip().upper()
        try:
            security_id = int(str(index_row.get("dhan_security_id") or "0").strip() or 0)
        except (TypeError, ValueError):
            security_id = 0
        if not segment or not security_id:
            skipped_no_id += 1
            continue
        ids_by_segment.setdefault(segment, []).append(security_id)
        meta_map[f"{segment}:{security_id}"] = {
            "normalized_symbol": index_row["normalized_symbol"],
            "raw_symbol": index_row["raw_symbol"],
        }

    print(
        f"📗 Dhan index loader: loaded={sum(len(v) for v in ids_by_segment.values())} skipped_no_id={skipped_no_id}",
        flush=True,
    )
    return ids_by_segment, meta_map


def _fetch_dhan_quotes_in_batches(
    client_id: str,
    access_token: str,
    ids_by_segment: dict[str, list[int]],
    *,
    batch_size: int = 500,
    _retry: int = 5,
) -> tuple[dict[str, dict[str, Any]], int, bool]:
    """Bulk-fetch today's OHLC for every id in ids_by_segment via Dhan's
    /v2/marketfeed/quote — one call covers up to ~500 ids per segment (same cap
    broker_gateway.py's own quote batching uses), so the whole stocks_list +
    index master fits in a handful of requests on the shared ~1 req/sec Dhan
    rate gate (wait_for_dhan_slot, via dhan_quote_post_blocking) instead of one
    request per symbol like sync_scanner_historical_data's chart-endpoint loop.
    Each returned payload is normalized to carry "instrument_token" so it can
    feed straight into _transform_scanner_daily_stock_quote /
    _transform_scanner_daily_index_quote unchanged — Dhan's quote packet
    already uses the same ohlc/last_price/volume shape Kite's quote() does.
    A security_id Dhan doesn't recognize (stale/wrong DB data) is simply
    absent from the response — no retry burned on it.

    A 429 on the whole batch (the shared wait_for_dhan_slot pacing throttles
    calls but doesn't guarantee staying under Dhan's limit when other
    processes are also hitting the same account concurrently) now retries
    with backoff instead of being dropped silently — confirmed by direct
    testing that the stock batch (fetched first, needs 2 calls for ~750 ids)
    used to lose the whole snapshot's stock side whenever the account was
    still cooling down from an earlier 429, while the much smaller index
    batch (1 call) right after it would succeed once the window cleared —
    same shape as post_dhan_chart_request's/_dhan_post_with_retry's existing
    DH-904/905 retry loop for the historical-candle endpoints, applied here
    too instead of leaving this one Dhan caller as the odd one out.
    """
    quotes: dict[str, dict[str, Any]] = {}
    hit_rate_limit = False
    if not ids_by_segment:
        return quotes, 0, hit_rate_limit
    max_len = max((len(ids) for ids in ids_by_segment.values()), default=0)
    num_batches = (max_len + batch_size - 1) // batch_size if max_len else 0

    for batch_idx in range(num_batches):
        req_body = {
            segment: ids[batch_idx * batch_size:(batch_idx + 1) * batch_size]
            for segment, ids in ids_by_segment.items()
            if ids[batch_idx * batch_size:(batch_idx + 1) * batch_size]
        }
        if not req_body:
            continue
        print(f"📦 Dhan quote batch {batch_idx + 1}/{num_batches} segments={list(req_body.keys())}", flush=True)

        extra_backoff = 0.0
        resp = None
        for attempt in range(1, _retry + 1):
            if extra_backoff:
                time.sleep(extra_backoff)
            resp = _dhan_quote_post_blocking(req_body, access_token, client_id, timeout=15.0)
            status = getattr(resp, "status_code", None)
            if status == 200:
                break
            if status == 429:
                hit_rate_limit = True
                extra_backoff = min(8.0, extra_backoff * 2 or 2.0)
                print(
                    f"⚠️ Dhan quote batch {batch_idx + 1} got 429 (attempt {attempt}/{_retry}), "
                    f"backing off {extra_backoff}s",
                    flush=True,
                )
                continue
            print(f"⚠️ Dhan quote batch {batch_idx + 1} failed status={status}", flush=True)
            break

        if resp is None or resp.status_code != 200:
            print(
                f"⚠️ Dhan quote batch {batch_idx + 1} gave up after "
                f"{attempt if resp is not None else 0} attempt(s), status={getattr(resp, 'status_code', None)}",
                flush=True,
            )
            continue

        raw = resp.json()
        data = raw.get("data") or raw
        for segment in req_body.keys():
            for security_id, payload in (data.get(segment) or {}).items():
                if not isinstance(payload, dict):
                    continue
                payload = dict(payload)
                payload["instrument_token"] = str(security_id)
                quotes[f"{segment}:{security_id}"] = payload

    return quotes, num_batches, hit_rate_limit


_SCANNER_SYNC_TELEGRAM_CATEGORY = "scanner"


def _notify_scanner_daily_snapshot_telegram(message: str) -> None:
    """Fire-and-forget Telegram alert for sync_scanner_daily_market_snapshot's
    outcome — routed to its own 'scanner' bot-config category (admin_chat_id
    set via shared/manage_telegram_bots.py) rather than the shared 'common'
    category, so this doesn't also start forwarding every unrelated
    live-trading admin alert (order errors, risk-monitor errors, ...) that
    already calls notify_admin(category='common') elsewhere in this app.
    Never raises — same fire-and-forget contract notify_admin itself has."""
    try:
        from features.telegram_notifier import notify_admin
        notify_admin("scanner_daily_snapshot", message, category=_SCANNER_SYNC_TELEGRAM_CATEGORY)
    except Exception as exc:
        print(f"⚠️ Telegram notify_admin failed: {exc}", flush=True)


def sync_scanner_daily_market_snapshot() -> dict[str, Any]:
    try:
        return _sync_scanner_daily_market_snapshot_impl()
    except Exception as exc:
        _notify_scanner_daily_snapshot_telegram(
            f"FAILED — scanner daily market snapshot did not complete.\nerror={exc}"
        )
        raise


_ANGEL_SNAPSHOT_EARLIEST_IST = (15, 31)  # NSE closes 15:30; before this the quote is intraday, not the day's close


def _angel_quote_date(item: dict[str, Any], field: str) -> str:
    """YYYY-MM-DD of an Angel quote time field ("09-Dec-2026 15:29:59"); "" when absent or the
    1970 placeholder Angel sends for indexes (which have no trades)."""
    raw = str(item.get(field) or "").strip()
    for fmt in ("%d-%b-%Y %H:%M:%S", "%d-%m-%Y %H:%M:%S", "%Y-%m-%d %H:%M:%S"):
        try:
            day = datetime.strptime(raw, fmt)
        except ValueError:
            continue
        return "" if day.year < 2000 else day.strftime("%Y-%m-%d")
    return ""


def _sync_scanner_daily_snapshot_from_angelone(
    db, started_at: datetime, *, dry_run: bool = False, now_override: datetime | None = None,
) -> dict[str, Any]:
    """Today's daily candle for every stock and index from Angel One market quotes (FULL mode,
    50 instruments per call, so the whole list takes about a minute).

    Written exactly like the NSE bhavcopy sync (_sync_scanner_historical_from_bhavcopy): same
    (h_symbol, ch_timestamp) / (i_symbol, ih_timestamp) keys, same fields, same split/bonus
    adjustment — so the 19:00 bhavcopy run later overwrites these rows with NSE's official
    figures instead of adding new ones. Safety checks:
      • refuses to run before 15:31 IST (the price would be intraday, not the close);
      • a stock whose last trade is not today (suspended / no trade) is skipped, never stamped
        with today's date;
      • a candle with a zero/negative price or high/low not enclosing open/close is skipped.
    dry_run / now_override are for checking: build the rows without writing, as of another time.
    """
    from scanner.angelone import fetch_angelone_quotes

    now_ist = now_override.astimezone(_IST) if now_override else datetime.now(_IST)
    if (now_ist.hour, now_ist.minute) < _ANGEL_SNAPSHOT_EARLIEST_IST:
        raise ValueError(
            f"Daily snapshot runs after NSE close (from {_ANGEL_SNAPSHOT_EARLIEST_IST[0]}:{_ANGEL_SNAPSHOT_EARLIEST_IST[1]:02d} IST); "
            f"it is {now_ist:%H:%M} IST now, so prices would be intraday."
        )
    today = now_ist.strftime("%Y-%m-%d")
    prev_day = (now_ist.date() - timedelta(days=1)).isoformat()
    print(f"✅ Angel One snapshot for {today}", flush=True)

    # instruments ---------------------------------------------------------------
    stock_rows = [
        r for r in db[STOCKS_COLLECTION].find(
            {}, {"_id": 0, "symbol": 1, "tradingsymbol": 1, "series": 1, "kite_token": 1, "token": 1,
                 "tokens": 1, "instrument_token": 1, "exchange_token": 1, "code": 1, "angelone_symbol_id": 1},
        )
        if str(r.get("series") or "").strip().lower() != "index"
    ]
    stock_by_token: dict[str, dict[str, Any]] = {}
    stock_no_angel_id: list[str] = []
    for r in stock_rows:
        sym, kite_tok = _resolve_stock_kite_token(r)
        angel_id = str(r.get("angelone_symbol_id") or "").strip()
        if not sym:
            continue
        if not angel_id.isdigit():
            stock_no_angel_id.append(sym)
            continue
        stock_by_token[angel_id] = {"symbol": sym, "token": kite_tok, "angel_id": angel_id}

    index_master = _load_scanner_index_master(db, {})
    index_by_key: dict[tuple[str, str], dict[str, Any]] = {}
    index_no_angel_token: list[str] = []
    for row in index_master.values():
        ex, tok = row.get("angelone_exchange") or "", row.get("angelone_token") or ""
        if not ex or not tok:
            index_no_angel_token.append(row["normalized_symbol"])
            continue
        index_by_key[(ex, tok)] = row
    print(f"✅ Instruments: stocks={len(stock_by_token)} indexes={len(index_by_key)}", flush=True)

    # quotes ----------------------------------------------------------------------
    request: dict[str, list[str]] = {"NSE": list(stock_by_token)}
    for (ex, tok) in index_by_key:
        request.setdefault(ex, []).append(tok)
    quotes = fetch_angelone_quotes(db, request, mode="FULL")
    print(f"✅ Angel One quotes received: {len(quotes)}", flush=True)

    def _candle(item: dict[str, Any]) -> tuple[float, float, float, float, float, float] | None:
        try:
            o, h, l, c = (float(item.get(k) or 0) for k in ("open", "high", "low", "ltp"))
            pc = float(item.get("close") or 0)
            v = float(item.get("tradeVolume") or 0)
        except (TypeError, ValueError):
            return None
        if min(o, h, l, c) <= 0 or h + 1e-6 < max(o, c, l) or l - 1e-6 > min(o, c, h):
            return None
        return o, h, l, c, pc, v

    adj_cache: dict = {}
    stock_ops: list[UpdateOne] = []
    stock_missing: list[str] = []
    stock_not_traded: list[str] = []
    stock_invalid: list[str] = []
    for angel_id, meta in stock_by_token.items():
        sym = meta["symbol"]
        item = quotes.get(("NSE", angel_id))
        if not item:
            stock_missing.append(sym)
            continue
        if _angel_quote_date(item, "exchTradeTime") != today:
            stock_not_traded.append(sym)
            continue
        candle = _candle(item)
        if not candle:
            stock_invalid.append(sym)
            continue
        o, h, l, c, pc, v = candle
        mult = adjustment_multiplier(db, sym, today, adj_cache)
        prev_mult = adjustment_multiplier(db, sym, prev_day, adj_cache)
        stock_ops.append(UpdateOne(
            {"h_symbol": sym, "ch_timestamp": today},
            {"$set": {
                "h_symbol": sym,
                "token": meta["token"],
                "angelone_symbol_id": angel_id,
                "ch_timestamp": today,
                "ch_series": "EQ",
                "ch_opening_price": round(o * mult, 2),
                "ch_high_price": round(h * mult, 2),
                "ch_low_price": round(l * mult, 2),
                "ch_closing_price": round(c * mult, 2),
                "ch_volume": int(round(v / mult)) if mult else int(v),
                "ch_previous_cls_price": round(pc * prev_mult, 2) if pc > 0 else None,
            }},
            upsert=True,
        ))

    index_ops: list[UpdateOne] = []
    index_missing: list[str] = []
    index_not_traded: list[str] = []
    index_invalid: list[str] = []
    # Indexes carry no trade time, only the feed time (which ticks even before the open), so they
    # are only written when the stocks show that today really was a trading session.
    session_today = bool(stock_ops)
    for key, row in index_by_key.items():
        sym = row["normalized_symbol"]
        item = quotes.get(key)
        if not item:
            index_missing.append(sym)
            continue
        quote_day = _angel_quote_date(item, "exchTradeTime") or _angel_quote_date(item, "exchFeedTime")
        if not session_today or quote_day != today:
            index_not_traded.append(sym)
            continue
        candle = _candle(item)
        if not candle:
            index_invalid.append(sym)
            continue
        o, h, l, c, pc, v = candle
        prev_close = pc or c
        index_ops.append(UpdateOne(
            {"i_symbol": sym, "ih_timestamp": today},
            {"$set": {
                "i_symbol": sym,
                "index_symbol": row.get("raw_symbol") or sym,
                "ih_timestamp": today,
                "i_open_price": round(o, 2),
                "i_high_price": round(h, 2),
                "i_low_price": round(l, 2),
                "i_close_price": round(c, 2),
                "i_volume": int(v),
                "i_previous_close": round(prev_close, 2),
                "i_ch": round((c - prev_close) / prev_close * 100.0, 2) if prev_close > 0 else 0.0,
            }},
            upsert=True,
        ))

    if dry_run:
        return {"date": today, "stock_ops": stock_ops, "index_ops": index_ops, "stock_missing": stock_missing,
                "stock_not_traded": stock_not_traded, "stock_invalid": stock_invalid, "stock_no_angel_id": stock_no_angel_id,
                "index_missing": index_missing, "index_not_traded": index_not_traded, "index_invalid": index_invalid,
                "index_no_angel_token": index_no_angel_token}

    # rows written = new (upserted) + already there for today (matched, updated or unchanged)
    stock_done = index_done = 0
    if stock_ops:
        res = db[HISTORY_COLLECTION].bulk_write(stock_ops, ordered=False)
        stock_done = int(res.upserted_count or 0) + int(res.matched_count or 0)
    if index_ops:
        res = db[INDEX_HISTORY_COLLECTION].bulk_write(index_ops, ordered=False)
        index_done = int(res.upserted_count or 0) + int(res.matched_count or 0)

    elapsed = round((datetime.now(timezone.utc) - started_at).total_seconds(), 2)
    print(f"🎉 Angel One snapshot {today}: stocks={stock_done} indexes={index_done} elapsed={elapsed}s", flush=True)

    problems = {
        "stocks: no quote": stock_missing, "stocks: not traded today": stock_not_traded,
        "stocks: bad candle": stock_invalid, "stocks: no angelone_symbol_id": stock_no_angel_id,
        "indexes: no quote": index_missing, "indexes: not traded today": index_not_traded,
        "indexes: bad candle": index_invalid, "indexes: no Angel token (bhavcopy fills them)": index_no_angel_token,
    }
    detail = "\n".join(f"{k}: {len(v)} ({', '.join(v[:15])}{' …' if len(v) > 15 else ''})" for k, v in problems.items() if v)
    _notify_scanner_daily_snapshot_telegram(
        f"{'SUCCESS' if not (stock_missing or stock_invalid or index_missing or index_invalid) else 'PARTIAL'} — "
        f"scanner daily snapshot from Angel One ({today})\n"
        f"stocks: {stock_done}/{len(stock_by_token)} written\nindexes: {index_done}/{len(index_by_key)} written\n"
        f"elapsed={elapsed}s" + (f"\n{detail}" if detail else "")
    )
    return {
        "status": "success",
        "source": "angelone",
        "message": "Scanner daily market snapshot synced from Angel One.",
        "date": today,
        "stock_instruments": len(stock_by_token),
        "index_instruments": len(index_by_key),
        "stock_quotes": sum(1 for k in quotes if k[0] == "NSE" and k[1] in stock_by_token),
        "stock_upserts": stock_done,
        "index_upserts": index_done,
        "stock_missing_quotes": stock_missing,
        "stock_not_traded_today": stock_not_traded,
        "stock_invalid_candles": stock_invalid,
        "stock_without_angelone_id": stock_no_angel_id,
        "index_missing_quotes": index_missing,
        "index_not_traded_today": index_not_traded,
        "index_invalid_candles": index_invalid,
        "index_without_angel_token": index_no_angel_token,
        "elapsed_seconds": elapsed,
    }


def _sync_scanner_daily_market_snapshot_impl() -> dict[str, Any]:
    started_at = datetime.now(timezone.utc)
    print(f"\n🕒 Starting scanner daily market snapshot — {started_at.strftime('%Y-%m-%d %H:%M:%S')} UTC", flush=True)

    db = MongoData()._db
    # Angel One whenever its credentials are set up (TOTP login: no daily token to renew);
    # Dhan / Kite below only as the fallback.
    if db["kite_market_config"].find_one({"broker": "angelone", "api_key": {"$nin": [None, ""]}}, {"_id": 1}):
        return _sync_scanner_daily_snapshot_from_angelone(db, started_at)
    broker = _get_active_broker()

    if broker == "dhan":
        client_id, access_token = _load_dhan_credentials()
        if not access_token or not client_id:
            raise ValueError("Active Dhan credentials not configured.")
        print("✅ Dhan client ready.", flush=True)

        stock_ids, stock_meta_map = _build_scanner_daily_dhan_stock_instruments(db)
        index_ids_by_segment, index_meta_map = _build_scanner_daily_dhan_index_instruments(db)
        print(f"✅ Loaded {len(stock_ids)} stock instruments from {STOCKS_COLLECTION}", flush=True)
        print(
            f"✅ Loaded {sum(len(v) for v in index_ids_by_segment.values())} index instruments from {INDEX_STOCKS_COLLECTION}",
            flush=True,
        )

        stock_quotes, stock_batches, stock_rate_limited = _fetch_dhan_quotes_in_batches(client_id, access_token, {"NSE_EQ": stock_ids})
        index_quotes, index_batches, index_rate_limited = _fetch_dhan_quotes_in_batches(client_id, access_token, index_ids_by_segment)
        hit_rate_limit = stock_rate_limited or index_rate_limited
        stock_missing = [key for key in stock_meta_map if key not in stock_quotes]
        index_missing = [key for key in index_meta_map if key not in index_quotes]
        # Both branches converge on these two names below (return dict, missing-quote
        # logging) — Kite's loader returns them directly, Dhan's meta maps double as
        # the instrument list here so the rest of the function doesn't need to care
        # which broker produced the data.
        stock_instruments = list(stock_meta_map.keys())
        index_instruments = list(index_meta_map.keys())
    else:
        kite = _build_kite_client_from_config()
        print("✅ Kite client ready.", flush=True)
        cash_by_exchange_symbol, cash_by_token = _load_kite_cash_instrument_maps(kite)
        print(
            f"✅ Loaded Kite cash master exchange_symbols={len(cash_by_exchange_symbol)} token_map={len(cash_by_token)}",
            flush=True,
        )

        stock_instruments, stock_meta_map = _build_scanner_daily_stock_instruments(db, cash_by_exchange_symbol, cash_by_token)
        index_instruments, index_meta_map = _build_scanner_daily_index_instruments(db, cash_by_exchange_symbol, cash_by_token)
        print(f"✅ Loaded {len(stock_instruments)} stock instruments from {STOCKS_COLLECTION}", flush=True)
        print(f"✅ Loaded {len(index_instruments)} index instruments from {INDEX_STOCKS_COLLECTION}", flush=True)

        stock_quotes, stock_batches, stock_missing = _fetch_kite_quotes_in_batches(kite, stock_instruments, batch_size=500)
        index_quotes, index_batches, index_missing = _fetch_kite_quotes_in_batches(kite, index_instruments, batch_size=500)
        hit_rate_limit = False  # Kite's quote batching doesn't surface a 429/rate-limit signal the same way

    stock_docs = [
        _transform_scanner_daily_stock_quote(instrument, payload, stock_meta_map[instrument])
        for instrument, payload in stock_quotes.items()
        if instrument in stock_meta_map
    ]
    index_docs = [
        _transform_scanner_daily_index_quote(payload, index_meta_map[instrument])
        for instrument, payload in index_quotes.items()
        if instrument in index_meta_map
    ]

    stock_done = _bulk_upsert_scanner_daily_quotes(
        db[HISTORY_COLLECTION],
        stock_docs,
        ("h_symbol_token", "ch_timestamp"),
        batch_size=1000,
        fallback_symbol_field="h_symbol",
    )
    index_done = _bulk_upsert_scanner_daily_quotes(
        db[INDEX_HISTORY_COLLECTION],
        index_docs,
        ("i_symbol", "ih_timestamp"),
        batch_size=1000,
    )

    elapsed = round((datetime.now(timezone.utc) - started_at).total_seconds(), 2)
    print(
        f"🎉 Snapshot completed. stock_upserts={stock_done} index_upserts={index_done} elapsed={elapsed}s",
        flush=True,
    )
    if stock_missing:
        print(f"⚠️ Stock missing quote count={len(stock_missing)} details={stock_missing[:20]}", flush=True)
    if index_missing:
        print(f"⚠️ Index missing quote count={len(index_missing)} details={index_missing[:20]}", flush=True)

    missing_stock_symbols = [
        str((stock_meta_map.get(key) or {}).get("symbol") or key) for key in stock_missing
    ]
    missing_index_symbols = [
        str((index_meta_map.get(key) or {}).get("normalized_symbol") or key) for key in index_missing
    ]
    if not missing_stock_symbols and not missing_index_symbols:
        telegram_message = (
            f"SUCCESS — scanner daily market snapshot ({started_at:%Y-%m-%d %H:%M})\n"
            f"stocks: {stock_done}/{len(stock_instruments)} imported\n"
            f"indexes: {index_done}/{len(index_instruments)} imported\n"
            f"elapsed={elapsed}s"
        )
    else:
        reason = "RATE LIMIT (Dhan 429) hit during this run" if hit_rate_limit else "not a rate-limit error — check symbol/security_id"
        shown_symbols = (missing_stock_symbols + missing_index_symbols)[:30]
        more = len(missing_stock_symbols) + len(missing_index_symbols) - len(shown_symbols)
        telegram_message = (
            f"PARTIAL FAILURE — scanner daily market snapshot ({started_at:%Y-%m-%d %H:%M})\n"
            f"stocks: {stock_done}/{len(stock_instruments)} imported ({len(missing_stock_symbols)} missing)\n"
            f"indexes: {index_done}/{len(index_instruments)} imported ({len(missing_index_symbols)} missing)\n"
            f"reason: {reason}\n"
            f"missing: {', '.join(shown_symbols)}" + (f" (+{more} more)" if more > 0 else "")
        )
    _notify_scanner_daily_snapshot_telegram(telegram_message)

    return {
        "status": "success",
        "message": "Scanner daily market snapshot synced.",
        "stock_instruments": len(stock_instruments),
        "index_instruments": len(index_instruments),
        "stock_batches": stock_batches,
        "index_batches": index_batches,
        "stock_quotes": len(stock_quotes),
        "index_quotes": len(index_quotes),
        "stock_missing_quotes": stock_missing,
        "index_missing_quotes": index_missing,
        "stock_upserts": stock_done,
        "index_upserts": index_done,
        "elapsed_seconds": elapsed,
        "date": started_at.strftime("%Y-%m-%d"),
    }


# ── live (per-minute) full option chain snapshot ─────────────────────────────
# Separate from LiveOptionChainCollector (live_option_chain_collector.py),
# which writes stock_data.option_chain (NIFTY-only, 30-strike window) for
# algo.simulator's OptionChainManager. This writes option_chain_historical_data
# / option_chain_index_spot — the collections strike_selector.py's backtest
# path and algotest_option_chain_sync.py's manual backfill already use —
# across every F&O index underlying, full unwindowed chain.

# Subset of DHAN_INDEX_SECURITY_IDS / KITE_INDEX_TOKENS that actually has a
# listed F&O option chain — those two id maps also cover broad NSE indices
# (NIFTY100, NIFTY500, ...) that have no options at all.
LIVE_CHAIN_UNDERLYINGS = ("NIFTY", "BANKNIFTY", "FINNIFTY", "MIDCPNIFTY", "SENSEX")

_IST = timezone(timedelta(hours=5, minutes=30))
_LIVE_CHAIN_INDEXES_READY = False


def _ensure_live_chain_indexes(db) -> None:
    """Same unique natural-key indexes algotest_option_chain_sync.py's manual
    backfill creates — idempotent, but only worth the round trip once per
    process, not on every per-minute snapshot call."""
    global _LIVE_CHAIN_INDEXES_READY
    if _LIVE_CHAIN_INDEXES_READY:
        return
    from pymongo import ASCENDING
    db._db["option_chain_historical_data"].create_index(
        [("underlying", ASCENDING), ("expiry", ASCENDING), ("strike", ASCENDING),
         ("type", ASCENDING), ("timestamp", ASCENDING)],
        unique=True, background=True, name="chain_natural_key_uq",
    )
    db._db["option_chain_index_spot"].create_index(
        [("underlying", ASCENDING), ("timestamp", ASCENDING)],
        unique=True, background=True, name="spot_underlying_timestamp_uq",
    )
    _LIVE_CHAIN_INDEXES_READY = True


def _bulk_insert_ignore_dupes(collection, docs: list[dict]) -> int:
    """insert_many(ordered=False), swallowing duplicate-key (11000) errors
    only — a re-run for a minute already written (e.g. two overlapping
    passes) should not raise. Returns the number of docs actually inserted
    (best-effort)."""
    if not docs:
        return 0
    from pymongo.errors import BulkWriteError
    try:
        collection.insert_many(docs, ordered=False)
        return len(docs)
    except BulkWriteError as exc:
        write_errors = exc.details.get("writeErrors", [])
        non_dupe = [e for e in write_errors if e.get("code") != 11000]
        if non_dupe:
            raise
        return len(docs) - len(write_errors)


def _resolve_live_index_spot(underlyings: list[str], broker: str) -> dict[str, float]:
    """
    One batched REST call to get current spot for every underlying in
    `underlyings`, regardless of which broker is active. No WebSocket
    dependency by design — algo.scanner deliberately never starts a broker
    ticker (see scanner_main.py's SKIP_STARTUP_FUNCS), so this always goes
    through the same REST quote path the once-daily snapshot above uses.
    """
    spot: dict[str, float] = {}
    if broker == "dhan":
        sec_ids = {u: DHAN_INDEX_SECURITY_IDS[u] for u in underlyings if u in DHAN_INDEX_SECURITY_IDS}
        if not sec_ids:
            return spot
        client_id, access_token = _load_dhan_credentials()
        if not access_token or not client_id:
            return spot
        try:
            resp = _dhan_quote_post_blocking({"IDX_I": list(sec_ids.values())}, access_token, client_id, timeout=10.0)
            if resp is not None and resp.status_code == 200:
                raw = resp.json()
                idx_data = (raw.get("data") or raw).get("IDX_I") or {}
                for u, sid in sec_ids.items():
                    entry = idx_data.get(str(sid)) or idx_data.get(sid) or {}
                    ltp = float(entry.get("last_price") or 0)
                    if ltp > 0:
                        spot[u] = ltp
        except Exception as exc:
            print(f"[LIVE CHAIN SNAPSHOT] Dhan index spot fetch error: {exc}", flush=True)
    else:
        from features.spot_atm_utils import KITE_INDEX_TOKENS
        toks = {u: KITE_INDEX_TOKENS[u] for u in underlyings if u in KITE_INDEX_TOKENS}
        if not toks:
            return spot
        try:
            kite = _build_kite_client_from_config()
            quotes = kite.quote(list(toks.values())) or {}
            by_token = {q.get("instrument_token"): q for q in quotes.values()}
            for u, tok in toks.items():
                q = by_token.get(tok) or {}
                ltp = float(q.get("last_price") or 0)
                if ltp > 0:
                    spot[u] = ltp
        except Exception as exc:
            print(f"[LIVE CHAIN SNAPSHOT] Kite index spot fetch error: {exc}", flush=True)
    return spot


def sync_live_option_chain_snapshot() -> dict[str, Any]:
    """
    Snapshot the FULL live option chain (real broker LTP via fetch_full_chain
    — the same function the live trade-execution path uses) for every F&O
    index underlying with active contracts in active_option_tokens, across
    every expiry currently listed for it. Writes into the exact same
    collections + document shape algotest_option_chain_sync.py's manual
    AlgoTest-replay backfill uses (option_chain_historical_data,
    option_chain_index_spot) — same unique natural key, same 'close' field
    name — so today's data is real broker-granularity instead of only
    whatever a manual AlgoTest backfill covered, and strike_selector.py's
    backtest path can read it with zero changes.

    Rows with ltp<=0 this tick are skipped rather than written as a fake 0
    close — an unpriced strike should be absent from a minute's snapshot,
    not silently recorded as worthless.

    One pass per call — no internal sleep/loop; see LiveChainSnapshotCollector
    (live_chain_snapshot_collector.py) for the every-~60s-during-market-hours
    driver started/stopped from the admin Monitors page.
    """
    from features.live_option_chain import fetch_full_chain
    from features.market_feed_tokens import active_token_broker_filter

    db = MongoData()
    _ensure_live_chain_indexes(db)
    broker = _get_active_broker()
    tok_col = db._db["active_option_tokens"]
    broker_filter = active_token_broker_filter(db)

    # Phase D of the UTC-standardization plan: option_chain_historical_data
    # is now stored as true UTC (was naive IST) — see the migration script
    # and the paired reader-side fixes in mtm_historical_data.py /
    # option_chain_manager.py.
    now = datetime.now(timezone.utc)
    ts = now.strftime("%Y-%m-%dT%H:%M:%SZ")

    underlyings = sorted({
        str(u).strip().upper()
        for u in tok_col.distinct("instrument", broker_filter)
        if str(u or "").strip().upper() in LIVE_CHAIN_UNDERLYINGS
    })
    if not underlyings:
        print(f"[LIVE CHAIN SNAPSHOT] {ts} no active {broker} underlyings found — skipping", flush=True)
        return {"underlyings": 0, "chain_rows": 0, "spot_rows": 0}

    spot_by_underlying = _resolve_live_index_spot(underlyings, broker)

    chain_docs: list[dict] = []
    spot_docs: list[dict] = []
    for underlying in underlyings:
        spot_price = spot_by_underlying.get(underlying, 0.0)
        if spot_price > 0:
            spot_docs.append({
                "underlying": underlying, "timestamp": ts,
                "token": f"LIVE_{underlying}",
                "close": spot_price, "spot_price": spot_price,
                "source": f"live_{broker}",
            })

        expiries = sorted({
            str(e).strip()[:10]
            for e in tok_col.distinct("expiry", {**broker_filter, "instrument": underlying})
            if e
        })
        for expiry in expiries:
            try:
                chain = fetch_full_chain(db, underlying, expiry, spot_price, leg_id="scanner_live_snapshot")
            except Exception as exc:
                print(f"[LIVE CHAIN SNAPSHOT] {underlying} {expiry} fetch error: {exc}", flush=True)
                continue
            for side in ("CE", "PE"):
                for row in chain.get(side) or []:
                    ltp = float(row.get("ltp") or 0)
                    if ltp <= 0:
                        continue
                    chain_docs.append({
                        "underlying": underlying, "expiry": expiry,
                        "strike": float(row.get("strike") or 0), "type": side,
                        "timestamp": ts, "token": str(row.get("token") or ""),
                        "close": ltp, "oi": int(row.get("oi") or 0),
                        "iv": float(row.get("iv") or 0) or None,
                        "volume": int(row.get("volume") or 0) or None,
                        "source": f"live_{broker}",
                    })

    n_chain = _bulk_insert_ignore_dupes(db._db["option_chain_historical_data"], chain_docs)
    n_spot = _bulk_insert_ignore_dupes(db._db["option_chain_index_spot"], spot_docs)
    print(
        f"[LIVE CHAIN SNAPSHOT] {ts} underlyings={len(underlyings)} "
        f"chain_rows={n_chain}/{len(chain_docs)} spot_rows={n_spot}/{len(spot_docs)}",
        flush=True,
    )
    return {"underlyings": len(underlyings), "chain_rows": n_chain, "spot_rows": n_spot}


def _resolve_kite_access_token_error(exc: Exception) -> str | None:
    message = str(exc or "").strip().lower()
    if not message:
        return None
    if "expired" in message:
        return "Expired Kite access token."
    if any(
        token in message
        for token in (
            "tokenexception",
            "invalid api_key or access_token",
            "invalid access token",
            "incorrect `api_key` or `access_token`",
            "access_token",
            "token is invalid",
        )
    ):
        return "Invalid Kite access token."
    return None


def _to_ymd(value: Any) -> str:
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%d")
    try:
        return pd.to_datetime(value, errors="coerce").strftime("%Y-%m-%d")
    except Exception:
        return str(value or "")[:10]


def _transform_scanner_stock_candles(
    symbol: str,
    token: str,
    candles: list[dict[str, Any]],
    valid_dates: set[str],
) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    previous_close: float | None = None

    for candle in candles:
        candle_date = _to_ymd(candle.get("date"))
        close_price = _safe_float(candle.get("close"), default=0.0)
        if candle_date not in valid_dates:
            if close_price > 0:
                previous_close = close_price
            continue

        out.append(
            {
                "h_symbol": symbol,
                "token": token,
                "ch_timestamp": candle_date,
                "ch_series": "EQ",
                "ch_opening_price": _safe_float(candle.get("open")),
                "ch_high_price": _safe_float(candle.get("high")),
                "ch_low_price": _safe_float(candle.get("low")),
                "ch_closing_price": close_price,
                "ch_volume": int(_safe_float(candle.get("volume"))),
                "ch_previous_cls_price": previous_close,
            }
        )
        if close_price > 0:
            previous_close = close_price

    return out


def _transform_scanner_index_candles(
    normalized_symbol: str,
    raw_symbol: str,
    candles: list[dict[str, Any]],
    valid_dates: set[str],
) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    previous_close: float | None = None

    for candle in candles:
        candle_date = _to_ymd(candle.get("date"))
        close_price = _safe_float(candle.get("close"), default=0.0)
        if candle_date not in valid_dates:
            if close_price > 0:
                previous_close = close_price
            continue

        change_pct = 0.0
        if previous_close and previous_close > 0:
            change_pct = round(((close_price - previous_close) / previous_close) * 100.0, 2)

        out.append(
            {
                "i_symbol": normalized_symbol,
                "index_symbol": raw_symbol,
                "ih_timestamp": candle_date,
                "i_open_price": _safe_float(candle.get("open")),
                "i_high_price": _safe_float(candle.get("high")),
                "i_low_price": _safe_float(candle.get("low")),
                "i_close_price": close_price,
                "i_volume": int(_safe_float(candle.get("volume"))),
                "i_previous_close": previous_close if previous_close is not None else close_price,
                "i_ch": change_pct,
            }
        )
        if close_price > 0:
            previous_close = close_price

    return out


def sync_market_holidays(year: int | None = None) -> dict[str, Any]:
    requested_year = int(year or nse_trade_date()[:4])
    holidays = NSE_MARKET_HOLIDAYS.get(requested_year)
    if not holidays:
        raise ValueError(f"Holiday data not configured for year {requested_year}.")

    db = MongoData()._db
    now = datetime.utcnow().isoformat()
    inserted = 0
    updated = 0

    for holiday in holidays:
        payload = {
            "date": holiday["date"],
            "description": holiday["description"],
            "year": requested_year,
            "updated_at": now,
            "source": "NSE Trading Holidays 2026",
        }
        result = db[MARKET_HOLIDAYS_COLLECTION].update_one(
            {"date": holiday["date"]},
            {"$set": payload, "$setOnInsert": {"created_at": now}},
            upsert=True,
        )
        if result.upserted_id is not None:
            inserted += 1
        elif result.modified_count:
            updated += 1

    return {
        "status": "success",
        "year": requested_year,
        "holiday_count": len(holidays),
        "inserted": inserted,
        "updated": updated,
        "dates": [holiday["date"] for holiday in holidays],
    }


def _sync_scanner_historical_from_bhavcopy(
    db,
    target_dates: set[str],
    stock_rows: list[dict[str, Any]],
    index_rows: dict[str, dict[str, Any]],
    from_dt: datetime,
    to_dt: datetime,
    progress_print,
) -> dict[str, Any]:
    """Two NSE downloads per trading day (CM + index file) instead of one
    broker call per symbol. Rows are upserted on (symbol, date) — bhavcopy is
    NSE's official close, so it overwrites whatever an earlier broker-based
    run or the 16:50 snapshot wrote for that day, and re-running a range is
    harmless.
    """
    stock_collection = db[HISTORY_COLLECTION]
    index_collection = db[INDEX_HISTORY_COLLECTION]

    stock_symbols_written: set[str] = set()
    index_symbols_written: set[str] = set()
    adj_cache: dict = {}   # symbol -> applied corporate-action factors, loaded once per run
    stock_inserted = stock_updated = index_inserted = index_updated = 0
    missing: dict[str, str] = {}
    dates_missing: list[str] = []
    stop_reason = ""

    # stocks that have recent history but are not on the stocks list: keep them syncing too
    extra_tokens: dict[str, Any] = {}
    if SYNC_ALL_KNOWN_STOCKS:
        listed = {_resolve_stock_kite_token(r)[0] for r in stock_rows}
        since = (datetime.now(timezone.utc) - timedelta(days=KNOWN_STOCKS_LOOKBACK_DAYS)).strftime("%Y-%m-%d")
        for r in stock_collection.aggregate([
            {"$match": {"ch_timestamp": {"$gte": since}}},
            {"$sort": {"ch_timestamp": -1}},
            {"$group": {"_id": "$h_symbol", "token": {"$first": "$token"}}},
        ]):
            if r["_id"] and r["_id"] not in listed:
                extra_tokens[str(r["_id"])] = r.get("token")
        progress_print(f"➕ {len(extra_tokens)} more stocks with recent history will be synced besides the stocks list")

    for day_no, date_str in enumerate(sorted(target_dates), start=1):
        if _historical_sync_stop_requested:
            stop_reason = "Stopped by user request."
            progress_print("\n🛑 Stop requested. Ending sync before remaining dates.")
            break

        progress_print(f"\n[{day_no}/{len(target_dates)}] 📅 {date_str}")
        day = datetime.strptime(date_str, "%Y-%m-%d").date()
        prev_day_str = (day - timedelta(days=1)).isoformat()
        stocks = fetch_cm_bhavcopy(day)
        indices = fetch_index_bhavcopy(day)
        if stocks is None and indices is None:
            dates_missing.append(date_str)
            progress_print("   ⏭️ Bhavcopy not published (yet) for this date")
            continue
        stocks = stocks or {}
        indices = indices or {}

        stock_ops: list[UpdateOne] = []
        for row in stock_rows:
            symbol, token = _resolve_stock_kite_token(row)
            if not symbol:
                continue
            candle = stocks.get(symbol) or stocks.get(BHAVCOPY_SYMBOL_ALIASES.get(symbol, ""))
            if not candle or candle["close"] <= 0:
                missing.setdefault(symbol, "not_in_cm_bhavcopy")
                continue
            # History is kept split/bonus/rights/demerger adjusted (scanner/corporate_actions.py).
            # Bhavcopy is the actual traded price, so a day that is before an applied
            # corporate action has to be written on the adjusted basis, or this re-sync of the
            # last few days would undo the adjustment.
            mult = adjustment_multiplier(db, symbol, date_str, adj_cache)
            prev_mult = adjustment_multiplier(db, symbol, prev_day_str, adj_cache)
            stock_ops.append(UpdateOne(
                {"h_symbol": symbol, "ch_timestamp": date_str},
                {"$set": {
                    "h_symbol": symbol,
                    "token": token,
                    "ch_timestamp": date_str,
                    "ch_series": candle["series"],
                    "ch_opening_price": round(candle["open"] * mult, 2),
                    "ch_high_price": round(candle["high"] * mult, 2),
                    "ch_low_price": round(candle["low"] * mult, 2),
                    "ch_closing_price": round(candle["close"] * mult, 2),
                    "ch_volume": int(round(candle["volume"] / mult)) if mult else candle["volume"],
                    "ch_previous_cls_price": round(candle["prev_close"] * prev_mult, 2) if candle["prev_close"] else None,
                }},
                upsert=True,
            ))
            stock_symbols_written.add(symbol)

        for symbol, token in extra_tokens.items():
            candle = stocks.get(symbol)
            if not candle or candle["close"] <= 0:
                continue
            mult = adjustment_multiplier(db, symbol, date_str, adj_cache)
            prev_mult = adjustment_multiplier(db, symbol, prev_day_str, adj_cache)
            fields = {
                "h_symbol": symbol,
                "ch_timestamp": date_str,
                "ch_series": candle["series"],
                "ch_opening_price": round(candle["open"] * mult, 2),
                "ch_high_price": round(candle["high"] * mult, 2),
                "ch_low_price": round(candle["low"] * mult, 2),
                "ch_closing_price": round(candle["close"] * mult, 2),
                "ch_volume": int(round(candle["volume"] / mult)) if mult else candle["volume"],
                "ch_previous_cls_price": round(candle["prev_close"] * prev_mult, 2) if candle["prev_close"] else None,
            }
            if token:
                fields["token"] = token
            stock_ops.append(UpdateOne({"h_symbol": symbol, "ch_timestamp": date_str}, {"$set": fields}, upsert=True))
            stock_symbols_written.add(symbol)

        index_ops: list[UpdateOne] = []
        for kite_key, index_row in index_rows.items():
            normalized_symbol = str(index_row["normalized_symbol"]).strip()
            raw_symbol = str(index_row.get("raw_symbol") or "").strip()
            nse_name = BHAVCOPY_INDEX_NAMES.get(normalized_symbol)
            if nse_name:
                candle = indices.get(nse_name)
            else:
                ticker = raw_symbol.upper().removesuffix("-EQ")
                candle = stocks.get(ticker) or stocks.get(kite_key)
            if not candle or candle["close"] <= 0:
                missing.setdefault(kite_key, "not_in_index_bhavcopy" if nse_name else "no_bhavcopy_mapping")
                continue
            prev_close = candle["prev_close"] or candle["close"]
            change_pct = round(((candle["close"] - prev_close) / prev_close) * 100.0, 2) if prev_close > 0 else 0.0
            index_ops.append(UpdateOne(
                {"i_symbol": normalized_symbol, "ih_timestamp": date_str},
                {"$set": {
                    "i_symbol": normalized_symbol,
                    "index_symbol": raw_symbol,
                    "ih_timestamp": date_str,
                    "i_open_price": candle["open"],
                    "i_high_price": candle["high"],
                    "i_low_price": candle["low"],
                    "i_close_price": candle["close"],
                    "i_volume": candle["volume"],
                    "i_previous_close": prev_close,
                    "i_ch": change_pct,
                }},
                upsert=True,
            ))
            index_symbols_written.add(normalized_symbol)

        if stock_ops:
            res = stock_collection.bulk_write(stock_ops, ordered=False)
            stock_inserted += res.upserted_count
            stock_updated += res.modified_count
        if index_ops:
            res = index_collection.bulk_write(index_ops, ordered=False)
            index_inserted += res.upserted_count
            index_updated += res.modified_count
        progress_print(f"   ✅ {len(stock_ops)} stocks, {len(index_ops)} indexes written")

    # Only report symbols that never got a row — not ones absent for a single day.
    written = stock_symbols_written | {k for k, r in index_rows.items() if r["normalized_symbol"] in index_symbols_written}
    skipped = [{"symbol": sym, "reason": reason} for sym, reason in sorted(missing.items()) if sym not in written]

    if stop_reason:
        progress_print("\n🛑 Scanner historical data sync stopped.")
    else:
        progress_print("\n🎉 Scanner historical data sync (bhavcopy) completed.")
    progress_print(f"   Trading days : {len(target_dates)} (not published: {len(dates_missing)})")
    progress_print(f"   Indexes      : {len(index_symbols_written)} | inserted {index_inserted}, updated {index_updated}")
    progress_print(f"   Stocks       : {len(stock_symbols_written)} | inserted {stock_inserted}, updated {stock_updated}")
    progress_print(f"   Skipped      : {len(skipped)} {[s['symbol'] for s in skipped][:20]}")

    return {
        "status": "success",
        "message": "Historical sync stopped by user." if stop_reason else "Historical sync completed.",
        "data_source": "bhavcopy",
        "stopped": bool(stop_reason),
        "start_date": from_dt.strftime("%Y-%m-%d"),
        "end_date": to_dt.strftime("%Y-%m-%d"),
        "trading_days": sorted(target_dates),
        "dates_not_published": dates_missing,
        "stocks_processed": len(stock_symbols_written),
        "stock_records_inserted": stock_inserted,
        "stock_records_updated": stock_updated,
        "stocks_skipped_existing": 0,
        "indexes_processed": len(index_symbols_written),
        "index_records_inserted": index_inserted,
        "index_records_updated": index_updated,
        "indexes_skipped_existing": 0,
        "skipped": skipped,
    }


def sync_scanner_historical_data(
    start_date: str,
    end_date: str,
    use_universe_list: bool = False,
    source: str = "bhavcopy",
) -> dict[str, Any]:
    """source="bhavcopy" (default) reads NSE's daily bhavcopy files — no
    broker credentials needed; source="broker" keeps the original per-symbol
    Kite/Dhan candle fetch for whichever broker kite_market_config enables.
    """
    def progress_print(message: str = "") -> None:
        print(message, flush=True)
    global _historical_sync_running, _historical_sync_stop_requested

    from_dt = _parse_ymd_date(start_date, field_name="start_date")
    to_dt = _parse_ymd_date(end_date, field_name="end_date")
    if from_dt > to_dt:
        raise ValueError("start_date cannot be after end_date.")

    if _historical_sync_running:
        raise ValueError("Historical sync is already running.")

    _historical_sync_running = True
    _historical_sync_stop_requested = False

    try:
        db = MongoData()._db
        # source=broker used to mean "whichever of Kite/Dhan is enabled"; Dhan is
        # being dropped (paid), so once an angelone doc exists in
        # kite_market_config the broker path fetches from Angel One instead.
        # angelone_web: stocks from the angelone.in chart API (no SmartAPI rate
        # limits), indexes still from SmartAPI — so it is the angelone broker path.
        angel_web = source == "angelone_web"
        if source in ("bhavcopy", "angelone"):
            broker = source
        elif angel_web:
            broker = "angelone"
        elif db["kite_market_config"].find_one({"broker": "angelone"}, {"_id": 1}):
            broker = "angelone"
        else:
            broker = _get_active_broker()
        kite = None
        angel = None
        dhan_access_token = ""
        if broker == "bhavcopy":
            progress_print("📥 Source: NSE bhavcopy (no broker login needed)")
        elif broker == "angelone":
            progress_print("🔐 Logging in to Angel One (TOTP)...")
            angel = _angelone.build_angelone_client(db)
            progress_print("✅ Angel One client ready.")
        elif broker == "dhan":
            progress_print("🔐 Loading Dhan credentials...")
            _, dhan_access_token = _load_dhan_credentials()
            if not dhan_access_token:
                raise ValueError("Dhan access token not configured.")
            progress_print("✅ Dhan client ready.")
        else:
            progress_print("🔐 Loading Kite market config credentials...")
            kite = _build_kite_client_from_config()
            progress_print("✅ Kite client ready.")
        auth_validated = False

        holiday_dates = _load_market_holiday_dates()
        target_dates: set[str] = set()
        current = from_dt
        while current <= to_dt:
            date_str = current.strftime("%Y-%m-%d")
            if current.weekday() < 5 and date_str not in holiday_dates:
                target_dates.add(date_str)
            current += timedelta(days=1)

        progress_print(
            f"\n📅 Fetching scanner historical data from {from_dt.strftime('%Y-%m-%d')} → {to_dt.strftime('%Y-%m-%d')}"
        )
        progress_print(f"📊 Trading days in range: {len(target_dates)}")

        if not target_dates:
            progress_print("⏭️ Selected range contains only market holidays.")
            return {
                "status": "success",
                "message": "Selected range contains only market holidays.",
                "start_date": from_dt.strftime("%Y-%m-%d"),
                "end_date": to_dt.strftime("%Y-%m-%d"),
                "stocks_processed": 0,
                "indexes_processed": 0,
            }

        stock_fields = {
            "_id": 0, "symbol": 1, "tradingsymbol": 1, "name": 1, "series": 1,
            "kite_token": 1, "token": 1, "tokens": 1,
            "instrument_token": 1, "exchange_token": 1, "code": 1,
            "dhan_security_id": 1, "angelone_symbol_id": 1,
        }

        if use_universe_list:
            # Collect unique symbols from all active universe records
            universe_records = list(db[UNIVERSE_STOCK_LIST_COLLECTION].find(
                {"universe_period_end_date": ""},
                {"_id": 0, "filter_symbol": 1, "stocks": 1},
            ))
            universe_symbols: set[str] = set()
            for rec in universe_records:
                for sym in (rec.get("stocks") or []):
                    sym = str(sym or "").strip().upper()
                    if sym:
                        universe_symbols.add(sym)
            progress_print(
                f"📂 Source: scanner_universe_stock_list — "
                f"{len(universe_records)} active records, {len(universe_symbols)} unique symbols"
            )
            rows = list(db[STOCKS_COLLECTION].find(
                {"symbol": {"$in": list(universe_symbols)}},
                stock_fields,
            ))
            # Report symbols in universe but missing from stocks_list
            found_symbols = {str(r.get("symbol") or "").strip().upper() for r in rows}
            missing_from_stocks = sorted(universe_symbols - found_symbols)
            if missing_from_stocks:
                progress_print(
                    f"⚠️ {len(missing_from_stocks)} universe symbols not in scanner_stocks_list "
                    f"(no token): {missing_from_stocks[:10]}"
                )
        else:
            progress_print("📂 Source: scanner_stocks_list")
            rows = list(db[STOCKS_COLLECTION].find({}, stock_fields))
        nse_instrument_map = {} if broker in ("dhan", "bhavcopy", "angelone") else _load_kite_nse_instrument_map(kite)
        index_rows = _load_scanner_index_master(db, nse_instrument_map)

        stock_rows: list[dict[str, Any]] = []
        for row in rows:
            stock_rows.append(row)

        total_items = len(stock_rows) + len(index_rows)
        progress_print(f"📦 Total symbols to process: {total_items} ({len(stock_rows)} stocks, {len(index_rows)} indexes)")

        if broker == "bhavcopy":
            return _sync_scanner_historical_from_bhavcopy(
                db, target_dates, stock_rows, index_rows, from_dt, to_dt, progress_print
            )

        stock_collection = db[HISTORY_COLLECTION]
        index_collection = db[INDEX_HISTORY_COLLECTION]
        delete_from = from_dt.strftime("%Y-%m-%d")
        delete_to = to_dt.strftime("%Y-%m-%d")

        stocks_processed = 0
        indexes_processed = 0
        stock_records_inserted = 0
        index_records_inserted = 0
        stocks_skipped_existing = 0
        indexes_skipped_existing = 0
        skipped: list[dict[str, str]] = []
        processed_items = 0
        stop_reason = ""

        # Pre-load symbols that already have data in this date range (avoid Kite API calls for them)
        existing_stock_symbols: set[str] = set(
            stock_collection.distinct(
                "h_symbol",
                {"ch_timestamp": {"$gte": delete_from, "$lte": delete_to}},
            )
        )
        existing_index_symbols: set[str] = set(
            index_collection.distinct(
                "i_symbol",
                {"ih_timestamp": {"$gte": delete_from, "$lte": delete_to}},
            )
        )
        progress_print(
            f"📋 Already have data: {len(existing_stock_symbols)} stocks, {len(existing_index_symbols)} indexes — will skip these"
        )

        # Pre-load company names: symbol → company_name
        all_symbols = [str(r.get("symbol") or "").strip().upper() for r in stock_rows if r.get("symbol")]
        company_name_map: dict[str, str] = {}
        for doc in db[STOCKS_COLLECTION].find(
            {"symbol": {"$in": all_symbols}},
            {"_id": 0, "symbol": 1, "company_name": 1, "name": 1},
        ):
            sym = str(doc.get("symbol") or "").strip().upper()
            company_name_map[sym] = str(doc.get("company_name") or doc.get("name") or "").strip()

        # Pre-load universe membership: symbol → [filter_symbol, ...]
        universe_membership: dict[str, list[str]] = {}
        for rec in db[UNIVERSE_STOCK_LIST_COLLECTION].find(
            {"universe_period_end_date": ""},
            {"_id": 0, "filter_symbol": 1, "stocks": 1},
        ):
            filter_sym = str(rec.get("filter_symbol") or "").strip()
            for sym in (rec.get("stocks") or []):
                sym = str(sym or "").strip().upper()
                if sym:
                    universe_membership.setdefault(sym, []).append(filter_sym)

        # Fetch a short lookback so previous close remains correct for new inserts.
        fetch_start_base = from_dt - timedelta(days=HISTORICAL_LOOKBACK_BUFFER_DAYS)

        for _, index_row in sorted(index_rows.items()):
            if _historical_sync_stop_requested:
                stop_reason = "Stopped by user request before stock processing."
                progress_print("\n🛑 Stop requested. Ending sync before remaining symbols.")
                break
            kite_key = str(index_row["kite_key"]).strip().upper()
            normalized_symbol = str(index_row["normalized_symbol"]).strip()
            processed_items += 1
            progress_print(f"\n[{processed_items}/{total_items}] 📉 {kite_key or '-'} (index)")

            if normalized_symbol in existing_index_symbols:
                indexes_skipped_existing += 1
                progress_print(f"   ⏭️ Skipped: data already exists for this date range")
                continue

            if broker == "angelone":
                angel_exchange, angel_token = index_row.get("angelone_exchange") or "", index_row.get("angelone_token") or ""
                if not angel_token or not angel_exchange:
                    angel_exchange, angel_token = _angelone.resolve_index_instrument(index_row)
                if not angel_token:
                    skipped.append({"symbol": kite_key, "reason": "missing_angelone_index_token"})
                    progress_print(f"   ⚠️ Skipped: {kite_key} not found in Angel One scrip master")
                    continue
                all_candles = []
                current_from = fetch_start_base
                while current_from <= to_dt:
                    current_to = min(current_from + timedelta(days=_angelone.ANGEL_DAILY_CHUNK_DAYS), to_dt)
                    try:
                        all_candles.extend(_angelone.fetch_angelone_daily_candles(
                            angel, angel_exchange, angel_token, current_from, current_to
                        ))
                        auth_validated = True
                    except ValueError:
                        raise
                    except Exception as exc:
                        skipped.append({"symbol": kite_key, "reason": f"angelone_error:{exc}"})
                        progress_print(f"   ⚠️ Angel One fetch error: {exc}")
                        all_candles = []
                        break
                    current_from = current_to + timedelta(days=1)
            elif broker == "dhan":
                dhan_security_id = str(index_row.get("dhan_security_id") or "").strip()
                dhan_segment = str(index_row.get("dhan_segment") or "").strip().upper()
                is_dhan_index = dhan_segment == "IDX_I"
                dhan_instrument = "INDEX" if is_dhan_index else "EQUITY"
                if not dhan_security_id or not dhan_segment:
                    skipped.append({"symbol": kite_key, "reason": "missing_dhan_index_security_id"})
                    progress_print(f"   ⚠️ Skipped: no dhan_security_id/dhan_segment in scanner_index_stocks for {kite_key}")
                    continue
                all_candles = []
                current_from = fetch_start_base
                # Dhan's /v2/charts/historical (EOD) rejects every IDX_I request with
                # DH-905 regardless of params/date-range — it doesn't support index
                # instruments (see fetch_dhan_daily_index_candles_cached's docstring,
                # already used for this same reason by the chart-feed path below).
                # Daily index bars must instead be derived from /v2/charts/intraday,
                # which caps at 90 days per call instead of the EOD endpoint's 365.
                chunk_days = DHAN_INTRADAY_CHUNK_DAYS if is_dhan_index else DHAN_HISTORICAL_CHUNK_DAYS
                while current_from <= to_dt:
                    current_to = min(current_from + timedelta(days=chunk_days), to_dt)
                    try:
                        if is_dhan_index:
                            all_candles.extend(_fetch_dhan_daily_index_candles_cached(
                                dhan_security_id, dhan_access_token, normalized_symbol, current_from, current_to
                            ))
                        else:
                            all_candles.extend(_fetch_dhan_daily_candles(dhan_access_token, dhan_security_id, dhan_segment, dhan_instrument, current_from, current_to))
                        auth_validated = True
                    except Exception as exc:
                        skipped.append({"symbol": kite_key, "reason": f"dhan_error:{exc}"})
                        progress_print(f"   ⚠️ Dhan fetch error: {exc}")
                        all_candles = []
                        break
                    current_from = current_to + timedelta(days=1)
            else:
                fetch_mode = str(index_row.get("fetch_mode") or "").strip().lower() or (
                    "token" if kite_key in KITE_INDEX_TOKENS else "nse"
                )
                if fetch_mode == "nse":
                    inst = _resolve_nse_index_instrument(
                        nse_instrument_map,
                        kite_key,
                        str(index_row.get("raw_symbol") or ""),
                        str(index_row.get("normalized_symbol") or ""),
                    )
                    index_token = int(str((inst or {}).get("instrument_token") or "0").strip() or 0)
                else:
                    index_token = int(KITE_INDEX_TOKENS.get(kite_key) or 0)
                if not index_token:
                    skipped.append({"symbol": kite_key, "reason": "missing_index_token"})
                    progress_print(f"   ⚠️ Skipped: missing index token ({fetch_mode})")
                    continue

                all_candles = []
                current_from = fetch_start_base
                while current_from <= to_dt:
                    current_to = min(current_from + timedelta(days=HISTORICAL_CHUNK_DAYS), to_dt)
                    try:
                        all_candles.extend(_fetch_kite_daily_candles(kite, index_token, current_from, current_to))
                        auth_validated = True
                    except Exception as exc:
                        token_error = _resolve_kite_access_token_error(exc)
                        if token_error:
                            progress_print(f"   ❌ {token_error}")
                            raise ValueError(token_error) from exc
                        skipped.append({"symbol": kite_key, "reason": f"kite_error:{exc}"})
                        progress_print(f"   ⚠️ Kite fetch error: {exc}")
                        all_candles = []
                        break
                    current_from = current_to + timedelta(days=1)

            if not all_candles:
                progress_print("   ⏭️ No candles fetched")
                continue

            docs = _transform_scanner_index_candles(
                normalized_symbol,
                str(index_row["raw_symbol"]),
                all_candles,
                target_dates,
            )
            if not docs:
                progress_print("   ⏭️ No valid trading-day records to insert")
                continue

            index_collection.insert_many(docs, ordered=False)
            indexes_processed += 1
            index_records_inserted += len(docs)
            progress_print(f"   ✅ Inserted {len(docs)} records")
            progress_print(
                f"   📌 Progress: completed {processed_items}/{total_items} | total inserted {stock_records_inserted + index_records_inserted}"
            )

        if not stop_reason:
            for row in stock_rows:
                if _historical_sync_stop_requested:
                    stop_reason = "Stopped by user request during stock processing."
                    progress_print("\n🛑 Stop requested. Ending sync before remaining symbols.")
                    break
                if broker == "angelone":
                    symbol = str(row.get("symbol") or row.get("tradingsymbol") or "").strip().upper()
                    # Saved per stock by sync_angelone_tokens; master lookup only for rows not yet mapped.
                    token = str(row.get("angelone_symbol_id") or "").strip() or _angelone.resolve_stock(
                        symbol, str(row.get("exchange_token") or row.get("dhan_security_id") or "")
                    )[0]
                    dhan_nse_id = ""
                elif broker == "dhan":
                    symbol, dhan_nse_id = _resolve_stock_dhan_security_id(row)
                    token = dhan_nse_id
                else:
                    symbol, token = _resolve_stock_kite_token(row)
                    dhan_nse_id = ""
                processed_items += 1
                progress_print(f"\n[{processed_items}/{total_items}] 📈 {symbol or '-'} (stock)")
                if not symbol or not token.isdigit():
                    company = company_name_map.get(symbol, "")
                    universes = universe_membership.get(symbol, [])
                    universe_str = ", ".join(universes) if universes else "not in any universe"
                    token_field = {"dhan": "dhan_security_id", "angelone": "angelone_symbol_id"}.get(broker, "kite_token")
                    skipped.append({
                        "symbol": symbol or "-",
                        "reason": f"missing_{token_field}",
                        "company_name": company,
                        "universes": universes,
                    })
                    progress_print(
                        f"   ⚠️ Skipped: missing {token_field}"
                        f" | company={company or '-'}"
                        f" | universe={universe_str}"
                    )
                    continue

                if symbol in existing_stock_symbols:
                    stocks_skipped_existing += 1
                    progress_print(f"   ⏭️ Skipped: data already exists for this date range")
                    continue

                all_candles: list[dict[str, Any]] = []
                current_from = fetch_start_base
                while current_from <= to_dt:
                    if broker == "angelone":
                        chunk_days = 365 if angel_web else _angelone.ANGEL_DAILY_CHUNK_DAYS
                        current_to = min(current_from + timedelta(days=chunk_days), to_dt)
                        try:
                            if angel_web:
                                all_candles.extend(_angelone.fetch_angelone_web_daily_candles(token, current_from, current_to))
                            else:
                                all_candles.extend(_angelone.fetch_angelone_daily_candles(angel, "NSE", token, current_from, current_to))
                            auth_validated = True
                        except ValueError:
                            raise
                        except Exception as exc:
                            skipped.append({"symbol": symbol, "reason": f"angelone_error:{exc}"})
                            progress_print(f"   ⚠️ Angel One fetch error: {exc}")
                            all_candles = []
                            break
                    elif broker == "dhan":
                        current_to = min(current_from + timedelta(days=DHAN_HISTORICAL_CHUNK_DAYS), to_dt)
                        if not dhan_nse_id:
                            skipped.append({"symbol": symbol, "reason": "missing_dhan_nse_security_id"})
                            progress_print(f"   ⚠️ Skipped: no NSE dhan_security_id")
                            all_candles = []
                            break
                        try:
                            batch = _fetch_dhan_daily_candles(dhan_access_token, dhan_nse_id, "NSE_EQ", "EQUITY", current_from, current_to)
                            all_candles.extend(batch)
                            auth_validated = True
                        except Exception as exc:
                            skipped.append({"symbol": symbol, "reason": f"dhan_error:{exc}"})
                            progress_print(f"   ⚠️ Dhan fetch error: {exc}")
                            all_candles = []
                            break
                    else:
                        current_to = min(current_from + timedelta(days=HISTORICAL_CHUNK_DAYS), to_dt)
                        try:
                            all_candles.extend(_fetch_kite_daily_candles(kite, int(token), current_from, current_to))
                            auth_validated = True
                        except Exception as exc:
                            token_error = _resolve_kite_access_token_error(exc)
                            if token_error:
                                progress_print(f"   ❌ {token_error}")
                                raise ValueError(token_error) from exc
                            skipped.append({"symbol": symbol, "reason": f"kite_error:{exc}"})
                            progress_print(f"   ⚠️ Kite fetch error: {exc}")
                            all_candles = []
                            break
                    current_from = current_to + timedelta(days=1)

                if not all_candles:
                    progress_print("   ⏭️ No candles fetched")
                    continue

                if broker == "angelone":
                    # "token" stays the Kite token like every other row; the Angel id gets its own field.
                    docs = _transform_scanner_stock_candles(symbol, _resolve_stock_kite_token(row)[1], all_candles, target_dates)
                    for doc in docs:
                        doc["angelone_symbol_id"] = token
                else:
                    docs = _transform_scanner_stock_candles(symbol, token, all_candles, target_dates)
                if not docs:
                    progress_print("   ⏭️ No valid trading-day records to insert")
                    continue

                stock_collection.insert_many(docs, ordered=False)
                stocks_processed += 1
                stock_records_inserted += len(docs)
                progress_print(f"   ✅ Inserted {len(docs)} records")
                progress_print(
                    f"   📌 Progress: completed {processed_items}/{total_items} | total inserted {stock_records_inserted + index_records_inserted}"
                )

        if not auth_validated and (stock_rows or index_rows):
            broker_label = {"dhan": "Dhan", "angelone": "Angel One"}.get(broker, "Kite")
            progress_print(f"   ❌ Invalid {broker_label} access token.")
            raise ValueError(f"Invalid {broker_label} access token.")

        if stop_reason:
            progress_print(f"\n🛑 Scanner historical data sync stopped.")
            progress_print(f"   Reason       : {stop_reason}")
        else:
            progress_print("\n🎉 Scanner historical data sync completed.")
        progress_print(f"   Trading days : {len(target_dates)}")
        progress_print(f"   Indexes done : {indexes_processed} (skipped existing: {indexes_skipped_existing})")
        progress_print(f"   Stocks done  : {stocks_processed} (skipped existing: {stocks_skipped_existing})")
        progress_print(f"   Total insert : {stock_records_inserted + index_records_inserted}")
        progress_print(f"   Skipped      : {len(skipped)}")

        return {
            "status": "success",
            "message": "Historical sync stopped by user." if stop_reason else "Historical sync completed.",
            "stopped": bool(stop_reason),
            "start_date": delete_from,
            "end_date": delete_to,
            "trading_days": sorted(target_dates),
            "stocks_processed": stocks_processed,
            "stock_records_inserted": stock_records_inserted,
            "stocks_skipped_existing": stocks_skipped_existing,
            "indexes_processed": indexes_processed,
            "index_records_inserted": index_records_inserted,
            "indexes_skipped_existing": indexes_skipped_existing,
            "skipped": skipped,
        }
    finally:
        _historical_sync_running = False
        _historical_sync_stop_requested = False


def _get_active_broker() -> str:
    try:
        db = MongoData()._db
        cfg = db["kite_market_config"].find_one({"enabled": True}, {"broker": 1}) or {}
        return str(cfg.get("broker") or "kite").strip().lower()
    except Exception:
        return "kite"


def _load_kite_quotes(symbols: list[str]) -> tuple[dict[str, float], dict[str, float]]:
    """
    Live LTP for portfolio-detail display, from whichever broker is active
    (kite_market_config.enabled=True) — not hardcoded to kite. This used to
    only ever call Kite, so every load returned ({}, {}) whenever dhan was
    the active feed broker, silently falling back to entry_price for every
    holding. close_map is intentionally left empty here: _build_live_price_map's
    history fallback (_load_latest_closes, actual previous-day close from
    scanner_stock_historical_data) is the more correct source for that and
    already runs whenever this returns nothing for it.

    Backfills anything missing from this fetch (Dhan's shared 1.05s quote
    rate-gate skipping the call because another part of the app just used
    it, or a flaky token-validation ping) from the last successfully-fetched
    price per symbol. Without this, a single transient miss fell straight
    through to entry_price in _build_portfolio_snapshot, which renders as
    mtm/returns of exactly 0 on that refresh even though the position is
    live — the symptom was "same API call, sometimes correct, sometimes
    everything shows 0". save_investment_portfolio (new entries) calls
    _fetch_live_ltp_map directly, not this wrapper, so that path still
    raises and never enters at a stale/cached price.
    """
    if not symbols:
        return {}, {}
    try:
        ltp_map = _fetch_live_ltp_map([{"symbol": symbol} for symbol in symbols])
    except Exception as exc:
        print(f"⚠️ [portfolio detail] live LTP fetch failed, falling back to last-good cache: {exc}", flush=True)
        ltp_map = {}

    _equity_last_good_ltp.update(ltp_map)
    for symbol in symbols:
        if symbol not in ltp_map:
            cached = _equity_last_good_ltp.get(symbol)
            if cached:
                ltp_map[symbol] = cached

    return ltp_map, {}


def _clear_portfolio_summary_cache() -> None:
    _portfolio_summary_cache.clear()


def _build_live_price_map(
    investments: list[dict[str, Any]],
    *,
    allow_history_fallback: bool = True,
    prefetched_ltp_map: dict[str, float] | None = None,
    prefetched_close_map: dict[str, float] | None = None,
) -> tuple[dict[str, float], dict[str, float]]:
    active_symbols = sorted(
        {
            str(item.get("symbol") or "").strip()
            for item in investments
            if int(item.get("position_status", 1) or 1) == 1 and str(item.get("symbol") or "").strip()
        }
    )
    if prefetched_ltp_map is None or prefetched_close_map is None:
        kite_ltp_map, kite_close_map = _load_kite_quotes(active_symbols)
        close_map = dict(kite_close_map)
        if allow_history_fallback:
            for symbol, close in _load_latest_closes(active_symbols).items():
                close_map.setdefault(symbol.upper(), close)
        ltp_map: dict[str, float] = dict(kite_ltp_map)
    else:
        close_map = {
            symbol.upper(): round(_safe_float(prefetched_close_map.get(symbol)), 2)
            for symbol in active_symbols
            if _safe_float(prefetched_close_map.get(symbol)) > 0
        }
        ltp_map = {
            symbol.upper(): round(_safe_float(prefetched_ltp_map.get(symbol)), 2)
            for symbol in active_symbols
            if _safe_float(prefetched_ltp_map.get(symbol)) > 0
        }

    fallback_close_map: dict[str, float] = {}
    fallback_ltp_map: dict[str, float] = {}

    for item in investments:
        symbol = str(item.get("symbol") or "").strip().upper()
        if not symbol:
            continue
        fallback_close = _safe_float(item.get("yesterday_close"))
        if fallback_close > 0 and symbol not in fallback_close_map:
            fallback_close_map[symbol] = round(fallback_close, 2)
        if symbol in ltp_map:
            continue
        live_candidates = (
            item.get("ltp"),
            item.get("last_price"),
            item.get("live_price"),
            item.get("cmp"),
        )
        for candidate in live_candidates:
            live_value = _safe_float(candidate)
            if live_value > 0:
                fallback_ltp_map[symbol] = round(live_value, 2)
                break

    for symbol, close in fallback_close_map.items():
        close_map.setdefault(symbol, close)

    for symbol, live_value in fallback_ltp_map.items():
        ltp_map.setdefault(symbol, live_value)

    for symbol in active_symbols:
        symbol = symbol.upper()
        fallback_ltp = fallback_close_map.get(symbol, 0.0)
        ltp_map.setdefault(symbol, close_map.get(symbol, fallback_ltp))

    return ltp_map, close_map


def _compute_idle_cash(starting_capital: float, investments: list[dict[str, Any]]) -> float:
    """
    Idle (uninvested) cash, derived fresh from the investment ledger's own
    entry/exit records every time — never persisted, so it can't drift out
    of sync no matter how `investments` got to its current state (normal
    trading, a manual edit, an external reset). Realized P&L from every
    exit still on record compounds back in automatically (matches the
    backtest engine's persistent `cash` variable), instead of only ever
    reflecting the original starting_capital/N slot size.
    """
    active_cost = 0.0
    realized_pnl = 0.0
    for row in investments:
        status = int(_safe_float(row.get("position_status"), 1) or 1)
        entry_price = _safe_float(row.get("entry_price"))
        if status == 1:
            qty = int(_safe_float(row.get("position_qty") or row.get("qty"), 0))
            active_cost += entry_price * qty
        elif row.get("exit_price") is not None:
            exit_qty = int(_safe_float(row.get("exit_qty") or row.get("position_qty"), 0))
            realized_pnl += (_safe_float(row.get("exit_price")) - entry_price) * exit_qty
    return starting_capital - active_cost + realized_pnl


def _build_portfolio_snapshot(
    portfolio_doc: dict[str, Any],
    investments: list[dict[str, Any]],
    *,
    include_investments: bool,
    allow_history_fallback: bool = True,
    prefetched_ltp_map: dict[str, float] | None = None,
    prefetched_close_map: dict[str, float] | None = None,
) -> dict[str, Any]:
    symbols = sorted({str(item.get("symbol") or "").strip() for item in investments if str(item.get("symbol") or "").strip()})
    company_map = _load_company_map(symbols) if include_investments else {}
    stock_meta_map = _load_stock_meta_map(symbols) if include_investments else {}
    ltp_map, close_map = _build_live_price_map(
        investments,
        allow_history_fallback=allow_history_fallback,
        prefetched_ltp_map=prefetched_ltp_map,
        prefetched_close_map=prefetched_close_map,
    )

    current_investment = 0.0
    unrealized_returns = 0.0
    realized_returns = 0.0
    day_returns = 0.0
    active_holdings = 0
    enriched_investments: list[dict[str, Any]] = []

    for item in investments:
        symbol = str(item.get("symbol") or "").strip()
        entry_price = _safe_float(item.get("entry_price"))
        quantity = int(_safe_float(item.get("position_qty") or item.get("qty") or item.get("quantity"), 0))
        position_status = int(item.get("position_status", 1) or 1)
        exit_price = _safe_float(item.get("exit_price"), entry_price)

        if position_status == 1:
            ltp = _safe_float(ltp_map.get(symbol), 0.0)
            if ltp <= 0:
                ltp = entry_price
            close = _safe_float(
                item.get("yesterday_close"),
                close_map.get(symbol, ltp if ltp > 0 else entry_price),
            )
            current_investment += entry_price * quantity
            unrealized_returns += (ltp - entry_price) * quantity
            day_returns += (ltp - close) * quantity
            active_holdings += 1
        else:
            ltp = exit_price if exit_price > 0 else entry_price
            close = ltp
            if position_status == 2:
                realized_returns += (ltp - entry_price) * quantity

        if include_investments:
            overall_pnl_amount = (ltp - entry_price) * quantity
            overall_pnl_percent = ((ltp - entry_price) / entry_price * 100.0) if entry_price else 0.0
            today_pnl = (ltp - close) * quantity if position_status == 1 else 0.0
            today_change = ((ltp - close) / close * 100.0) if close and position_status == 1 else 0.0
            investment_row = _serialize_doc(item)
            stock_meta = stock_meta_map.get(symbol, {})
            investment_row.update(
                {
                    "company_name": company_map.get(symbol, symbol or "N/A"),
                    "kite_token": investment_row.get("kite_token") or stock_meta.get("kite_token") or stock_meta.get("token") or "",
                    "token": investment_row.get("token") or stock_meta.get("token") or stock_meta.get("tokens") or stock_meta.get("instrument_token") or stock_meta.get("exchange_token") or stock_meta.get("code") or "",
                    "tokens": investment_row.get("tokens") or stock_meta.get("tokens") or stock_meta.get("token") or "",
                    "instrument_token": investment_row.get("instrument_token") or stock_meta.get("instrument_token") or stock_meta.get("token") or stock_meta.get("tokens") or "",
                    "exchange_token": investment_row.get("exchange_token") or stock_meta.get("exchange_token") or stock_meta.get("code") or "",
                    "investment_amount": round(entry_price * quantity, 2),
                    "ltp": round(ltp, 2),
                    "overall_pnl_amount": round(overall_pnl_amount, 2),
                    "overall_pnl_percent": round(overall_pnl_percent, 2),
                    "today_pnl": round(today_pnl, 2),
                    "today_change": round(today_change, 2),
                    "yesterday_close": round(close, 2),
                }
            )
            enriched_investments.append(investment_row)

    total_returns = realized_returns + unrealized_returns
    current_value = current_investment + total_returns
    current_value = round(current_value, 2)
    total_returns_pct = (total_returns / current_investment * 100.0) if current_investment else 0.0
    day_returns_pct = (day_returns / current_value * 100.0) if current_value else 0.0
    idle_cash = round(_compute_idle_cash(_safe_float(portfolio_doc.get("starting_capital")), investments), 2)

    snapshot = {
        "portfolio_id": str(portfolio_doc.get("_id") or ""),
        "idle_cash": idle_cash,
        "portfolio_name": str(portfolio_doc.get("strategy_name") or portfolio_doc.get("name") or "Unnamed").strip() or "Unnamed",
        "strategy_name": str(portfolio_doc.get("strategy_name") or portfolio_doc.get("name") or "Unnamed").strip() or "Unnamed",
        "portfolio_master_id": str(portfolio_doc.get("portfolio_master_id") or portfolio_doc.get("portfolio_id") or "").strip(),
        "portfolio_master_name": str(portfolio_doc.get("portfolio_master_name") or portfolio_doc.get("portfolio_name") or portfolio_doc.get("name") or portfolio_doc.get("strategy_name") or "Unnamed").strip() or "Unnamed",
        "description": str(portfolio_doc.get("description") or "").strip(),
        "investment_value": round(current_investment, 2),
        "current_value": current_value,
        "realized_returns": round(realized_returns, 2),
        "unrealized_returns": round(unrealized_returns, 2),
        "returns": round(total_returns, 2),
        "return_pct": round(total_returns_pct, 2),
        "returns_percent": round(total_returns_pct, 2),
        "day_returns": round(day_returns, 2),
        "day_returns_percent": round(day_returns_pct, 2),
        "combained_portfilio": bool(portfolio_doc.get("combained_portfilio")),
        "is_live": bool(portfolio_doc.get("is_live", False)),
        "holdings": active_holdings,
        "created_at": _serialize_value(portfolio_doc.get("created_at")),
    }

    if include_investments:
        serialized_portfolio = _serialize_doc(portfolio_doc)
        snapshot.update(
            {
                "strategy_id": snapshot["portfolio_id"],
                "strategy_name": snapshot["portfolio_name"],
                "total_stocks": len([row for row in investments if int(row.get("position_status", 1) or 1) != SKIPPED_STATUS]),
                "current_investment": snapshot["investment_value"],
                "current_value": current_value,
                "realized_returns_value": snapshot["realized_returns"],
                "unrealized_returns_value": snapshot["unrealized_returns"],
                "total_returns_value": snapshot["returns"],
                "total_returns_percent": snapshot["returns_percent"],
                "day_returns_value": snapshot["day_returns"],
                "day_returns_percent": snapshot["day_returns_percent"],
                "investments": enriched_investments,
                "formula": serialized_portfolio.get("formula", ""),
                "strategy_index": serialized_portfolio.get("indexes", ""),
                "sector": serialized_portfolio.get("sectors", ""),
                "starting_capital": _safe_float(serialized_portfolio.get("starting_capital")),
                "entry_rank": serialized_portfolio.get("entry_rank", 0),
                "exit_rank": serialized_portfolio.get("exit_rank", 0),
                "rebalance_frequency": serialized_portfolio.get("rebalance_frequency", ""),
                "rebalance_date": serialized_portfolio.get("rebalance_date", ""),
                "alternative_rebalance_days": serialized_portfolio.get("alternative_rebalance_days", []),
                "position_sizing": serialized_portfolio.get("position_sizing", ""),
                "timestamp": datetime.utcnow().isoformat(),
                "uncorrelated_asset_status": bool(serialized_portfolio.get("uncorrelated_asset_status", False)),
                "uncorrelated_asset_allocation": _safe_float(serialized_portfolio.get("uncorrelated_asset_allocation")),
                "uncorrelated_asset_type": serialized_portfolio.get("uncorrelated_asset_type", "gold_bees"),
                "stocks_ltp": {key: round(_safe_float(value), 2) for key, value in ltp_map.items()},
                "portfolio": serialized_portfolio,
            }
        )

    return snapshot


def get_indexes() -> list[dict[str, str]]:
    db = MongoData()._db
    rows = list(
        db["scanner_index_stocks"].find(
            {},
            {"_id": 0, "name": 1, "filter_symbol": 1},
        ).sort("name", 1)
    )
    return [
        {
            "label": str(row.get("name") or row.get("filter_symbol") or "").strip(),
            "value": str(row.get("filter_symbol") or "").strip(),
        }
        for row in rows
        if str(row.get("filter_symbol") or "").strip()
    ]


def get_index_historical_chart_bars(
    i_symbol: str,
    from_ts: int | None = None,
    to_ts: int | None = None,
    resolution: str = "1D",
) -> dict[str, Any]:
    """OHLCV bars for a scanner index, sourced live from whichever broker
    (Kite or Dhan) is currently marked enabled in kite_market_config.

    Important: this endpoint intentionally fetches only one broker-sized chunk
    per request — the max date span depends on both the active broker and the
    interval (Kite: 100/200/400/2000 days for 5min/15-30min/60min/day; Dhan:
    90 days flat for any intraday interval, 365 for daily — see
    _KITE_INTRADAY_RESOLUTION_MAP / _DHAN_INTRADAY_RESOLUTION_MAP /
    *_HISTORICAL_CHUNK_DAYS). The frontend pages backwards/forwards with
    continued requests for adjacent ranges instead of asking for multi-year
    history in one call. Weekly/monthly bars are derived by the frontend from
    daily bars, not fetched here — neither broker has a native week/month
    intraday-style interval worth a round trip for.
    """
    symbol = str(i_symbol or "").strip().lower()
    if not symbol:
        raise ValueError("i_symbol is required.")
    resolution = str(resolution or "1D").strip()

    alias_name = next(
        (broker_symbol for broker_symbol, normalized_symbol in SCANNER_INDEX_ALIASES.values() if normalized_symbol == symbol),
        "",
    )
    if not alias_name:
        raise ValueError(f"No index alias configured for i_symbol={symbol}")

    now_utc = datetime.utcnow()
    from_date = datetime.utcfromtimestamp(from_ts) if from_ts is not None else datetime(2018, 1, 1)
    to_date = datetime.utcfromtimestamp(to_ts) if to_ts is not None else now_utc
    if from_date > to_date:
        raise ValueError("'from' must be less than or equal to 'to'.")

    broker = _get_active_market_data_broker()
    is_intraday = resolution in _KITE_INTRADAY_RESOLUTION_MAP or resolution in _DHAN_INTRADAY_RESOLUTION_MAP

    if not is_intraday:
        if broker == "kite":
            max_chunk_days = HISTORICAL_CHUNK_DAYS
        else:
            # Dhan's /v2/charts/historical (EOD) endpoint rejects every IDX_I
            # request with DH-905 regardless of params/date-range — confirmed
            # by direct testing, it simply doesn't support index instruments,
            # only equities/derivatives. So daily index bars are derived below
            # from /v2/charts/intraday instead, which is capped at 90 days.
            max_chunk_days = DHAN_INTRADAY_CHUNK_DAYS
    elif broker == "kite":
        _, _, max_chunk_days = _KITE_INTRADAY_RESOLUTION_MAP[resolution]
    else:
        _, _, max_chunk_days = _DHAN_INTRADAY_RESOLUTION_MAP[resolution]

    max_chunk_span = timedelta(days=max_chunk_days - 1)
    effective_from = from_date
    effective_to = to_date
    if (effective_to - effective_from) > max_chunk_span:
        effective_from = max(from_date, effective_to - max_chunk_span)

    cache_key = f"{symbol}:{resolution}:{broker}:{int(effective_from.timestamp())}:{int(effective_to.timestamp())}"
    cached = _index_history_chunk_cache.get(cache_key)
    if cached and (time.time() - cached[0]) <= _INDEX_HISTORY_CACHE_TTL_SECONDS:
        print(
            f"[FEED] {symbol} resolution={resolution} broker={broker} "
            f"{effective_from.date()}->{effective_to.date()} ({_format_day_span(effective_from.strftime('%Y-%m-%d'), effective_to.strftime('%Y-%m-%d'))}) "
            f"— served from {_INDEX_HISTORY_CACHE_TTL_SECONDS:.0f}s cache, no API hit",
            flush=True,
        )
        return cached[1]

    wait_event: threading.Event | None = None
    wait_record: dict[str, Any] | None = None
    is_request_leader = False
    with _index_history_chunk_inflight_lock:
        inflight = _index_history_chunk_inflight.get(cache_key)
        if inflight:
            wait_record = inflight
            wait_event = inflight["event"]
            print(
                f"[FEED] {symbol} resolution={resolution} broker={broker} "
                f"{effective_from.date()}->{effective_to.date()} "
                "— waiting on identical in-flight request",
                flush=True,
            )
        else:
            wait_event = threading.Event()
            _index_history_chunk_inflight[cache_key] = {"event": wait_event, "result": None, "error": None}
            is_request_leader = True

    if not is_request_leader:
        wait_event.wait()
        if wait_record and wait_record.get("error") is not None:
            raise wait_record["error"]
        if wait_record and wait_record.get("result") is not None:
            return wait_record["result"]
        cached = _index_history_chunk_cache.get(cache_key)
        if cached and (time.time() - cached[0]) <= _INDEX_HISTORY_CACHE_TTL_SECONDS:
            return cached[1]
        raise Exception("Historical chart request finished without cache result.")

    print(
        f"[FEED] {symbol} resolution={resolution} broker={broker} requesting "
        f"{effective_from.date()}->{effective_to.date()} "
        f"({_format_day_span(effective_from.strftime('%Y-%m-%d'), effective_to.strftime('%Y-%m-%d'))}) "
        f"— dhan_hits_so_far={_FEED_API_CALL_COUNTS['dhan']} kite_hits_so_far={_FEED_API_CALL_COUNTS['kite']}",
        flush=True,
    )
    try:
        if broker == "kite":
            instrument_token = int(KITE_INDEX_TOKENS.get(alias_name) or 0)
            if not instrument_token:
                raise ValueError(f"Kite instrument token not configured for i_symbol={symbol}")
            kite = _build_kite_client_from_config()
            if is_intraday:
                native_interval, factor, _ = _KITE_INTRADAY_RESOLUTION_MAP[resolution]
                candles = _fetch_kite_intraday_candles(kite, instrument_token, native_interval, effective_from, effective_to)
                candles = _aggregate_intraday_candles(candles, factor)
            else:
                candles = _fetch_kite_daily_candles(kite, instrument_token, effective_from, effective_to)
        else:
            dhan_security_id = str(DHAN_INDEX_SECURITY_IDS.get(alias_name, 0) or "").strip()
            if not dhan_security_id or dhan_security_id == "0":
                raise ValueError(f"Dhan security id not configured for i_symbol={symbol}")
            client_id, access_token = _load_dhan_credentials()
            if not access_token:
                raise ValueError("Active Dhan access token not configured.")
            if not client_id:
                raise ValueError("Active Dhan client id not configured.")
            if is_intraday:
                native_interval, factor, _ = _DHAN_INTRADAY_RESOLUTION_MAP[resolution]
                candles = _fetch_dhan_intraday_candles(
                    access_token, dhan_security_id, "IDX_I", "INDEX", native_interval, effective_from, effective_to
                )
                candles = _aggregate_intraday_candles(candles, factor)
            else:
                candles = _fetch_dhan_daily_index_candles_cached(
                    dhan_security_id, access_token, symbol, effective_from, effective_to
                )

        if is_intraday:
            bars = [
                {
                    "time": _epoch_millis(candle["date"]),
                    "open": _safe_float(candle.get("open")),
                    "high": _safe_float(candle.get("high")),
                    "low": _safe_float(candle.get("low")),
                    "close": _safe_float(candle.get("close")),
                    "volume": _safe_float(candle.get("volume")),
                }
                for candle in sorted(
                    (c for c in candles if isinstance(c.get("date"), datetime)),
                    key=lambda c: c["date"],
                )
            ]
        else:
            unique_by_day: dict[str, dict[str, Any]] = {}
            for candle in candles:
                date_value = candle.get("date")
                if not isinstance(date_value, datetime):
                    continue
                day_key = date_value.strftime("%Y-%m-%d")
                unique_by_day[day_key] = candle

            bars = [
                {
                    "time": calendar.timegm(datetime.strptime(day_key, "%Y-%m-%d").timetuple()) * 1000,
                    "open": _safe_float(candle.get("open")),
                    "high": _safe_float(candle.get("high")),
                    "low": _safe_float(candle.get("low")),
                    "close": _safe_float(candle.get("close")),
                    "volume": _safe_float(candle.get("volume")),
                }
                for day_key, candle in sorted(unique_by_day.items(), key=lambda item: item[0])
            ]

        result = {
            "status": "success",
            "i_symbol": symbol,
            "resolution": resolution,
            "broker": broker,
            "bars": bars,
            "range": {
                "from": int(effective_from.timestamp()),
                "to": int(effective_to.timestamp()),
            },
            "partial": effective_from != from_date or effective_to != to_date,
        }
        _index_history_chunk_cache[cache_key] = (time.time(), result)
        with _index_history_chunk_inflight_lock:
            inflight = _index_history_chunk_inflight.get(cache_key)
            if inflight:
                inflight["result"] = result
        return result
    except Exception as exc:
        with _index_history_chunk_inflight_lock:
            inflight = _index_history_chunk_inflight.get(cache_key)
            if inflight:
                inflight["error"] = exc
        raise
    finally:
        with _index_history_chunk_inflight_lock:
            inflight = _index_history_chunk_inflight.get(cache_key)
            if inflight:
                inflight["event"].set()
                _index_history_chunk_inflight.pop(cache_key, None)


def _load_dhan_credentials_any() -> tuple[str, str]:
    """Dhan (client_id, access_token) regardless of which broker is currently
    marked active — MCX commodities have no Kite path anywhere in this
    codebase, so commodity bars always go through Dhan even when Kite is the
    app's active broker, and can't gate on kite_market_config.enabled the way
    _load_dhan_credentials does.
    """
    db = MongoData()._db
    cfg = db["kite_market_config"].find_one({"broker": "dhan"}) or {}
    client_id = str(cfg.get("user_id") or cfg.get("dhan_client_id") or "").strip()
    access_token = str(cfg.get("access_token") or "").strip()
    return client_id, access_token


def _load_dhan_commodity_master() -> dict[str, list[dict]]:
    try:
        from api import _get_dhan_commodity_master as _impl
    except Exception:
        from backend.api import _get_dhan_commodity_master as _impl  # type: ignore
    return _impl()


def search_symbol_universe(query: str, limit: int = 30) -> list[dict[str, Any]]:
    """Combined index + stock + commodity list for the chart's TradingView
    "Symbol Search" popup. Empty query returns a curated default (every
    chartable index, then stocks alphabetically, then MCX commodities); a
    non-empty query substring-matches across all three, indices ranked first.

    `symbol` in each result is the ticker the chart's datafeed/backend uses
    going forward — for indices that's the same normalized form
    get_index_historical_chart_bars already expects (e.g. "nifty_50").
    """
    query_norm = str(query or "").strip().lower()
    limit = max(1, min(int(limit or 30), 100))

    def matches(*fields: str) -> bool:
        if not query_norm:
            return True
        return any(query_norm in str(field or "").lower() for field in fields)

    results: list[dict[str, Any]] = []

    for entry in DEFAULT_SCANNER_INDEXES:
        label = str(entry.get("raw_symbol") or entry.get("lookup_symbol") or "")
        if matches(label, str(entry.get("lookup_symbol") or "")):
            results.append({
                "symbol": entry["normalized_symbol"],
                "full_name": label,
                "description": label,
                "exchange": "NSE",
                "type": "index",
            })

    if len(results) < limit:
        db = MongoData()._db
        stock_filter: dict[str, Any] = {}
        if query_norm:
            pattern = re.escape(query_norm)
            stock_filter = {"$or": [
                {"symbol": {"$regex": pattern, "$options": "i"}},
                {"tradingsymbol": {"$regex": pattern, "$options": "i"}},
                {"company_name": {"$regex": pattern, "$options": "i"}},
            ]}
        seen_stock_symbols: set[str] = set()
        for row in db[STOCKS_COLLECTION].find(
            stock_filter,
            {"_id": 0, "symbol": 1, "tradingsymbol": 1, "company_name": 1, "exchange": 1},
        ).sort("symbol", 1).limit((limit - len(results)) * 3):
            symbol = str(row.get("symbol") or row.get("tradingsymbol") or "").strip().upper()
            if not symbol or symbol in seen_stock_symbols:
                continue
            seen_stock_symbols.add(symbol)
            results.append({
                "symbol": symbol,
                "full_name": str(row.get("company_name") or symbol),
                "description": symbol,
                "exchange": str(row.get("exchange") or "NSE"),
                "type": "stock",
            })
            if len(results) >= limit:
                break

    if len(results) < limit:
        try:
            commodity_master = _load_dhan_commodity_master()
        except Exception:
            commodity_master = {}
        for underlying in sorted(commodity_master.keys()):
            if len(results) >= limit:
                break
            if matches(underlying):
                results.append({
                    "symbol": underlying,
                    "full_name": f"{underlying} (MCX)",
                    "description": underlying,
                    "exchange": "MCX",
                    "type": "commodity",
                })

    return results[:limit]


def get_symbol_historical_chart_bars(
    symbol: str,
    symbol_type: str | None,
    from_ts: int | None = None,
    to_ts: int | None = None,
    resolution: str = "1D",
) -> dict[str, Any]:
    """Generalized OHLCV bars for any chart symbol-search result. Indices
    delegate straight to get_index_historical_chart_bars (left completely
    unchanged — it already has 3 other callers, including the live
    alert_checker indicator loop, that must keep working exactly as before).
    Stocks and commodities are resolved here directly since neither has an
    i_symbol alias in SCANNER_INDEX_ALIASES; this duplicates a small amount
    of the chunk-day-limit/caching/bar-formatting logic from
    get_index_historical_chart_bars rather than refactoring that function,
    to avoid any risk to its existing callers.
    """
    symbol = str(symbol or "").strip()
    if not symbol:
        raise ValueError("symbol is required.")
    symbol_type = str(symbol_type or "index").strip().lower()
    resolution = str(resolution or "1D").strip()

    if symbol_type == "index":
        return get_index_historical_chart_bars(symbol, from_ts=from_ts, to_ts=to_ts, resolution=resolution)

    if symbol_type not in ("stock", "commodity"):
        raise ValueError(f"Unsupported symbol_type={symbol_type}")

    now_utc = datetime.utcnow()
    from_date = datetime.utcfromtimestamp(from_ts) if from_ts is not None else datetime(2018, 1, 1)
    to_date = datetime.utcfromtimestamp(to_ts) if to_ts is not None else now_utc
    if from_date > to_date:
        raise ValueError("'from' must be less than or equal to 'to'.")

    is_intraday = resolution in _KITE_INTRADAY_RESOLUTION_MAP or resolution in _DHAN_INTRADAY_RESOLUTION_MAP
    # MCX has no Kite path anywhere in this codebase — commodities always go
    # through Dhan regardless of which broker the app currently has active.
    broker = "dhan" if symbol_type == "commodity" else _get_active_market_data_broker()

    if not is_intraday:
        max_chunk_days = HISTORICAL_CHUNK_DAYS if broker == "kite" else DHAN_HISTORICAL_CHUNK_DAYS
    elif broker == "kite":
        _, _, max_chunk_days = _KITE_INTRADAY_RESOLUTION_MAP[resolution]
    else:
        _, _, max_chunk_days = _DHAN_INTRADAY_RESOLUTION_MAP[resolution]

    max_chunk_span = timedelta(days=max_chunk_days - 1)
    effective_from = from_date
    effective_to = to_date
    if (effective_to - effective_from) > max_chunk_span:
        effective_from = max(from_date, effective_to - max_chunk_span)

    cache_key = f"{symbol_type}:{symbol.upper()}:{resolution}:{broker}:{int(effective_from.timestamp())}:{int(effective_to.timestamp())}"
    cached = _index_history_chunk_cache.get(cache_key)
    if cached and (time.time() - cached[0]) <= _INDEX_HISTORY_CACHE_TTL_SECONDS:
        return cached[1]

    wait_event: threading.Event | None = None
    wait_record: dict[str, Any] | None = None
    is_request_leader = False
    with _index_history_chunk_inflight_lock:
        inflight = _index_history_chunk_inflight.get(cache_key)
        if inflight:
            wait_record = inflight
            wait_event = inflight["event"]
        else:
            wait_event = threading.Event()
            _index_history_chunk_inflight[cache_key] = {"event": wait_event, "result": None, "error": None}
            is_request_leader = True

    if not is_request_leader:
        wait_event.wait()
        if wait_record and wait_record.get("error") is not None:
            raise wait_record["error"]
        if wait_record and wait_record.get("result") is not None:
            return wait_record["result"]
        cached = _index_history_chunk_cache.get(cache_key)
        if cached and (time.time() - cached[0]) <= _INDEX_HISTORY_CACHE_TTL_SECONDS:
            return cached[1]
        raise Exception("Historical chart request finished without cache result.")

    try:
        if symbol_type == "stock":
            db = MongoData()._db
            stock = db[STOCKS_COLLECTION].find_one(
                {"$or": [{"symbol": symbol.upper()}, {"tradingsymbol": symbol.upper()}]}
            )
            if not stock:
                raise ValueError(f"Unknown stock symbol={symbol}")
            if broker == "kite":
                _, instrument_token = _resolve_stock_kite_token(stock)
                if not instrument_token:
                    raise ValueError(f"Kite instrument token not configured for symbol={symbol}")
                kite = _build_kite_client_from_config()
                if is_intraday:
                    native_interval, factor, _ = _KITE_INTRADAY_RESOLUTION_MAP[resolution]
                    candles = _fetch_kite_intraday_candles(kite, int(instrument_token), native_interval, effective_from, effective_to)
                    candles = _aggregate_intraday_candles(candles, factor)
                else:
                    candles = _fetch_kite_daily_candles(kite, int(instrument_token), effective_from, effective_to)
            else:
                _, dhan_security_id = _resolve_stock_dhan_security_id(stock)
                if not dhan_security_id:
                    raise ValueError(f"Dhan security id not configured for symbol={symbol}")
                _, access_token = _load_dhan_credentials_any()
                if not access_token:
                    raise ValueError("Active Dhan access token not configured.")
                if is_intraday:
                    native_interval, factor, _ = _DHAN_INTRADAY_RESOLUTION_MAP[resolution]
                    candles = _fetch_dhan_intraday_candles(
                        access_token, dhan_security_id, "NSE_EQ", "EQUITY", native_interval, effective_from, effective_to
                    )
                    candles = _aggregate_intraday_candles(candles, factor)
                else:
                    candles = _fetch_dhan_daily_candles(
                        access_token, dhan_security_id, "NSE_EQ", "EQUITY", effective_from, effective_to
                    )
        else:  # commodity — always Dhan, front-month FUTCOM contract
            commodity_master = _load_dhan_commodity_master()
            contracts = [
                c for c in commodity_master.get(symbol.upper(), []) if c.get("opt_type") == "FUT"
            ]
            front_month = min(contracts, key=lambda c: c.get("expiry") or "9999-99-99", default=None)
            if not front_month:
                raise ValueError(f"No MCX futures contract found for symbol={symbol}")
            dhan_security_id = str(front_month.get("sec_id") or "").strip()
            if not dhan_security_id:
                raise ValueError(f"Dhan security id missing for commodity contract symbol={symbol}")
            _, access_token = _load_dhan_credentials_any()
            if not access_token:
                raise ValueError("Active Dhan access token not configured.")
            if is_intraday:
                native_interval, factor, _ = _DHAN_INTRADAY_RESOLUTION_MAP[resolution]
                candles = _fetch_dhan_intraday_candles(
                    access_token, dhan_security_id, "MCX_COMM", "FUTCOM", native_interval, effective_from, effective_to
                )
                candles = _aggregate_intraday_candles(candles, factor)
            else:
                candles = _fetch_dhan_daily_candles(
                    access_token, dhan_security_id, "MCX_COMM", "FUTCOM", effective_from, effective_to
                )

        if is_intraday:
            bars = [
                {
                    "time": _epoch_millis(candle["date"]),
                    "open": _safe_float(candle.get("open")),
                    "high": _safe_float(candle.get("high")),
                    "low": _safe_float(candle.get("low")),
                    "close": _safe_float(candle.get("close")),
                    "volume": _safe_float(candle.get("volume")),
                }
                for candle in sorted(
                    (c for c in candles if isinstance(c.get("date"), datetime)),
                    key=lambda c: c["date"],
                )
            ]
        else:
            unique_by_day: dict[str, dict[str, Any]] = {}
            for candle in candles:
                date_value = candle.get("date")
                if not isinstance(date_value, datetime):
                    continue
                day_key = date_value.strftime("%Y-%m-%d")
                unique_by_day[day_key] = candle

            bars = [
                {
                    "time": calendar.timegm(datetime.strptime(day_key, "%Y-%m-%d").timetuple()) * 1000,
                    "open": _safe_float(candle.get("open")),
                    "high": _safe_float(candle.get("high")),
                    "low": _safe_float(candle.get("low")),
                    "close": _safe_float(candle.get("close")),
                    "volume": _safe_float(candle.get("volume")),
                }
                for day_key, candle in sorted(unique_by_day.items(), key=lambda item: item[0])
            ]

        result = {
            "status": "success",
            "i_symbol": symbol,
            "symbol_type": symbol_type,
            "resolution": resolution,
            "broker": broker,
            "bars": bars,
            "range": {
                "from": int(effective_from.timestamp()),
                "to": int(effective_to.timestamp()),
            },
            "partial": effective_from != from_date or effective_to != to_date,
        }
        _index_history_chunk_cache[cache_key] = (time.time(), result)
        with _index_history_chunk_inflight_lock:
            inflight = _index_history_chunk_inflight.get(cache_key)
            if inflight:
                inflight["result"] = result
        return result
    except Exception as exc:
        with _index_history_chunk_inflight_lock:
            inflight = _index_history_chunk_inflight.get(cache_key)
            if inflight:
                inflight["error"] = exc
        raise
    finally:
        with _index_history_chunk_inflight_lock:
            inflight = _index_history_chunk_inflight.get(cache_key)
            if inflight:
                inflight["event"].set()
                _index_history_chunk_inflight.pop(cache_key, None)


UNIVERSE_STOCK_LIST_COLLECTION = "scanner_universe_stock_list"
_INITIAL_START_DATE = "01-01-1999"


_NSE_INDEX_CSV_URLS: dict[str, str] = {
    "nifty_50":               "https://nsearchives.nseindia.com/content/indices/ind_nifty50list.csv",
    "nifty_next_50":          "https://nsearchives.nseindia.com/content/indices/ind_niftynext50list.csv",
    "nifty_100":              "https://nsearchives.nseindia.com/content/indices/ind_nifty100list.csv",
    "nifty_200":              "https://nsearchives.nseindia.com/content/indices/ind_nifty200list.csv",
    "nifty_500":              "https://nsearchives.nseindia.com/content/indices/ind_nifty500list.csv",
    "nifty_midcap_50":        "https://nsearchives.nseindia.com/content/indices/ind_niftymidcap50list.csv",
    "nifty_midcap_100":       "https://nsearchives.nseindia.com/content/indices/ind_niftymidcap100list.csv",
    "nifty_midcap_150":       "https://nsearchives.nseindia.com/content/indices/ind_niftymidcap150list.csv",
    "nifty_smallcap_50":      "https://nsearchives.nseindia.com/content/indices/ind_niftysmallcap50list.csv",
    "nifty_smallcap_100":     "https://nsearchives.nseindia.com/content/indices/ind_niftysmallcap100list.csv",
    "nifty_smallcap_250":     "https://nsearchives.nseindia.com/content/indices/ind_niftysmallcap250list.csv",
    "nifty_large_midcap_250": "https://nsearchives.nseindia.com/content/indices/ind_niftylargemidcap250list.csv",
    "nifty_total_market":     "https://nsearchives.nseindia.com/content/indices/ind_niftytotalmarket_list.csv",
}


def _fetch_nse_csv(csv_url: str) -> "pd.DataFrame":
    import urllib.request
    import io

    headers = {
        "User-Agent": "Mozilla/5.0",
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Referer": "https://www.nseindia.com/",
    }
    req = urllib.request.Request(csv_url, headers=headers)
    with urllib.request.urlopen(req, timeout=15) as resp:
        content = resp.read().decode("utf-8", errors="ignore")
    return pd.read_csv(pd.io.common.StringIO(content))


def _fetch_nse_index_symbols(csv_url: str) -> list[str]:
    df = _fetch_nse_csv(csv_url)
    for col in ("Symbol", "SYMBOL", "symbol", "TradingSymbol", "tradingsymbol"):
        if col in df.columns:
            return [str(s).strip().upper() for s in df[col].dropna() if str(s).strip()]
    return []


def _fetch_nse_index_symbol_industry(csv_url: str) -> dict[str, str]:
    """Returns {SYMBOL: Industry} from NSE CSV."""
    df = _fetch_nse_csv(csv_url)
    sym_col = next((c for c in ("Symbol", "SYMBOL", "symbol") if c in df.columns), None)
    ind_col = next((c for c in ("Industry", "INDUSTRY", "industry") if c in df.columns), None)
    if not sym_col or not ind_col:
        return {}
    result: dict[str, str] = {}
    for _, row in df.iterrows():
        sym = str(row[sym_col] or "").strip().upper()
        ind = str(row[ind_col] or "").strip()
        if sym and ind:
            result[sym] = ind
    return result


def sync_stocks_industry_from_nse() -> dict[str, Any]:
    """Fetch industry for all stocks from NSE CSVs and update scanner_stocks_list."""
    import io

    # Build symbol → industry map from all universe CSVs
    symbol_industry: dict[str, str] = {}
    csv_errors: list[str] = []

    for filter_symbol, csv_url in _NSE_INDEX_CSV_URLS.items():
        try:
            data = _fetch_nse_index_symbol_industry(csv_url)
            symbol_industry.update(data)
            print(f"  {filter_symbol}: {len(data)} symbols with industry", flush=True)
        except Exception as exc:
            csv_errors.append(f"{filter_symbol}: {exc}")
            print(f"  {filter_symbol}: failed — {exc}", flush=True)

    if not symbol_industry:
        raise ValueError("Could not fetch industry data from any NSE CSV.")

    # Update scanner_stocks_list
    db = MongoData()._db
    now = datetime.utcnow()
    updated = 0
    not_found = 0

    from pymongo import UpdateOne
    ops = []
    for symbol, industry in symbol_industry.items():
        ops.append(UpdateOne(
            {"symbol": symbol},
            {"$set": {"industry": industry, "updated_at": now}},
        ))

    if ops:
        result = db[STOCKS_COLLECTION].bulk_write(ops, ordered=False)
        updated = result.modified_count
        not_found = len(ops) - result.matched_count

    return {
        "status": "success",
        "source": "NSE CSV",
        "total_symbols_with_industry": len(symbol_industry),
        "stocks_updated": updated,
        "stocks_not_found_in_db": not_found,
        "csv_errors": csv_errors,
    }


def get_kite_universe_stocks(filter_symbol: str) -> dict[str, Any]:
    filter_symbol = str(filter_symbol or "").strip().lower()
    if not filter_symbol:
        raise ValueError("Universe filter_symbol is required.")

    csv_url = _NSE_INDEX_CSV_URLS.get(filter_symbol)
    if not csv_url:
        supported = sorted(_NSE_INDEX_CSV_URLS.keys())
        raise ValueError(
            f"Universe '{filter_symbol}' not supported. "
            f"Supported: {supported}"
        )

    # Step 1: Fetch constituent symbols from NSE CSV
    try:
        nse_symbols = _fetch_nse_index_symbols(csv_url)
    except Exception as exc:
        raise ValueError(f"Failed to fetch NSE index CSV for '{filter_symbol}': {exc}") from exc

    if not nse_symbols:
        raise ValueError(f"No symbols found in NSE CSV for '{filter_symbol}'.")

    # Step 2: Fetch all NSE EQ instruments from Kite to get tokens + company names
    kite = _build_kite_client_from_config()
    nse_eq_map: dict[str, dict] = {}
    for inst in kite.instruments("NSE") or []:
        sym = str(inst.get("tradingsymbol") or "").strip().upper()
        if sym and str(inst.get("instrument_type") or "").strip().upper() == "EQ":
            nse_eq_map[sym] = inst

    # Step 3: Build enriched stock list
    stock_list: list[dict[str, Any]] = []
    missing_tokens: list[str] = []

    for symbol in sorted(nse_symbols):
        inst = nse_eq_map.get(symbol)
        if inst:
            stock_list.append({
                "symbol": symbol,
                "company_name": str(inst.get("name") or symbol).strip(),
                "kite_token": str(inst.get("instrument_token") or "").strip(),
                "exchange_token": str(inst.get("exchange_token") or "").strip(),
                "exchange": "NSE",
                "has_token": bool(inst.get("instrument_token")),
            })
        else:
            missing_tokens.append(symbol)
            stock_list.append({
                "symbol": symbol,
                "company_name": symbol,
                "kite_token": "",
                "exchange_token": "",
                "exchange": "NSE",
                "has_token": False,
            })

    return {
        "status": "success",
        "filter_symbol": filter_symbol,
        "source": "NSE CSV + Kite instruments",
        "total": len(stock_list),
        "missing_token_count": len(missing_tokens),
        "missing_tokens": missing_tokens,
        "stocks": stock_list,
    }


def _save_universe_period(collection: Any, filter_symbol: str, symbols: list[str], now: datetime) -> str:
    """Records today's constituents without rewriting history: when the list changes, the running
    period is closed yesterday and a new one starts today. Backtests read the old periods."""
    today = now.strftime("%d-%m-%Y")
    active = collection.find_one({"filter_symbol": filter_symbol, "universe_period_end_date": ""})
    if active and sorted(active.get("stocks") or []) == sorted(symbols):
        collection.update_one({"_id": active["_id"]}, {"$set": {"updated_at": now}})
        return "no_change"
    # a period that began today is only being corrected
    if active and active.get("universe_period_start_date") == today:
        collection.update_one({"_id": active["_id"]}, {"$set": {"stocks": symbols, "updated_at": now}})
        return "updated"
    if active:
        yesterday = (now - timedelta(days=1)).strftime("%d-%m-%Y")
        collection.update_one({"_id": active["_id"]},
                              {"$set": {"universe_period_end_date": yesterday, "updated_at": now}})
    collection.insert_one({
        "universe_id": (active or {}).get("universe_id") or str(ObjectId()),
        "filter_symbol": filter_symbol,
        "stocks": symbols,
        "universe_period_start_date": today if active else _INITIAL_START_DATE,
        "universe_period_end_date": "",
        "created_at": now,
        "updated_at": now,
    })
    return "new_period" if active else "created"


def _sync_one_universe(
    filter_symbol: str,
    nse_eq_map: dict[str, dict],
    db: Any,
    now: datetime,
) -> dict[str, Any]:
    """Core logic: fetch NSE CSV → upsert scanner_stocks_list → replace universe stocks array."""
    csv_url = _NSE_INDEX_CSV_URLS.get(filter_symbol)
    if not csv_url:
        return {"filter_symbol": filter_symbol, "status": "error", "reason": "unsupported_universe"}

    try:
        nse_symbols = _fetch_nse_index_symbols(csv_url)
    except Exception as exc:
        return {"filter_symbol": filter_symbol, "status": "error", "reason": f"csv_fetch_failed:{exc}"}

    if not nse_symbols:
        return {"filter_symbol": filter_symbol, "status": "error", "reason": "no_symbols_in_csv"}

    added: list[str] = []
    skipped_existing: list[str] = []
    missing_token: list[str] = []
    final_symbols: list[str] = []

    # NSE lists a renamed company under its new ticker; our price history stays under the old one
    our_symbol = {nse: ours for ours, nse in BHAVCOPY_SYMBOL_ALIASES.items()}
    for symbol in sorted({our_symbol.get(s.strip().upper(), s.strip().upper()) for s in nse_symbols if s.strip()}):
        final_symbols.append(symbol)
        inst = nse_eq_map.get(symbol)
        kite_token = str(inst.get("instrument_token") or "").strip() if inst else ""
        exchange_token = str(inst.get("exchange_token") or "").strip() if inst else ""
        company_name = str(inst.get("name") or "").strip() if inst else ""

        existing = db[STOCKS_COLLECTION].find_one({"symbol": symbol}, {"_id": 1})
        if existing:
            skipped_existing.append(symbol)
        else:
            db[STOCKS_COLLECTION].insert_one({
                "symbol": symbol,
                "tradingsymbol": symbol,
                "company_name": company_name,
                "exchange": "NSE",
                "kite_token": kite_token,
                "instrument_token": kite_token,
                "exchange_token": exchange_token,
                "created_at": now,
                "updated_at": now,
            })
            added.append(symbol)
            if not kite_token:
                missing_token.append(symbol)

    universe_action = _save_universe_period(db[UNIVERSE_STOCK_LIST_COLLECTION], filter_symbol, final_symbols, now)

    return {
        "filter_symbol": filter_symbol,
        "status": "success",
        "nse_symbols_fetched": len(nse_symbols),
        "stocks_list": {
            "added": len(added),
            "skipped_existing": len(skipped_existing),
            "missing_token": len(missing_token),
            "missing_token_symbols": missing_token,
        },
        "universe_list": {
            "action": universe_action,
            "stocks_count": len(final_symbols),
        },
    }


def sync_kite_universe_to_db(filter_symbol: str) -> dict[str, Any]:
    filter_symbol = str(filter_symbol or "").strip().lower()
    if not filter_symbol:
        raise ValueError("Universe filter_symbol is required.")
    if filter_symbol not in _NSE_INDEX_CSV_URLS:
        raise ValueError(f"Universe '{filter_symbol}' not supported. Supported: {sorted(_NSE_INDEX_CSV_URLS.keys())}")

    kite = _build_kite_client_from_config()
    nse_eq_map: dict[str, dict] = {}
    for inst in kite.instruments("NSE") or []:
        sym = str(inst.get("tradingsymbol") or "").strip().upper()
        if sym and str(inst.get("instrument_type") or "").strip().upper() == "EQ":
            nse_eq_map[sym] = inst

    db = MongoData()._db
    now = datetime.utcnow()
    result = _sync_one_universe(filter_symbol, nse_eq_map, db, now)
    if result.get("status") == "error":
        raise ValueError(result.get("reason", "unknown error"))
    return {"status": "success", "source": "NSE CSV + Kite instruments", **result}


def sync_all_kite_universes_to_db() -> dict[str, Any]:
    """Sync ALL supported universes — loads Kite instruments only once."""
    kite = _build_kite_client_from_config()
    nse_eq_map: dict[str, dict] = {}
    for inst in kite.instruments("NSE") or []:
        sym = str(inst.get("tradingsymbol") or "").strip().upper()
        if sym and str(inst.get("instrument_type") or "").strip().upper() == "EQ":
            nse_eq_map[sym] = inst

    db = MongoData()._db
    now = datetime.utcnow()

    results: list[dict[str, Any]] = []
    for filter_symbol in sorted(_NSE_INDEX_CSV_URLS.keys()):
        print(f"  Syncing {filter_symbol}...", flush=True)
        result = _sync_one_universe(filter_symbol, nse_eq_map, db, now)
        results.append(result)

    success_count = sum(1 for r in results if r.get("status") == "success")
    total_added = sum(r.get("stocks_list", {}).get("added", 0) for r in results)
    total_skipped = sum(r.get("stocks_list", {}).get("skipped_existing", 0) for r in results)

    return {
        "status": "success",
        "source": "NSE CSV + Kite instruments",
        "universes_total": len(results),
        "universes_success": success_count,
        "universes_failed": len(results) - success_count,
        "total_stocks_added_to_stocks_list": total_added,
        "total_stocks_skipped_existing": total_skipped,
        "results": results,
    }


def get_previous_universe_stocks(filter_symbol: str) -> dict[str, Any]:
    db = MongoData()._db
    filter_symbol = filter_symbol.strip()

    # Most recent closed record (end_date is not empty), sorted by end_date desc
    record = db[UNIVERSE_STOCK_LIST_COLLECTION].find_one(
        {"filter_symbol": filter_symbol, "universe_period_end_date": {"$ne": ""}},
        sort=[("universe_period_end_date", -1)],
    )

    is_current = False
    if not record:
        # No closed record — fall back to current active record
        record = db[UNIVERSE_STOCK_LIST_COLLECTION].find_one(
            {"filter_symbol": filter_symbol, "universe_period_end_date": ""},
        )
        is_current = True

    if not record:
        return {
            "status": "no_data",
            "message": f"No record found for '{filter_symbol}'.",
        }

    return {
        "status": "success",
        "is_current_active": is_current,
        "filter_symbol": filter_symbol,
        "universe_period_start_date": record.get("universe_period_start_date", ""),
        "universe_period_end_date": record.get("universe_period_end_date", ""),
        "stock_count": len(record.get("stocks") or []),
        "stocks": sorted(record.get("stocks") or []),
    }


def sync_universe_stock_list() -> dict[str, Any]:
    # Deprecated — use kite_sync_universe_stock_list instead.
    # scanner_universe_stock_list is now the single source of truth.
    return kite_sync_universe_stock_list()


def remove_universe_field_from_stocks_list() -> dict[str, Any]:
    db = MongoData()._db
    result = db[STOCKS_COLLECTION].update_many(
        {"universe": {"$exists": True}},
        {"$unset": {"universe": ""}},
    )
    return {
        "status": "success",
        "matched": result.matched_count,
        "modified": result.modified_count,
    }


def backfill_stocks_list_exchange() -> dict[str, Any]:
    db = MongoData()._db
    result = db[STOCKS_COLLECTION].update_many(
        {
            "$or": [
                {"exchange": {"$exists": False}},
                {"exchange": ""},
                {"exchange": None},
            ]
        },
        {"$set": {"exchange": "NSE"}},
    )
    return {
        "status": "success",
        "matched": result.matched_count,
        "modified": result.modified_count,
        "exchange": "NSE",
    }


def kite_sync_universe_stock_list() -> dict[str, Any]:
    db = MongoData()._db
    now = datetime.utcnow()
    today = now.strftime("%d-%m-%Y")
    yesterday = (now - timedelta(days=1)).strftime("%d-%m-%Y")

    # Fetch all current NSE EQ tradingsymbols from Kite
    access_token = _load_kite_access_token()
    if not access_token:
        raise ValueError("Kite access token not configured.")

    kite = get_kite_instance(access_token)
    raw_instruments = kite.instruments("NSE") or []

    kite_eq_symbols: set[str] = set()
    for inst in raw_instruments:
        sym = str(inst.get("tradingsymbol") or "").strip().upper()
        if sym and str(inst.get("instrument_type") or "").strip().upper() == "EQ":
            kite_eq_symbols.add(sym)

    # Source: scanner_universe_stock_list active records (not stocks_list.universe)
    active_records = list(db[UNIVERSE_STOCK_LIST_COLLECTION].find(
        {"universe_period_end_date": ""},
        {"_id": 1, "filter_symbol": 1, "stocks": 1, "universe_id": 1},
    ))

    synced = []
    for active in active_records:
        filter_symbol = str(active.get("filter_symbol") or "").strip()
        universe_id = str(active.get("universe_id") or "").strip()
        if not filter_symbol:
            continue

        old_symbols = sorted(
            str(s or "").strip().upper()
            for s in (active.get("stocks") or [])
            if str(s or "").strip()
        )

        # Validate: keep only stocks still tradeable in Kite NSE EQ (detect delistings)
        new_symbols = sorted(s for s in old_symbols if s in kite_eq_symbols)
        missing_from_kite = [s for s in old_symbols if s not in kite_eq_symbols]

        if old_symbols == new_symbols:
            db[UNIVERSE_STOCK_LIST_COLLECTION].update_one(
                {"_id": active["_id"]},
                {"$set": {"updated_at": now}},
            )
            synced.append({
                "filter_symbol": filter_symbol,
                "action": "no_change",
                "stock_count": len(new_symbols),
                "missing_from_kite": missing_from_kite,
            })
            continue

        # Some stocks delisted — close old record, open new one
        db[UNIVERSE_STOCK_LIST_COLLECTION].update_one(
            {"_id": active["_id"]},
            {"$set": {"universe_period_end_date": yesterday, "updated_at": now}},
        )
        db[UNIVERSE_STOCK_LIST_COLLECTION].insert_one({
            "universe_id": universe_id,
            "filter_symbol": filter_symbol,
            "stocks": new_symbols,
            "universe_period_start_date": today,
            "universe_period_end_date": "",
            "created_at": now,
            "updated_at": now,
        })
        synced.append({
            "filter_symbol": filter_symbol,
            "action": "updated",
            "stock_count": len(new_symbols),
            "missing_from_kite": missing_from_kite,
        })

    return {
        "status": "success",
        "synced": synced,
        "total": len(synced),
    }


def _resolve_kite_instrument(
    symbol: str,
    nse_eq_map: dict[str, dict],
    bse_eq_map: dict[str, dict],
    nse_index_map: dict[str, dict],
) -> tuple[dict[str, Any], str]:
    """Try NSE EQ → BSE EQ → NSE INDEX → KITE_INDEX_TOKENS. Returns (inst, exchange)."""
    inst = nse_eq_map.get(symbol)
    if inst:
        return inst, "NSE"

    inst = bse_eq_map.get(symbol)
    if inst:
        return inst, "BSE"

    # Try NSE INDEX using SCANNER_INDEX_ALIASES to resolve raw symbol
    alias = SCANNER_INDEX_ALIASES.get(symbol)
    if alias:
        kite_key = alias[0]
        # Direct KITE_INDEX_TOKENS match
        index_token = KITE_INDEX_TOKENS.get(kite_key)
        if index_token:
            return {"instrument_token": str(index_token), "exchange_token": "", "tradingsymbol": symbol}, "NSE"
        # Try DEFAULT_SCANNER_INDEXES raw_symbol in nse_index_map
        default_idx = next(
            (d for d in DEFAULT_SCANNER_INDEXES if str(d.get("lookup_symbol") or "").strip().upper() == kite_key),
            None,
        )
        if default_idx:
            raw_sym = str(default_idx.get("raw_symbol") or "").strip().upper()
            inst = nse_index_map.get(raw_sym)
            if inst:
                return inst, "NSE"

    # Try NSE INDEX directly by symbol
    inst = nse_index_map.get(symbol)
    if inst:
        return inst, "NSE"

    return {}, ""


def backfill_stocks_list_kite_tokens() -> dict[str, Any]:
    db = MongoData()._db
    now = datetime.utcnow()

    access_token = _load_kite_access_token()
    if not access_token:
        raise ValueError("Kite access token not configured.")

    kite = get_kite_instance(access_token)

    # Build NSE EQ, NSE INDEX, BSE EQ maps
    nse_eq_map: dict[str, dict] = {}
    nse_index_map: dict[str, dict] = {}
    for inst in kite.instruments("NSE") or []:
        sym = str(inst.get("tradingsymbol") or "").strip().upper()
        itype = str(inst.get("instrument_type") or "").strip().upper()
        if not sym:
            continue
        if itype == "EQ":
            nse_eq_map[sym] = inst
        elif itype == "INDEX":
            nse_index_map[sym] = inst

    bse_eq_map: dict[str, dict] = {}
    for inst in kite.instruments("BSE") or []:
        sym = str(inst.get("tradingsymbol") or "").strip().upper()
        if sym and str(inst.get("instrument_type") or "").strip().upper() == "EQ":
            bse_eq_map[sym] = inst

    # ── Step 1: Update kite tokens for existing stocks_list symbols ──────────
    stocks = list(db[STOCKS_COLLECTION].find({}, {"_id": 1, "symbol": 1}))
    existing_symbols: set[str] = set()

    updated = 0
    not_found_in_kite: list[str] = []

    for row in stocks:
        symbol = str(row.get("symbol") or "").strip().upper()
        if not symbol:
            continue
        existing_symbols.add(symbol)

        inst, exchange = _resolve_kite_instrument(symbol, nse_eq_map, bse_eq_map, nse_index_map)
        if not inst:
            not_found_in_kite.append(symbol)
            continue

        db[STOCKS_COLLECTION].update_one(
            {"_id": row["_id"]},
            {"$set": {
                "exchange": exchange,
                "kite_token": str(inst.get("instrument_token") or "").strip(),
                "instrument_token": str(inst.get("instrument_token") or "").strip(),
                "exchange_token": str(inst.get("exchange_token") or "").strip(),
                "tradingsymbol": str(inst.get("tradingsymbol") or symbol).strip(),
            }},
        )
        updated += 1

    # ── Step 2: Check universe stocks — find missing from stocks_list ─────────
    universe_records = list(db[UNIVERSE_STOCK_LIST_COLLECTION].find(
        {"universe_period_end_date": ""},
        {"_id": 0, "filter_symbol": 1, "stocks": 1},
    ))

    missing_from_stocks_list: list[dict[str, Any]] = []
    newly_added: list[str] = []

    for rec in universe_records:
        filter_symbol = str(rec.get("filter_symbol") or "").strip()
        for sym in (rec.get("stocks") or []):
            sym = str(sym or "").strip().upper()
            if not sym or sym in existing_symbols:
                continue

            inst, exchange = _resolve_kite_instrument(sym, nse_eq_map, bse_eq_map, nse_index_map)
            db[STOCKS_COLLECTION].insert_one({
                "symbol": sym,
                "tradingsymbol": sym,
                "exchange": exchange or "NSE",
                "kite_token": str(inst.get("instrument_token") or "").strip(),
                "instrument_token": str(inst.get("instrument_token") or "").strip(),
                "exchange_token": str(inst.get("exchange_token") or "").strip(),
                "created_at": now,
            })
            existing_symbols.add(sym)
            newly_added.append(sym)
            missing_from_stocks_list.append({"symbol": sym, "universe": filter_symbol})

    return {
        "status": "success",
        "stocks_list_total": len(stocks),
        "kite_token_updated": updated,
        "not_found_in_kite": not_found_in_kite,
        "not_found_in_kite_count": len(not_found_in_kite),
        "missing_from_stocks_list_added": missing_from_stocks_list,
        "missing_added_count": len(newly_added),
    }


_MISSING_STOCK_SYMBOLS = [
    "TATAMOTORS", "LTIM", "AKZOINDIA", "DUMMYDBRLT", "GSPL", "RELINFRA",
    "DBREALTY", "CIGNITITEC", "DHANI", "INFIBEAM", "JAIBALAJI", "JCHAC",
    "KRN", "RAJESHEXPO", "SEQUENT", "STLTECH", "SUNDARMHLD",
]

_MISSING_INDEX_SYMBOLS = [
    "NIFTY50", "NIFTY500", "NIFTYMIDCAP100", "NIFTY100",
    "NIFTYNXT50", "NIFTYSMLCAP100", "NIFTY200",
]


def backfill_missing_tokens() -> dict[str, Any]:
    db = MongoData()._db
    now = datetime.utcnow()

    kite = _build_kite_client_from_config()

    # Build instrument maps: NSE EQ, NSE INDEX, BSE EQ
    nse_eq_map: dict[str, dict] = {}
    nse_index_map: dict[str, dict] = {}
    bse_eq_map: dict[str, dict] = {}
    for inst in kite.instruments("NSE") or []:
        sym = str(inst.get("tradingsymbol") or "").strip().upper()
        itype = str(inst.get("instrument_type") or "").strip().upper()
        if not sym:
            continue
        if itype == "EQ":
            nse_eq_map[sym] = inst
        elif itype == "INDEX":
            nse_index_map[sym] = inst
    for inst in kite.instruments("BSE") or []:
        sym = str(inst.get("tradingsymbol") or "").strip().upper()
        if sym and str(inst.get("instrument_type") or "").strip().upper() == "EQ":
            bse_eq_map[sym] = inst

    stocks_updated: list[dict] = []
    stocks_already_have_token: list[str] = []
    stocks_not_found: list[dict] = []

    # ── Stocks ─────────────────────────────────────────────────────────────────
    for symbol in _MISSING_STOCK_SYMBOLS:
        row = db[STOCKS_COLLECTION].find_one(
            {"symbol": symbol},
            {"_id": 1, "kite_token": 1, "company_name": 1},
        )
        existing_token = str((row or {}).get("kite_token") or "").strip()
        try:
            token_ok = bool(existing_token and int(float(existing_token)) > 0)
        except (ValueError, TypeError):
            token_ok = False

        if token_ok:
            stocks_already_have_token.append(symbol)
            continue

        inst, exchange = _resolve_kite_instrument(symbol, nse_eq_map, bse_eq_map, nse_index_map)
        raw_token = str(inst.get("instrument_token") or "").strip() if inst else ""
        try:
            resolved_token = str(int(float(raw_token))) if raw_token else ""
        except (ValueError, TypeError):
            resolved_token = ""

        if resolved_token:
            company_name = str(inst.get("name") or "").strip() or symbol
            update_fields = {
                "kite_token": resolved_token,
                "instrument_token": resolved_token,
                "exchange_token": str(inst.get("exchange_token") or "").strip(),
                "exchange": exchange,
                "tradingsymbol": str(inst.get("tradingsymbol") or symbol).strip(),
                "updated_at": now,
            }
            if company_name and company_name != symbol:
                update_fields["company_name"] = company_name
            if row:
                db[STOCKS_COLLECTION].update_one({"_id": row["_id"]}, {"$set": update_fields})
            else:
                db[STOCKS_COLLECTION].insert_one({"symbol": symbol, **update_fields})
            stocks_updated.append({
                "symbol": symbol,
                "token": resolved_token,
                "exchange": exchange,
                "company_name": company_name,
            })
        else:
            db_company = str((row or {}).get("company_name") or "").strip()
            kite_company = str((inst or {}).get("name") or "").strip() if inst else ""
            stocks_not_found.append({
                "symbol": symbol,
                "company_name": db_company or kite_company or symbol,
            })

    # ── Indexes ────────────────────────────────────────────────────────────────
    indexes_updated: list[dict] = []
    indexes_already_have_token: list[str] = []
    indexes_not_found: list[dict] = []

    for symbol in _MISSING_INDEX_SYMBOLS:
        alias = SCANNER_INDEX_ALIASES.get(symbol)
        if not alias:
            indexes_not_found.append({"symbol": symbol, "reason": "no_alias"})
            continue
        kite_key, normalized_symbol = alias

        # Resolve index token
        index_token_int = int(KITE_INDEX_TOKENS.get(kite_key) or 0)
        exchange_token_str = ""
        if not index_token_int:
            default_idx = next(
                (d for d in DEFAULT_SCANNER_INDEXES if str(d.get("lookup_symbol") or "").strip().upper() == kite_key),
                None,
            )
            raw_sym = str((default_idx or {}).get("raw_symbol") or "").strip().upper()
            nse_inst = nse_index_map.get(raw_sym) if raw_sym else None
            if nse_inst:
                index_token_int = int(str(nse_inst.get("instrument_token") or "0") or 0)
                exchange_token_str = str(nse_inst.get("exchange_token") or "").strip()

        if not index_token_int:
            indexes_not_found.append({"symbol": symbol, "kite_key": kite_key, "reason": "token_not_found"})
            continue

        token_str = str(index_token_int)

        # Update scanner_index_stocks (match by normalized_symbol or symbol)
        idx_row = db[INDEX_STOCKS_COLLECTION].find_one(
            {"$or": [{"normalized_symbol": normalized_symbol}, {"symbol": kite_key}, {"filter_symbol": symbol.lower()}]},
            {"_id": 1, "kite_token": 1},
        )
        existing_idx_token = str((idx_row or {}).get("kite_token") or "").strip()
        try:
            idx_token_ok = bool(existing_idx_token and int(float(existing_idx_token)) > 0)
        except (ValueError, TypeError):
            idx_token_ok = False

        if idx_token_ok:
            indexes_already_have_token.append(symbol)
        elif idx_row:
            db[INDEX_STOCKS_COLLECTION].update_one(
                {"_id": idx_row["_id"]},
                {"$set": {
                    "kite_token": token_str,
                    "instrument_token": token_str,
                    "exchange_token": exchange_token_str,
                    "normalized_symbol": normalized_symbol,
                    "updated_at": now,
                }},
            )

        # Also update scanner_stocks_list if this index symbol exists there
        stock_row = db[STOCKS_COLLECTION].find_one({"symbol": symbol}, {"_id": 1})
        if stock_row:
            db[STOCKS_COLLECTION].update_one(
                {"_id": stock_row["_id"]},
                {"$set": {"kite_token": token_str, "instrument_token": token_str, "updated_at": now}},
            )

        indexes_updated.append({
            "symbol": symbol,
            "kite_key": kite_key,
            "normalized_symbol": normalized_symbol,
            "token": token_str,
        })

    # Print company names for still-missing stocks
    if stocks_not_found:
        print("\n❌ Stocks still missing token — search by company name:", flush=True)
        for item in stocks_not_found:
            print(f"   {item['symbol']:20} → company: {item['company_name']}", flush=True)

    return {
        "status": "success",
        "stocks_updated": stocks_updated,
        "stocks_updated_count": len(stocks_updated),
        "stocks_already_have_token": stocks_already_have_token,
        "stocks_not_found": stocks_not_found,
        "stocks_not_found_count": len(stocks_not_found),
        "indexes_updated": indexes_updated,
        "indexes_updated_count": len(indexes_updated),
        "indexes_already_have_token": indexes_already_have_token,
        "indexes_not_found": indexes_not_found,
    }


def get_sectors() -> list[dict[str, str]]:
    db = MongoData()._db
    values = db[STOCKS_COLLECTION].distinct("industry")
    sectors = sorted(str(item).strip() for item in values if str(item).strip())
    return [{"label": sector, "value": sector} for sector in sectors]


def _get_symbols_from_universe_history(index_names: list[str], score_date: datetime) -> list[str]:
    """Return stock symbols from scanner_universe_stock_list valid for score_date."""
    db = MongoData()._db
    score_day = score_date.date()

    def _parse_ddmmyyyy(s: str):
        try:
            return datetime.strptime(s.strip(), "%d-%m-%Y").date()
        except Exception:
            return None

    symbols: list[str] = []
    for index_name in index_names:
        records = list(
            db[UNIVERSE_STOCK_LIST_COLLECTION].find(
                {"filter_symbol": index_name},
                {"_id": 0, "stocks": 1, "universe_period_start_date": 1, "universe_period_end_date": 1},
            )
        )
        for rec in records:
            start = _parse_ddmmyyyy(str(rec.get("universe_period_start_date") or ""))
            end_str = str(rec.get("universe_period_end_date") or "").strip()
            end = _parse_ddmmyyyy(end_str) if end_str else None

            if start is None:
                continue
            if start > score_day:
                continue
            if end is not None and end < score_day:
                continue

            symbols.extend(str(s).strip().upper() for s in (rec.get("stocks") or []) if str(s).strip())
            break  # found the matching period for this index

    return sorted(set(symbols))


def _load_meta(
    index_names: list[str],
    sectors: list[str],
    symbols_override: list[str] | None = None,
) -> pd.DataFrame:
    """
    Always use symbols_override (from scanner_universe_stock_list) as the universe source.
    stocks_list is queried only for metadata (sector/industry) — never by universe field.
    """
    db = MongoData()._db

    if not symbols_override:
        return pd.DataFrame()

    projection = {"_id": 0, "symbol": 1, "industry": 1}
    meta_rows = list(db[STOCKS_COLLECTION].find(
        {"symbol": {"$in": symbols_override}},
        projection,
    ))

    # Symbols from universe that have no entry in stocks_list still need to appear
    meta_symbol_set = {str(r.get("symbol") or "").strip() for r in meta_rows}
    for sym in symbols_override:
        if sym not in meta_symbol_set:
            meta_rows.append({"symbol": sym, "industry": ""})

    meta = pd.DataFrame(meta_rows)
    meta["symbol"] = meta["symbol"].astype(str).str.strip()
    meta["sector"] = meta["industry"].fillna("").astype(str).str.strip()
    meta["universe"] = ",".join(sorted(index_names)) if index_names else ""

    meta = meta[meta["symbol"] != ""]
    # every sector selected means the same as none: stocks without a sector stay in
    if sectors and not {item["value"] for item in get_sectors()} <= set(sectors):
        meta = meta[meta["sector"].isin(sectors)]
    meta = meta.drop_duplicates(subset=["symbol"], keep="first").reset_index(drop=True)
    return meta[["symbol", "sector", "universe"]]


def _load_history(symbols: list[str], hist_start: datetime, hist_end: datetime) -> pd.DataFrame:
    if not symbols:
        return pd.DataFrame()
    import parquet_store
    df = parquet_store.load_stock_closes(symbols, hist_start, hist_end)
    if df.empty:
        return df
    df["h_symbol"] = df["h_symbol"].astype(str).str.strip()
    return df


def _compute_metrics(history: pd.DataFrame) -> pd.DataFrame:
    df = history.copy()
    df["ret"] = df.groupby("h_symbol")["ch_closing_price"].pct_change()

    for suffix, periods in TRADING_PERIODS.items():
        perf_col = f"perf_{suffix}"
        vol_col = f"vol_{suffix}"
        df[perf_col] = df.groupby("h_symbol")["ch_closing_price"].pct_change(periods=periods) * 100.0
        df[vol_col] = df.groupby("h_symbol")["ret"].transform(
            lambda series: series.rolling(periods, min_periods=5).std() * 100.0
        )

    metric_columns = [column for column in df.columns if column.startswith(("perf_", "vol_"))]
    df[metric_columns] = df[metric_columns].replace([np.inf, -np.inf], np.nan).fillna(0.0)
    return df


def _evaluate_scores(df: pd.DataFrame, formula: str) -> pd.Series:
    expression = _normalize_formula(formula)
    try:
        return df.eval(expression, engine="python")
    except Exception as exc:
        raise ValueError(f"Invalid scoring formula: {formula}. Parsed: {expression}") from exc


def _attach_kite_tokens(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    if not rows:
        return rows

    stock_meta_map = _load_stock_meta_map(
        [str(row.get("symbol") or "").strip() for row in rows if str(row.get("symbol") or "").strip()]
    )

    enriched_rows: list[dict[str, Any]] = []
    for row in rows:
        symbol = str(row.get("symbol") or "").strip()
        stock_meta = stock_meta_map.get(symbol, {})
        resolved_token = (
            row.get("kite_token")
            or row.get("token")
            or row.get("tokens")
            or row.get("instrument_token")
            or row.get("exchange_token")
            or row.get("code")
            or stock_meta.get("kite_token")
            or stock_meta.get("token")
            or stock_meta.get("tokens")
            or stock_meta.get("instrument_token")
            or stock_meta.get("exchange_token")
            or stock_meta.get("code")
            or ""
        )
        enriched_rows.append(
            {
                **row,
                "kite_token": resolved_token,
                "symbol_token": row.get("symbol_token") or resolved_token,
                "token": row.get("token") or resolved_token,
                "tokens": row.get("tokens") or resolved_token,
                "instrument_token": row.get("instrument_token") or resolved_token,
            }
        )
    return enriched_rows


def _get_portfolio_settings(strategy_id: str) -> dict[str, Any]:
    strategy_oid = _as_object_id(strategy_id)
    db = MongoData()._db
    portfolio_doc = db[PORTFOLIO_COLLECTION].find_one({"_id": strategy_oid})
    if not portfolio_doc:
        raise ValueError("Portfolio not found.")
    return portfolio_doc


def get_portfolio_settings(strategy_id: str) -> dict[str, Any]:
    return _serialize_doc(_get_portfolio_settings(strategy_id))


def _build_investment_payload_from_scores(
    strategy_id: str,
    score_data: list[dict[str, Any]],
    total_capital: float | None = None,
    top_n: int | None = None,
    reuse_leftover_cash: bool = False,
) -> list[dict[str, Any]]:
    if not score_data:
        return []

    portfolio_doc = _get_portfolio_settings(strategy_id)
    resolved_total_capital = _safe_float(
        total_capital,
        _safe_float(portfolio_doc.get("current_value"), _safe_float(portfolio_doc.get("starting_capital"))),
    )
    resolved_top_n = max(1, int(_safe_float(top_n, _safe_float(portfolio_doc.get("entry_rank"), 1))))

    rows_df = pd.DataFrame(score_data)
    if rows_df.empty:
        return []

    for column in ("rank", "last_price", "score", "perf_1M", "perf_3M", "perf_6M", "perf_1Y", "vol_1M", "vol_3M", "vol_6M", "vol_1Y"):
        if column not in rows_df.columns:
            rows_df[column] = 0.0

    rows_df["rank"] = pd.to_numeric(rows_df["rank"], errors="coerce").fillna(0).astype(int)
    rows_df["last_price"] = pd.to_numeric(rows_df["last_price"], errors="coerce").fillna(0.0)
    rows_df["score"] = pd.to_numeric(rows_df["score"], errors="coerce").fillna(0.0)

    investment_rows, _summary = _build_portfolio(rows_df, resolved_total_capital, resolved_top_n, reuse_leftover_cash)
    return investment_rows


def _build_portfolio(
    score_rows: pd.DataFrame, total_capital: float, top_n: int, reuse_leftover_cash: bool = False
) -> tuple[list[dict[str, Any]], dict[str, float]]:
    top_n = max(1, int(top_n or 1))
    equal_investment = float(total_capital) / float(top_n)
    portfolio_rows: list[dict[str, Any]] = []
    used_capital = 0.0

    # Pass 1: every rank gets the same fixed total_capital/top_n slot — same
    # as reuse_leftover_cash off. A rank too expensive for its own slot
    # (qty=0) is tracked by index in `skipped_idx`, not bought yet.
    skipped_idx: list[int] = []
    leftover = 0.0
    for row in score_rows.sort_values("rank").head(top_n).to_dict(orient="records"):
        last_price = float(row.get("last_price") or 0.0)
        qty = int(equal_investment // last_price) if last_price > 0 else 0
        amount = round(qty * last_price, 2)
        used_capital += amount
        if qty == 0:
            skipped_idx.append(len(portfolio_rows))
            leftover += equal_investment
        else:
            leftover += equal_investment - amount
        portfolio_rows.append(
            {
                **row,
                "qty": qty,
                "amount": amount,
                "Investment": round(equal_investment, 2),
            }
        )

    # Pass 2 (reuse_leftover_cash only): spend the pooled leftover buying the
    # ranks Pass 1 skipped, in rank order — e.g. one rank priced above its
    # own slot (skipped) can still get bought once enough other slots'
    # unused cash has pooled up. Every already-bought rank's qty/amount is
    # left untouched.
    if reuse_leftover_cash:
        for idx in skipped_idx:
            if leftover <= 0:
                break
            row = portfolio_rows[idx]
            last_price = float(row.get("last_price") or 0.0)
            if last_price <= 0:
                continue
            qty = int(leftover // last_price)
            if qty > 0:
                amount = round(qty * last_price, 2)
                used_capital += amount
                leftover -= amount
                row["qty"] = qty
                row["amount"] = amount

    portfolio_rows = _attach_kite_tokens(portfolio_rows)

    summary = {
        "total_capital": round(float(total_capital), 2),
        "used_capital": round(used_capital, 2),
        "remaining_capital": round(float(total_capital) - used_capital, 2),
    }
    return portfolio_rows, summary


def generate_stock_scores(payload: dict[str, Any]) -> dict[str, Any]:
    if str(payload.get("score_model") or "current").strip().lower() == "old":
        from scanner.service_before_change_score_code import generate_stock_scores as _old_fn
        return _old_fn({k: v for k, v in payload.items() if k != "score_model"})

    index_names = _normalize_list_payload(payload.get("index_name") or payload.get("index_names"))
    sectors = _normalize_list_payload(payload.get("sectors"))
    min_price = payload.get("min_price")
    max_price = payload.get("max_price")
    top_n = int(payload.get("top_n", 12) or 12)
    total_capital = float(payload.get("total_capital", 1_000_000) or 1_000_000)
    reuse_leftover_cash = bool(payload.get("reuse_leftover_cash", False))
    formula = str(payload.get("formula") or DEFAULT_FORMULA)
    score_date = _coerce_score_date(payload.get("score_date"))
    if pd.isna(score_date):
        score_date = datetime.now(_IST).replace(tzinfo=None)

    if index_names:
        symbols_override = _get_symbols_from_universe_history(index_names, score_date)
        if not symbols_override:
            return {
                "status": "no_data",
                "message": f"No universe stock list found for {index_names} on {score_date.date()}. "
                           "Please run /scanner/kite_sync_universe_stocks first.",
            }
    else:
        symbols_override = []

    meta = _load_meta(index_names, sectors, symbols_override=symbols_override)
    if meta.empty:
        return {
            "status": "no_data",
            "message": "No stocks found for the selected filters.",
        }

    # Load 500 days so compute_sigma_scores_core has enough data for its 400-day filter
    hist_start = score_date - timedelta(days=LOOKBACK_DAYS)
    hist_end = score_date - timedelta(days=1)
    history = _load_history(meta["symbol"].tolist(), hist_start, hist_end)
    if history.empty:
        return {
            "status": "no_data",
            "message": "No historical data found for the selected filters.",
        }

    # Use compute_sigma_scores_core (400/401-day lookback) — exact same logic as sigma-backtest
    from scanner.backtest_engine import compute_sigma_scores_core, parse_dynamic_formula
    expr = parse_dynamic_formula(formula)
    score_ts = pd.Timestamp(score_date)
    history_df = (
        history.set_index("ch_timestamp").sort_index()
        if not isinstance(history.index, pd.DatetimeIndex)
        else history
    )
    latest = compute_sigma_scores_core(history_df, score_ts, expr, meta, "sigma")
    if latest is None or latest.empty:
        return {"status": "no_data", "message": "No stocks scored."}

    latest["last_price"] = latest.get("last_price", pd.Series(dtype=float))
    if "last_price" not in latest.columns or latest["last_price"].isna().all():
        latest["last_price"] = latest.get("ch_closing_price", pd.Series(dtype=float)).round(2)

    if min_price not in (None, "", 0, "0"):
        latest = latest[latest["last_price"] >= float(min_price)]
    if max_price not in (None, "", 0, "0"):
        latest = latest[latest["last_price"] <= float(max_price)]

    if latest.empty:
        return {
            "status": "no_data",
            "message": "No stocks matched the selected price range.",
        }

    # Re-rank after price filter (compute_sigma_scores_core already ranked, but filter may change order)
    latest["rank"] = latest["score"].rank(ascending=False, method="first").astype(int)
    latest = latest.sort_values("rank").reset_index(drop=True)

    ordered_columns = [
        "rank",
        "symbol",
        "sector",
        "universe",
        "score",
        "last_price",
        "last_price_date",
        "perf_1M",
        "perf_3M",
        "perf_6M",
        "perf_9M",
        "perf_1Y",
        "vol_1M",
        "vol_3M",
        "vol_6M",
        "vol_9M",
        "vol_1Y",
    ]
    for column in ordered_columns:
        if column not in latest.columns:
            latest[column] = "" if column == "last_price_date" else 0.0

    snapshot = latest[ordered_columns].replace([np.inf, -np.inf], np.nan).fillna(0.0).round(6)
    snapshot_rows = _attach_kite_tokens(snapshot.to_dict(orient="records"))
    company_names = _load_company_map([str(row.get("symbol") or "").strip() for row in snapshot_rows])
    for row in snapshot_rows:
        symbol = str(row.get("symbol") or "").strip()
        row["company_name"] = company_names.get(symbol) or symbol
    investment_portfolio, summary = _build_portfolio(pd.DataFrame(snapshot_rows), total_capital, top_n, reuse_leftover_cash)

    return {
        "status": "success",
        "meta": {
            "index_names": index_names,
            "sectors": sectors,
            "min_price": min_price,
            "max_price": max_price,
            "top_n": top_n,
            "total_capital": total_capital,
            "formula_used": formula,
            "score_date": score_date.strftime("%Y-%m-%d"),
            "lookback_start": hist_start.strftime("%Y-%m-%d"),
            "lookback_end": hist_end.strftime("%Y-%m-%d"),
        },
        "stocks_scored": snapshot_rows,
        "investment_portfolio": investment_portfolio,
        "summary": summary,
    }


def _load_portfolio_docs(
    portfolio_filter: dict[str, Any],
    *,
    skip: int = 0,
    limit: int = 0,
) -> tuple[list[dict[str, Any]], int]:
    db = MongoData()._db
    total = db[PORTFOLIO_COLLECTION].count_documents(portfolio_filter)
    cursor = db[PORTFOLIO_COLLECTION].find(
        portfolio_filter,
        {
            "_id": 1,
            "strategy_name": 1,
            "name": 1,
            "portfolio_id": 1,
            "portfolio_name": 1,
            "description": 1,
            "combained_portfilio": 1,
            "is_live": 1,
            "created_at": 1,
        },
    ).sort("created_at", -1)
    if skip:
        cursor = cursor.skip(skip)
    if limit:
        cursor = cursor.limit(limit)
    portfolios = list(cursor)
    if not portfolios:
        return [], total

    portfolio_master_ids = {
        _as_object_id(item.get("portfolio_id"))
        for item in portfolios
        if str(item.get("portfolio_id") or "").strip()
    }
    portfolio_master_map: dict[str, dict[str, Any]] = {
        str(doc.get("_id")): doc
        for doc in db[PORTFOLIO_MASTER_COLLECTION].find(
            {"_id": {"$in": list(portfolio_master_ids)}},
            {"_id": 1, "name": 1},
        )
    } if portfolio_master_ids else {}

    for item in portfolios:
        raw_master_id = str(item.get("portfolio_id") or "").strip()
        master_doc = portfolio_master_map.get(raw_master_id, {})
        item["portfolio_master_id"] = raw_master_id
        item["portfolio_master_name"] = str(
            master_doc.get("name")
            or item.get("portfolio_name")
            or item.get("name")
            or item.get("strategy_name")
            or ""
        ).strip()

    return portfolios, total


def _snapshots_for_portfolios(portfolios: list[dict[str, Any]]) -> list[dict[str, Any]]:
    if not portfolios:
        return []

    db = MongoData()._db
    portfolio_ids = [item.get("_id") for item in portfolios if item.get("_id") is not None]
    investments = list(
        db[INVESTMENT_COLLECTION].find(
            {"strategy_id": {"$in": portfolio_ids}},
            {
                "_id": 0,
                "strategy_id": 1,
                "symbol": 1,
                "entry_price": 1,
                "position_qty": 1,
                "qty": 1,
                "quantity": 1,
                "position_status": 1,
                "exit_price": 1,
                "yesterday_close": 1,
                "ltp": 1,
                "last_price": 1,
                "live_price": 1,
                "cmp": 1,
            },
        )
    )

    investments_by_strategy: dict[ObjectId, list[dict[str, Any]]] = {}
    all_active_symbols: set[str] = set()
    for item in investments:
        strategy_id = item.get("strategy_id")
        if isinstance(strategy_id, ObjectId):
            investments_by_strategy.setdefault(strategy_id, []).append(item)
        if int(item.get("position_status", 1) or 1) == 1:
            symbol = str(item.get("symbol") or "").strip().upper()
            if symbol:
                all_active_symbols.add(symbol)

    prefetched_ltp_map, prefetched_close_map = _load_kite_quotes(sorted(all_active_symbols))
    for symbol, close in _load_latest_closes(sorted(all_active_symbols)).items():
        prefetched_close_map.setdefault(symbol.upper(), close)

    snapshots: list[dict[str, Any]] = []
    for portfolio_doc in portfolios:
        strategy_id = portfolio_doc.get("_id")
        if not isinstance(strategy_id, ObjectId):
            continue
        strategy_investments = investments_by_strategy.get(strategy_id, [])
        if not strategy_investments:
            continue
        snapshots.append(
            _build_portfolio_snapshot(
                portfolio_doc,
                strategy_investments,
                include_investments=False,
                allow_history_fallback=False,
                prefetched_ltp_map=prefetched_ltp_map,
                prefetched_close_map=prefetched_close_map,
            )
        )
    return snapshots


def get_portfolio_summary_page(
    portfolio_master_id: str = "",
    skip: int = 0,
    limit: int = 15,
    owner_id: str | None = None,
    locked_ids: set[str] | None = None,
) -> dict[str, Any]:
    """Fast, un-cached page of portfolio snapshots - only fetches investments/quotes
    for the requested page so the list can render immediately instead of waiting on
    every portfolio in the system."""
    normalized_id = str(portfolio_master_id or "").strip()
    portfolio_filter: dict[str, Any] = {}
    if normalized_id:
        # a parent portfolio also lists the strategies of its sub portfolios
        portfolio_filter["portfolio_id"] = {"$in": _scanner_portfolio_tree_ids(normalized_id)}
    if owner_id is not None:
        portfolio_filter["owner_id"] = owner_id  # a user only sees the portfolios they added

    safe_skip = max(0, int(skip or 0))
    safe_limit = max(1, min(200, int(limit or 15)))

    portfolios, total = _load_portfolio_docs(portfolio_filter, skip=safe_skip, limit=safe_limit)
    locked = locked_ids or set()
    if not locked:
        items = _snapshots_for_portfolios(portfolios)
    else:
        # Portfolios over the plan limit: only an id + "locked" goes out — no name, stocks or values,
        # so nothing can be un-blurred in the browser. Their snapshots are not even built.
        open_docs = [d for d in portfolios if str(d.get("_id")) not in locked]
        by_id = {str(s.get("portfolio_id")): s for s in _snapshots_for_portfolios(open_docs)}
        items = []
        for d in portfolios:
            pid = str(d.get("_id"))
            if pid in locked:
                items.append({"portfolio_id": pid, "locked": True})
            elif pid in by_id:
                items.append(by_id[pid])
    return {
        "items": items,
        "total": total,
        "has_more": (safe_skip + len(portfolios)) < total,
    }


def get_portfolio_detail(strategy_id: str) -> dict[str, Any]:
    object_id = _as_object_id(strategy_id)
    db = MongoData()._db
    portfolio_doc = db[PORTFOLIO_COLLECTION].find_one({"_id": object_id})
    if not portfolio_doc:
        raise ValueError("Portfolio not found.")

    investments = list(db[INVESTMENT_COLLECTION].find({"strategy_id": object_id}))
    if not investments:
        raise ValueError("No investments found for this portfolio.")

    return _build_portfolio_snapshot(
        portfolio_doc,
        investments,
        include_investments=True,
        allow_history_fallback=True,
    )


def get_combained_portfolio_detail(strategy_id: str) -> dict[str, Any]:
    object_id = _as_object_id(strategy_id)
    db = MongoData()._db
    portfolio_doc = db[PORTFOLIO_COLLECTION].find_one({"_id": object_id})
    if not portfolio_doc:
        raise ValueError("Portfolio not found.")

    investments = list(db[INVESTMENT_COLLECTION].find({"strategy_id": object_id}))
    if not investments:
        raise ValueError("No investments found for this portfolio.")

    return _build_combained_portfolio_snapshot(portfolio_doc, investments)


def _parse_trend_date(value: Any) -> "pd.Timestamp | None":
    if value in (None, ""):
        return None
    try:
        ts = pd.Timestamp(value)
        if pd.isna(ts):
            return None
        return ts.normalize()
    except Exception:
        return None


def _extract_portfolio_trend_legs(investments: list[dict[str, Any]], combined: bool) -> list[dict[str, Any]]:
    """Break each investment into one or more (symbol, qty, entry, exit) legs
    so combined portfolios' independently-exited primary/secondary tranches
    are tracked separately for the trend chart."""
    legs: list[dict[str, Any]] = []
    for item in investments:
        symbol = str(item.get("symbol") or "").strip().upper()
        entry_date = _parse_trend_date(item.get("entry_date"))
        entry_price = _safe_float(item.get("entry_price"))
        if not symbol or entry_date is None or entry_price <= 0:
            continue
        base_qty = int(_safe_float(item.get("position_qty") or item.get("qty") or item.get("quantity"), 0))
        if base_qty <= 0:
            continue

        if combined:
            primary_qty = int(_safe_float(item.get("primary_investment_qty"), 0))
            secondary_qty = int(_safe_float(item.get("secondary_investment_qty"), 0))
            if primary_qty <= 0 and secondary_qty <= 0:
                primary_qty = base_qty
            if primary_qty > 0:
                legs.append(
                    {
                        "symbol": symbol,
                        "qty": primary_qty,
                        "entry_date": entry_date,
                        "entry_price": entry_price,
                        "exit_date": _parse_trend_date(item.get("primary_exit_date")),
                        "exit_price": _safe_float(item.get("primary_exit_price")) or None,
                    }
                )
            if secondary_qty > 0:
                legs.append(
                    {
                        "symbol": symbol,
                        "qty": secondary_qty,
                        "entry_date": entry_date,
                        "entry_price": entry_price,
                        "exit_date": _parse_trend_date(item.get("secondary_exit_date")),
                        "exit_price": _safe_float(item.get("secondary_exit_price")) or None,
                    }
                )
        else:
            position_status = int(item.get("position_status", 1) or 1)
            exit_date = _parse_trend_date(item.get("exit_date") or item.get("primary_exit_date"))
            exit_price = _safe_float(item.get("exit_price")) or None
            if position_status != 2:
                exit_date = None
                exit_price = None
            legs.append(
                {
                    "symbol": symbol,
                    "qty": base_qty,
                    "entry_date": entry_date,
                    "entry_price": entry_price,
                    "exit_date": exit_date,
                    "exit_price": exit_price,
                }
            )
    return legs


def get_portfolio_trend(strategy_id: str) -> dict[str, Any]:
    """Daily cumulative portfolio P&L built from actual position entry/exit
    dates against scanner_stock_historical_data closes (via parquet_store) -
    closed legs are marked-to-market from entry date to exit date, open legs
    from entry date up to the latest available trading date."""
    import parquet_store

    object_id = _as_object_id(strategy_id)
    db = MongoData()._db
    portfolio_doc = db[PORTFOLIO_COLLECTION].find_one({"_id": object_id})
    if not portfolio_doc:
        raise ValueError("Portfolio not found.")

    investments = list(db[INVESTMENT_COLLECTION].find({"strategy_id": object_id}))
    if not investments:
        raise ValueError("No investments found for this portfolio.")

    combined = bool(portfolio_doc.get("combained_portfilio"))
    legs = _extract_portfolio_trend_legs(investments, combined)
    if not legs:
        raise ValueError("No entry data available to build a trend chart.")

    symbols = sorted({leg["symbol"] for leg in legs})
    start_date = min(leg["entry_date"] for leg in legs)
    end_date = pd.Timestamp.now().normalize()

    index_df = parquet_store.load_index_daily("nifty_500", start_date, end_date)
    if index_df.empty:
        raise ValueError("No index history available to build the trend chart.")

    # scanner_index_historical_data / scanner_stock_historical_data can have
    # sync gaps - whole trading days missing, not just missing values within a
    # day. Using only the rows that happen to exist would let a gap's price
    # movement vanish silently from whichever month straddles it (e.g. a
    # 2-week outage's real loss attributed to neither month). Reindexing onto
    # a full business-day calendar and forward-filling instead holds the last
    # known value flat through the gap and lands the move on the day data
    # resumes, so month-by-month and total returns stay reconcilable.
    master_dates = pd.bdate_range(start_date, end_date)
    index_closes = index_df["i_close_price"].reindex(master_dates).ffill().bfill().to_numpy(dtype=float)

    stock_df = parquet_store.load_stocks_bulk(symbols, start_date, end_date)
    close_pivot = pd.DataFrame(index=master_dates, columns=symbols, dtype=float)
    if not stock_df.empty:
        pivoted = stock_df.pivot_table(index=stock_df.index, columns="h_symbol", values="ch_closing_price", aggfunc="last")
        pivoted = pivoted.reindex(master_dates).ffill()
        for symbol in symbols:
            if symbol in pivoted.columns:
                close_pivot[symbol] = pivoted[symbol]

    # scanner_stock_historical_data typically lags a few trading days behind
    # today's date. Overwrite today's (ffilled/stale) price with a live quote
    # for open legs so they're marked "up to the current date" (matching the
    # live total-return figure shown elsewhere on the portfolio page) instead
    # of freezing at the last sync. Closed legs stay pinned to their exit
    # price regardless, via the frozen_mask logic below.
    still_open_symbols = {leg["symbol"] for leg in legs if leg["exit_date"] is None}
    if end_date in close_pivot.index and still_open_symbols:
        try:
            ltp_map, _ = _build_live_price_map(investments, allow_history_fallback=True)
            for symbol in still_open_symbols:
                live_price = _safe_float(ltp_map.get(symbol))
                if live_price > 0:
                    close_pivot.loc[end_date, symbol] = live_price
        except Exception:
            pass

    n = len(master_dates)
    portfolio_value = np.zeros(n)
    capital_committed = np.zeros(n)

    for leg in legs:
        active_mask = master_dates >= leg["entry_date"]
        if not active_mask.any():
            continue

        prices = close_pivot[leg["symbol"]].to_numpy(dtype=float)
        prices = np.where(np.isnan(prices), leg["entry_price"], prices)

        exit_date = leg["exit_date"]
        if exit_date is not None:
            exit_price = leg["exit_price"] if leg["exit_price"] else leg["entry_price"]
            frozen_mask = master_dates >= exit_date
            prices = np.where(frozen_mask, exit_price, prices)

        portfolio_value += np.where(active_mask, leg["qty"] * prices, 0.0)
        capital_committed += np.where(active_mask, leg["qty"] * leg["entry_price"], 0.0)

    cumulative_pnl = portfolio_value - capital_committed

    first_active_idx = int(np.argmax(capital_committed > 0)) if np.any(capital_committed > 0) else 0
    equity_curve = [
        {
            "date": master_dates[i].strftime("%Y-%m-%d"),
            "portfolio": round(float(portfolio_value[i]), 2),
            "index": round(float(index_closes[i]), 2),
            "cumulative_pnl": round(float(cumulative_pnl[i]), 2),
        }
        for i in range(first_active_idx, n)
    ]

    # cumulative_pnl is correct as a leg-level P&L series, but portfolio_value/
    # capital_committed double-count capital that gets recycled across
    # rebalances (an exit's proceeds funding a same-day new buy look like
    # fresh capital instead of a swap). invested/current capital and every
    # downstream ratio (return%, CAGR, drawdown, monthly ROI) must be pinned
    # to the portfolio's one real fixed capital pool, not that inflated sum.
    declared_capital = _safe_float(portfolio_doc.get("starting_capital"))
    starting_capital = declared_capital if declared_capital > 0 else (float(capital_committed[first_active_idx]) if n else 0.0)
    invested_capital = starting_capital
    current_capital = starting_capital + (float(cumulative_pnl[-1]) if n else 0.0)
    total_return_percent = ((current_capital / invested_capital) - 1) * 100.0 if invested_capital else 0.0

    trimmed_dates = master_dates[first_active_idx:]
    trimmed_pnl = cumulative_pnl[first_active_idx:]
    true_equity = starting_capital + trimmed_pnl
    span_years = max(1e-9, (trimmed_dates[-1] - trimmed_dates[0]).days / 365.0) if len(trimmed_dates) else 1e-9
    cagr_percent = (
        ((current_capital / invested_capital) ** (1 / span_years) - 1) * 100.0
        if invested_capital > 0 and current_capital > 0
        else 0.0
    )

    equity_series = pd.Series(true_equity, index=trimmed_dates)
    rolling_max = equity_series.cummax().replace(0, np.nan)
    drawdown_pct = (equity_series - rolling_max) / rolling_max * 100.0
    max_drawdown_percent = float(abs(drawdown_pct.min())) if drawdown_pct.notna().any() else 0.0
    max_drawdown_date = drawdown_pct.idxmin().strftime("%Y-%m-%d") if drawdown_pct.notna().any() else None

    # Chain each month's Start_Value to the previous month's End_Value rather
    # than independently reading that month's own first business day. Reading
    # them independently drops the price move between the last trading day of
    # one month and the first of the next (e.g. a weekend) from every month's
    # percentage, so the monthly figures never telescope back to the true
    # total return. Chaining makes the product of (1 + monthly_roi) exactly
    # equal current_capital / invested_capital.
    monthly_grouped = equity_series.resample("M").agg(["last"])
    monthly_breakup = []
    prev_end_value = starting_capital
    for idx, row in monthly_grouped.iterrows():
        if pd.isna(row["last"]):
            continue
        start_val = prev_end_value
        end_val = float(row["last"])
        monthly_breakup.append(
            {
                "month": idx.strftime("%Y-%m"),
                "Monthly_ROI_Pct": round(((end_val / start_val) - 1) * 100.0, 3) if start_val else 0.0,
                "Start_Value": round(start_val, 2),
                "End_Value": round(end_val, 2),
            }
        )
        prev_end_value = end_val

    for leg in legs:
        if leg["exit_date"] is None:
            continue
        leg["roi_percent"] = ((leg["exit_price"] - leg["entry_price"]) / leg["entry_price"] * 100.0) if leg["entry_price"] else 0.0
        leg["pnl"] = (leg["exit_price"] - leg["entry_price"]) * leg["qty"]
        leg["holding_days"] = (leg["exit_date"] - leg["entry_date"]).days

    closed_legs = [leg for leg in legs if leg["exit_date"] is not None]
    wins = [leg for leg in closed_legs if leg["roi_percent"] > 0]
    losses = [leg for leg in closed_legs if leg["roi_percent"] < 0]
    total_trades = len(closed_legs)
    win_rate_percent = (len(wins) / total_trades * 100.0) if total_trades else 0.0
    avg_winners_roi_percent = (sum(leg["roi_percent"] for leg in wins) / len(wins)) if wins else 0.0
    avg_losers_roi_percent = (sum(leg["roi_percent"] for leg in losses) / len(losses)) if losses else 0.0
    biggest_winner = max(wins, key=lambda leg: leg["roi_percent"]) if wins else None
    biggest_loser = min(losses, key=lambda leg: leg["roi_percent"]) if losses else None
    # how much a winning trade makes on average for every 1 a losing trade loses
    risk_reward = (avg_winners_roi_percent / abs(avg_losers_roi_percent)) if wins and losses and avg_losers_roi_percent else None
    avg_trades_per_year = total_trades / span_years

    def _leg_summary(leg: dict[str, Any] | None) -> dict[str, Any] | None:
        if leg is None:
            return None
        return {
            "symbol": leg["symbol"],
            "roi_percent": round(leg["roi_percent"], 2),
            "buy_price": round(leg["entry_price"], 2),
            "sell_price": round(leg["exit_price"], 2),
            "start_date": leg["entry_date"].strftime("%Y-%m-%d"),
            "end_date": leg["exit_date"].strftime("%Y-%m-%d"),
            "holding_days": leg["holding_days"],
        }

    return {
        "strategy_id": strategy_id,
        "portfolio_name": str(portfolio_doc.get("strategy_name") or portfolio_doc.get("name") or "Unnamed"),
        "starting_capital": round(starting_capital, 2),
        "current_cumulative_pnl": round(float(cumulative_pnl[-1]), 2) if n else 0.0,
        "positions_count": len(legs),
        "equity_curve": equity_curve,
        "monthly_breakup": monthly_breakup,
        "metrics": {
            "invested_capital": round(invested_capital, 2),
            "current_capital": round(current_capital, 2),
            "total_return_percent": round(total_return_percent, 2),
            "cagr_percent": round(cagr_percent, 2),
            "max_drawdown_percent": round(max_drawdown_percent, 2),
            "max_drawdown_date": max_drawdown_date,
            "win_rate_percent": round(win_rate_percent, 2),
            "avg_winners_roi_percent": round(avg_winners_roi_percent, 2),
            "avg_losers_roi_percent": round(avg_losers_roi_percent, 2),
            "total_trades": total_trades,
            "avg_trades_per_year": round(avg_trades_per_year, 2),
            "risk_reward": round(risk_reward, 3) if risk_reward is not None else None,
            "biggest_winner": _leg_summary(biggest_winner),
            "biggest_loser": _leg_summary(biggest_loser),
        },
    }


def _build_combained_portfolio_snapshot(portfolio_doc: dict[str, Any], investments: list[dict[str, Any]]) -> dict[str, Any]:
    symbols = sorted({str(item.get("symbol") or "").strip() for item in investments if str(item.get("symbol") or "").strip()})
    company_map = _load_company_map(symbols)
    ltp_map, close_map = _build_live_price_map(investments, allow_history_fallback=True)

    active_investment = 0.0
    realized_returns = 0.0
    unrealized_returns = 0.0
    day_returns = 0.0
    active_holdings = 0
    enriched_investments: list[dict[str, Any]] = []

    for item in investments:
        symbol = str(item.get("symbol") or "").strip()
        entry_price = _safe_float(item.get("entry_price"))
        base_qty = int(_safe_float(item.get("position_qty") or item.get("qty") or item.get("quantity"), 0))
        position_status = int(item.get("position_status", 1) or 1)
        primary_qty = int(_safe_float(item.get("primary_investment_qty"), 0))
        secondary_qty = int(_safe_float(item.get("secondary_investment_qty"), 0))
        if primary_qty <= 0 and secondary_qty <= 0:
          primary_qty = base_qty
        exit_price = _safe_float(item.get("exit_price"), entry_price)

        if position_status == 1:
            ltp = _safe_float(ltp_map.get(symbol), entry_price)
            close = _safe_float(item.get("yesterday_close"), close_map.get(symbol, ltp))
            if not item.get("primary_exit_date"):
                qty = primary_qty or 0
                active_investment += entry_price * qty
                unrealized_returns += (ltp - entry_price) * qty
            elif item.get("primary_exit_price") is not None:
                exit_qty = int(_safe_float(item.get("primary_exit_qty"), primary_qty or base_qty))
                realized_returns += (_safe_float(item.get("primary_exit_price"), ltp) - entry_price) * exit_qty

            if secondary_qty > 0:
                if not item.get("secondary_exit_date"):
                    active_investment += entry_price * secondary_qty
                    unrealized_returns += (ltp - entry_price) * secondary_qty
                elif item.get("secondary_exit_price") is not None:
                    exit_qty = int(_safe_float(item.get("secondary_exit_qty"), secondary_qty))
                    realized_returns += (_safe_float(item.get("secondary_exit_price"), ltp) - entry_price) * exit_qty

            day_returns += (ltp - close) * base_qty
            active_holdings += 1
        else:
            ltp = exit_price if exit_price > 0 else entry_price
            close = ltp
            exit_qty = int(_safe_float(item.get("exit_qty"), base_qty))
            realized_returns += (ltp - entry_price) * exit_qty

        overall_pnl_amount = (ltp - entry_price) * base_qty
        overall_pnl_percent = ((ltp - entry_price) / entry_price * 100.0) if entry_price else 0.0
        today_pnl = (ltp - close) * base_qty if position_status == 1 else 0.0
        today_change = ((ltp - close) / close * 100.0) if close and position_status == 1 else 0.0

        investment_row = _serialize_doc(item)
        investment_row.update(
            {
                "_id": str(item.get("_id") or ""),
                "company_name": company_map.get(symbol, symbol or "N/A"),
                "investment_amount": round(entry_price * base_qty, 2),
                "ltp": round(ltp, 2),
                "overall_pnl_amount": round(overall_pnl_amount, 2),
                "overall_pnl_percent": round(overall_pnl_percent, 2),
                "today_pnl": round(today_pnl, 2),
                "today_change": round(today_change, 2),
                "yesterday_close": round(close, 2),
                "exit_type": investment_row.get("indentification"),
                "entry_type": investment_row.get("indentification"),
            }
        )

        if item.get("secondary_exit_date") and not item.get("primary_exit_date"):
            exit_qty = int(_safe_float(item.get("secondary_exit_qty"), secondary_qty))
            secondary_exit_price = _safe_float(item.get("secondary_exit_price"), ltp)
            investment_row.update(
                {
                    "secondary_exit_date": _serialize_value(item.get("secondary_exit_date")),
                    "secondary_exit_price": round(secondary_exit_price, 2),
                    "secondary_exit_qty": exit_qty,
                    "secondary_exit_rank": item.get("secondary_exit_rank"),
                    "exit_type": "Secondary",
                    "exit_date": _serialize_value(item.get("secondary_exit_date")),
                    "exit_price": round(secondary_exit_price, 2),
                    "exit_qty": exit_qty,
                    "exit_overall_pnl_amount": round((secondary_exit_price - entry_price) * exit_qty, 2),
                    "exit_overall_pnl_percent": round(((secondary_exit_price - entry_price) / entry_price * 100.0) if entry_price else 0.0, 2),
                    "entry_type": "Primary" if position_status == 1 else investment_row.get("entry_type"),
                }
            )

        if item.get("primary_exit_date") and not item.get("secondary_exit_date"):
            exit_qty = int(_safe_float(item.get("primary_exit_qty"), primary_qty or base_qty))
            primary_exit_price = _safe_float(item.get("primary_exit_price"), ltp)
            investment_row.update(
                {
                    "primary_exit_date": _serialize_value(item.get("primary_exit_date")),
                    "primary_exit_price": round(primary_exit_price, 2),
                    "primary_exit_qty": exit_qty,
                    "primary_exit_rank": item.get("primary_exit_rank"),
                    "exit_type": "Primary",
                    "exit_date": _serialize_value(item.get("primary_exit_date")),
                    "exit_price": round(primary_exit_price, 2),
                    "exit_qty": exit_qty,
                    "exit_overall_pnl_amount": round((primary_exit_price - entry_price) * exit_qty, 2),
                    "exit_overall_pnl_percent": round(((primary_exit_price - entry_price) / entry_price * 100.0) if entry_price else 0.0, 2),
                    "entry_type": "Secondary" if position_status == 1 and secondary_qty > 0 else investment_row.get("entry_type"),
                }
            )

        if item.get("primary_exit_date") and item.get("secondary_exit_date"):
            exit_qty = int(_safe_float(item.get("exit_qty"), base_qty))
            investment_row.update(
                {
                    "entry_type": "Primary & Secondary",
                    "exit_overall_pnl_amount": round((ltp - entry_price) * exit_qty, 2),
                    "exit_overall_pnl_percent": round(((ltp - entry_price) / entry_price * 100.0) if entry_price else 0.0, 2),
                }
            )

        enriched_investments.append(investment_row)

    total_returns = realized_returns + unrealized_returns
    current_value = active_investment + total_returns
    total_returns_pct = (total_returns / active_investment * 100.0) if active_investment else 0.0
    day_returns_pct = (day_returns / current_value * 100.0) if current_value else 0.0

    serialized_portfolio = _serialize_doc(portfolio_doc)
    return {
        "portfolio_id": str(portfolio_doc.get("_id") or ""),
        "portfolio_name": str(portfolio_doc.get("strategy_name") or portfolio_doc.get("name") or "Unnamed").strip() or "Unnamed",
        "strategy_id": str(portfolio_doc.get("_id") or ""),
        "strategy_name": str(portfolio_doc.get("strategy_name") or portfolio_doc.get("name") or "Unnamed").strip() or "Unnamed",
        "description": str(portfolio_doc.get("description") or "").strip(),
        "total_stocks": len([row for row in investments if int(row.get("position_status", 1) or 1) != SKIPPED_STATUS]),
        "holdings": active_holdings,
        "current_investment": round(active_investment, 2),
        "investment_value": round(active_investment, 2),
        "current_value": round(current_value, 2),
        "realized_returns_value": round(realized_returns, 2),
        "unrealized_returns_value": round(unrealized_returns, 2),
        "total_returns_value": round(total_returns, 2),
        "total_returns_percent": round(total_returns_pct, 2),
        "day_returns_value": round(day_returns, 2),
        "day_returns_percent": round(day_returns_pct, 2),
        "investments": enriched_investments,
        "formula": serialized_portfolio.get("formula", ""),
        "strategy_index": serialized_portfolio.get("indexes", ""),
        "sector": serialized_portfolio.get("sectors", ""),
        "starting_capital": _safe_float(serialized_portfolio.get("starting_capital")),
        "entry_rank": serialized_portfolio.get("entry_rank", 0),
        "exit_rank": serialized_portfolio.get("exit_rank", 0),
        "rebalance_frequency": serialized_portfolio.get("rebalance_frequency", ""),
        "rebalance_date": serialized_portfolio.get("rebalance_date", ""),
        "entry_rank_1": serialized_portfolio.get("entry_rank_1", 0),
        "exit_rank_1": serialized_portfolio.get("exit_rank_1", 0),
        "rebalance_frequency_1": serialized_portfolio.get("rebalance_frequency_1", ""),
        "rebalance_date_1": serialized_portfolio.get("rebalance_date_1", ""),
        "position_sizing": serialized_portfolio.get("position_sizing", ""),
        "formula_1": serialized_portfolio.get("formula_1", ""),
        "alternative_rebalance_days": serialized_portfolio.get("alternative_rebalance_days", []),
        "uncorrelated_asset_status": bool(serialized_portfolio.get("uncorrelated_asset_status", False)),
        "uncorrelated_asset_allocation": _safe_float(serialized_portfolio.get("uncorrelated_asset_allocation")),
        "uncorrelated_asset_type": serialized_portfolio.get("uncorrelated_asset_type", "gold_bees"),
        "created_at": _serialize_value(portfolio_doc.get("created_at")),
        "timestamp": datetime.utcnow().isoformat(),
        "stocks_ltp": {key: round(_safe_float(value), 2) for key, value in ltp_map.items()},
        "portfolio": serialized_portfolio,
    }


def generate_combained_stock_scores(payload: dict[str, Any]) -> dict[str, Any]:
    first = generate_stock_scores(payload)
    if first.get("status") != "success":
        return first

    second_payload = {
        "index_name": payload.get("index_name_1") or payload.get("index_names_1"),
        "sectors": payload.get("sectors_1"),
        "min_price": payload.get("min_price_1"),
        "max_price": payload.get("max_price_1"),
        "top_n": payload.get("top_n_1", payload.get("top_n", 12)),
        "total_capital": payload.get("total_capital_1", payload.get("total_capital", 1_000_000)),
        "score_date": payload.get("score_date_1", payload.get("score_date")),
        "formula": payload.get("formula_1"),
        "reuse_leftover_cash": payload.get("reuse_leftover_cash", False),
    }
    second = generate_stock_scores(second_payload)
    if second.get("status") != "success":
        return {
            **first,
            "stocks_scored_1": [],
        }

    response = dict(first)
    response["stocks_scored_1"] = second.get("stocks_scored", [])
    return response


def _fetch_live_ltp_map(stocks: list[dict[str, Any]]) -> dict[str, float]:
    """
    Current LTP (not the scanner's last close) for each stock, sourced from
    whichever broker is enabled=True in kite_market_config — that collection
    is the single switch for "which broker feeds market data" (kite/dhan are
    both wired for trading, but only one is ever the active data feed).
    Raises ValueError if that broker's access token is missing/expired so a
    new portfolio is never silently entered at a stale close price.
    """
    symbols = sorted({str(stock.get("symbol") or "").strip().upper() for stock in stocks if str(stock.get("symbol") or "").strip()})
    if not symbols:
        return {}

    db = MongoData()._db

    # Angel One first (TOTP login, no daily token to renew) whenever its credentials are set up in
    # kite_market_config {broker: "angelone"}; otherwise the active feed broker as before.
    if db["kite_market_config"].find_one({"broker": "angelone", "api_key": {"$nin": [None, ""]}}, {"_id": 1}):
        from scanner.angelone import fetch_angelone_ltp_map
        try:
            return fetch_angelone_ltp_map(db, symbols, STOCKS_COLLECTION)
        except ValueError as exc:
            raise ValueError(f"{exc}. Could not fetch live prices from Angel One for the portfolio.") from exc

    broker = _get_active_broker()

    if broker == "dhan":
        client_id, access_token = _load_dhan_credentials()
        if not access_token or not client_id:
            raise ValueError("Dhan is the active data-feed broker (kite_market_config) but its access token is not configured.")
        from features.dhan_broker_ws import validate_access_token as _validate_dhan_token
        if not _validate_dhan_token(access_token):
            raise ValueError("Dhan access token has expired or is invalid. Please relogin to Dhan before creating the portfolio.")

        security_id_by_symbol: dict[str, str] = {}
        for row in db[STOCKS_COLLECTION].find({"symbol": {"$in": symbols}}, {"_id": 0, "symbol": 1, "dhan_security_id": 1}):
            symbol = str(row.get("symbol") or "").strip().upper()
            sec_id = str(row.get("dhan_security_id") or "").strip()
            if symbol and sec_id:
                security_id_by_symbol[symbol] = sec_id
        for stock in stocks:
            symbol = str(stock.get("symbol") or "").strip().upper()
            sec_id = str(stock.get("dhan_token") or "").strip()
            if symbol and sec_id:
                security_id_by_symbol.setdefault(symbol, sec_id)

        symbol_by_security_id = {sec_id: symbol for symbol, sec_id in security_id_by_symbol.items() if sec_id.isdigit()}
        if not symbol_by_security_id:
            return {}

        from features.broker_gateway import dhan_quote_post
        ltp_map: dict[str, float] = {}
        for batch in _chunkify_strings(list(symbol_by_security_id.keys()), 100):
            try:
                response = dhan_quote_post({"NSE_EQ": [int(sec_id) for sec_id in batch]}, access_token, client_id, 10.0)
                payload = response.json() if response is not None and response.ok else {}
            except Exception:
                payload = {}
            eq_data = (payload.get("data") or {}).get("NSE_EQ") or payload.get("NSE_EQ") or {}
            if not isinstance(eq_data, dict):
                continue
            for sec_id_str, info in eq_data.items():
                symbol = symbol_by_security_id.get(str(sec_id_str))
                ltp = _safe_float((info or {}).get("last_price"))
                if symbol and ltp > 0:
                    ltp_map[symbol] = round(ltp, 2)
        return ltp_map

    # kite
    cfg = db["kite_market_config"].find_one({"broker": "kite", "enabled": True}, {"api_key": 1, "access_token": 1}) or {}
    api_key = str(cfg.get("api_key") or "").strip()
    access_token = str(cfg.get("access_token") or "").strip()
    if not access_token or not api_key:
        raise ValueError("Kite is the active data-feed broker (kite_market_config) but its access token is not configured.")
    from features.kite_broker_ws import validate_access_token as _validate_kite_token
    if not _validate_kite_token(access_token):
        raise ValueError("Kite access token has expired or is invalid. Please relogin to Kite before creating the portfolio.")

    token_by_symbol: dict[str, str] = {}
    for stock in stocks:
        symbol = str(stock.get("symbol") or "").strip().upper()
        token = str(stock.get("kite_token") or "").strip()
        if symbol and token:
            token_by_symbol.setdefault(symbol, token)
    missing_symbols = [symbol for symbol in symbols if symbol not in token_by_symbol]
    if missing_symbols:
        for row in db[STOCKS_COLLECTION].find({"symbol": {"$in": missing_symbols}}, {"_id": 0, "symbol": 1, "kite_token": 1}):
            symbol = str(row.get("symbol") or "").strip().upper()
            token = str(row.get("kite_token") or "").strip()
            if symbol and token:
                token_by_symbol.setdefault(symbol, token)

    symbol_by_token = {token: symbol for symbol, token in token_by_symbol.items() if token.isdigit()}
    if not symbol_by_token:
        return {}

    kite = get_kite_instance(access_token)
    ltp_map: dict[str, float] = {}
    for batch in _chunkify_strings(list(symbol_by_token.keys()), 500):
        try:
            quotes = kite.quote([int(token) for token in batch]) or {}
        except Exception:
            quotes = {}
        for token_str, quote_payload in quotes.items():
            symbol = symbol_by_token.get(str(token_str))
            ltp = _safe_float((quote_payload or {}).get("last_price"))
            if symbol and ltp > 0:
                ltp_map[symbol] = round(ltp, 2)
    return ltp_map


# a pick that was not bought: kept on the portfolio so the reason is visible, but it is no holding
SKIPPED_STATUS = 3


def save_investment_portfolio(invest_stocks: list[dict[str, Any]], strategy_id: str) -> int:
    strategy_oid = _as_object_id(strategy_id)
    db = MongoData()._db
    stock_meta_map = _load_stock_meta_map(
        [str(stock.get("symbol") or "").strip() for stock in invest_stocks if str(stock.get("symbol") or "").strip()]
    )
    live_ltp_map = _fetch_live_ltp_map(invest_stocks)
    investment_docs = []
    skipped_docs: list[dict[str, Any]] = []
    for stock in invest_stocks:
        symbol = str(stock.get("symbol") or "").strip()
        # a holding needs shares: a negative quantity (no cash to buy with) is never saved
        quantity = int(_safe_float(stock.get("qty"), 0))
        if quantity < 0:
            continue
        if quantity == 0:
            # a pick whose single share did not fit the budget: kept on record as "skipped" (status 3),
            # not as a holding, so the portfolio shows why it is missing
            if stock.get("skip_reason") and symbol:
                skipped_docs.append({
                    "symbol": symbol,
                    "entry_price": _safe_float(stock.get("last_price")),
                    "entry_date": datetime.utcnow(),
                    "strategy_id": strategy_oid,
                    "position_status": SKIPPED_STATUS,
                    "position_qty": 0,
                    "exited_qty": 0,
                    "symbol_type": "equity",
                    "rank": int(_safe_float(stock.get("rank"), 0)),
                    "universe": stock.get("universe"),
                    "sector": stock.get("sector"),
                    "score": _safe_float(stock.get("score")),
                    "investment_amount": 0.0,
                    "budget": _safe_float(stock.get("Investment")),
                    "skip_reason": str(stock.get("skip_reason")),
                })
            continue
        stock_meta = stock_meta_map.get(symbol, {})
        entry_price = live_ltp_map.get(symbol.upper()) or _safe_float(stock.get("last_price"))
        resolved_token = (
            stock.get("kite_token")
            or stock.get("symbol_token")
            or stock.get("token")
            or stock.get("tokens")
            or stock.get("instrument_token")
            or stock.get("exchange_token")
            or stock.get("code")
            or stock_meta.get("kite_token")
            or stock_meta.get("symbol_token")
            or stock_meta.get("token")
            or stock_meta.get("tokens")
            or stock_meta.get("instrument_token")
            or stock_meta.get("exchange_token")
            or stock_meta.get("code")
        )
        investment_doc = {
            "entry_price": entry_price,
            "position_qty": int(_safe_float(stock.get("qty"), 0)),
            "rank": int(_safe_float(stock.get("rank"), 0)),
            "universe": stock.get("universe"),
            "sector": stock.get("sector"),
            "score": _safe_float(stock.get("score")),
            "symbol": stock.get("symbol"),
            "investment_amount": _safe_float(stock.get("amount")),
            "perf_1M": _safe_float(stock.get("perf_1M")),
            "perf_3M": _safe_float(stock.get("perf_3M")),
            "perf_6M": _safe_float(stock.get("perf_6M")),
            "perf_1Y": _safe_float(stock.get("perf_1Y")),
            "vol_1M": _safe_float(stock.get("vol_1M")),
            "vol_3M": _safe_float(stock.get("vol_3M")),
            "vol_6M": _safe_float(stock.get("vol_6M")),
            "vol_1Y": _safe_float(stock.get("vol_1Y")),
            "entry_date": datetime.utcnow(),
            "strategy_id": strategy_oid,
            "position_status": 1,
            "exited_qty": 0,
            "symbol_type": "equity",
            "kite_token": resolved_token,
            "symbol_token": resolved_token,
            "token": resolved_token,
            "tokens": resolved_token,
            "instrument_token": resolved_token,
            "exchange_token": stock.get("exchange_token") or stock_meta.get("exchange_token") or stock.get("code") or stock_meta.get("code"),
            "indentification": stock.get("indentification"),
            "primary_investment_amount": stock.get("primary_investment_amount"),
            "primary_investment_investment": stock.get("primary_investment_investment"),
            "primary_investment_qty": stock.get("primary_investment_qty"),
            "primary_investment_rank": stock.get("primary_investment_rank"),
            "secondary_investment_amount": stock.get("secondary_investment_amount"),
            "secondary_investment_allocation": stock.get("secondary_investment_allocation"),
            "secondary_investment_qty": stock.get("secondary_investment_qty"),
            "secondary_investment_rank": stock.get("secondary_investment_rank"),
        }
        investment_docs.append(investment_doc)
    if not investment_docs:
        return 0
    if skipped_docs:
        db[INVESTMENT_COLLECTION].insert_many(skipped_docs)
    insert_result = db[INVESTMENT_COLLECTION].insert_many(investment_docs)
    inserted_ids = list(insert_result.inserted_ids or [])
    post_insert_updates: list[UpdateOne] = []
    for inserted_id, investment_doc in zip(inserted_ids, investment_docs):
        resolved_token = investment_doc.get("symbol_token") or investment_doc.get("kite_token") or investment_doc.get("token")
        if resolved_token in (None, ""):
            continue
        post_insert_updates.append(
            UpdateOne(
                {"_id": inserted_id},
                {
                    "$set": {
                        "symbol_token": resolved_token,
                        "kite_token": resolved_token,
                        "token": resolved_token,
                        "tokens": resolved_token,
                        "instrument_token": resolved_token,
                    }
                },
            )
        )
    if post_insert_updates:
        db[INVESTMENT_COLLECTION].bulk_write(post_insert_updates, ordered=False)
    _clear_portfolio_summary_cache()
    return len(investment_docs)


def save_portfolio_settings(portfolio_data: dict[str, Any]) -> str:
    if not isinstance(portfolio_data, dict) or not portfolio_data:
        raise ValueError("portfolio_settings is required.")

    db = MongoData()._db
    portfolio_doc = dict(portfolio_data)
    portfolio_doc["created_at"] = datetime.utcnow()
    result = db[PORTFOLIO_COLLECTION].insert_one(portfolio_doc)
    _clear_portfolio_summary_cache()
    return str(result.inserted_id)




def get_scanner_portfolio_options(owner_id: str | None = None) -> list[dict[str, str]]:
    """Every portfolio with its parent ("" = top level), so the UI can draw the tree."""
    db = MongoData()._db
    items = list(
        db[PORTFOLIO_MASTER_COLLECTION]
        .find({"owner_id": owner_id} if owner_id is not None else {}, {"_id": 1, "name": 1, "parent_id": 1, "created_at": 1})
        .sort("created_at", -1)
    )
    options: list[dict[str, str]] = []
    for item in items:
        value = str(item.get("_id") or "").strip()
        name = str(item.get("name") or "").strip()
        if value and name:
            options.append({"_id": value, "name": name, "parent_id": str(item.get("parent_id") or "").strip()})
    return options


def _scanner_portfolio_tree_ids(portfolio_master_id: str) -> list[str]:
    """The portfolio itself plus all its sub portfolios, at any depth."""
    db = MongoData()._db
    children: dict[str, list[str]] = {}
    for doc in db[PORTFOLIO_MASTER_COLLECTION].find({}, {"_id": 1, "parent_id": 1}):
        parent_id = str(doc.get("parent_id") or "").strip()
        if parent_id:
            children.setdefault(parent_id, []).append(str(doc.get("_id")))
    ids = [portfolio_master_id]
    for current in ids:  # grows while walking down the tree
        ids.extend(child for child in children.get(current, []) if child not in ids)
    return ids


def _resolve_scanner_portfolio_master(portfolio_settings: dict[str, Any], owner_id: str = "", is_admin: bool = False) -> tuple[str, str]:
    db = MongoData()._db
    # a user only ever sees / reuses portfolios they added (an admin also sees older, owner-less ones)
    owned: dict[str, Any] = {"$or": [{"owner_id": owner_id}, {"owner_id": {"$exists": False}}]} if is_admin else {"owner_id": owner_id}
    provided_portfolio_id = str(portfolio_settings.get("portfolio_id") or "").strip()
    provided_name = str(portfolio_settings.get("portfolio_name") or portfolio_settings.get("name") or "").strip()

    if provided_portfolio_id:
        portfolio_doc = db[PORTFOLIO_MASTER_COLLECTION].find_one(
            {"_id": _as_object_id(provided_portfolio_id), **({} if is_admin else owned)}, {"_id": 1, "name": 1}
        )
        if not portfolio_doc:
            raise ValueError("Portfolio not found.")
        portfolio_name = str(portfolio_doc.get("name") or "").strip()
        if not portfolio_name:
            raise ValueError("Selected portfolio name is empty.")
        return str(portfolio_doc.get("_id")), portfolio_name

    if not provided_name:
        raise ValueError("portfolio_name is required.")

    parent_id = str(portfolio_settings.get("parent_portfolio_id") or "").strip()
    if parent_id and not db[PORTFOLIO_MASTER_COLLECTION].find_one({"_id": _as_object_id(parent_id), **({} if is_admin else owned)}, {"_id": 1}):
        raise ValueError("Parent portfolio not found.")

    # names only have to be unique among portfolios under the same parent
    existing_doc = db[PORTFOLIO_MASTER_COLLECTION].find_one(
        {
            "name": {"$regex": f"^{re.escape(provided_name)}$", "$options": "i"},
            "parent_id": parent_id if parent_id else {"$in": [None, ""]},
            **owned,
        },
        {"_id": 1, "name": 1},
    )
    if existing_doc:
        portfolio_name = str(existing_doc.get("name") or "").strip() or provided_name
        return str(existing_doc.get("_id")), portfolio_name

    result = db[PORTFOLIO_MASTER_COLLECTION].insert_one(
        {"name": provided_name, "parent_id": parent_id, "created_at": datetime.utcnow(), **({"owner_id": owner_id} if owner_id else {})}
    )
    return str(result.inserted_id), provided_name

def save_portfolio(portfolio_settings: dict[str, Any], invest_stock_data: list[dict[str, Any]], owner_id: str = "", is_admin: bool = False) -> dict[str, Any]:
    if not portfolio_settings:
        raise ValueError("portfolio_settings is required.")
    if not invest_stock_data:
        raise ValueError("invest_stock_data is required.")

    resolved_portfolio_id, resolved_portfolio_name = _resolve_scanner_portfolio_master(portfolio_settings, owner_id, is_admin)
    next_portfolio_settings = dict(portfolio_settings)
    next_portfolio_settings.pop("parent_portfolio_id", None)  # kept on the portfolio, not the strategy
    next_portfolio_settings["portfolio_id"] = resolved_portfolio_id
    next_portfolio_settings["portfolio_name"] = resolved_portfolio_name
    next_portfolio_settings["name"] = resolved_portfolio_name
    if owner_id:
        next_portfolio_settings["owner_id"] = owner_id  # counted against the user's portfolio limit

    portfolio_strategy_id = save_portfolio_settings(next_portfolio_settings)
    inserted_count = save_investment_portfolio(invest_stock_data, portfolio_strategy_id)
    return {
        "status": "success",
        "portfolio_id": resolved_portfolio_id,
        "portfolio_name": resolved_portfolio_name,
        "portfolio_strategy_id": portfolio_strategy_id,
        "inserted_investments": inserted_count,
    }


def delete_portfolio(portfolio_id: str) -> dict[str, Any]:
    object_id = _as_object_id(portfolio_id)
    db = MongoData()._db
    result = db[PORTFOLIO_COLLECTION].delete_one({"_id": object_id})
    if result.deleted_count == 0:
        raise ValueError(f"Portfolio not found: {portfolio_id}")
    db[INVESTMENT_COLLECTION].delete_many({"strategy_id": object_id})
    _clear_portfolio_summary_cache()
    return {"status": "success", "deleted_portfolio_id": portfolio_id}


def update_portfolio_investments(
    portfolio_strategy_id: str,
    invest_stock_data: list[dict[str, Any]] | None,
    *,
    score_data: list[dict[str, Any]] | None = None,
    total_capital: float | None = None,
    top_n: int | None = None,
    reuse_leftover_cash: bool = False,
) -> dict[str, Any]:
    payload_rows = list(invest_stock_data or [])
    if not payload_rows and score_data:
        payload_rows = _build_investment_payload_from_scores(
            portfolio_strategy_id,
            score_data,
            total_capital=total_capital,
            top_n=top_n,
            reuse_leftover_cash=reuse_leftover_cash,
        )
    if not payload_rows:
        raise ValueError("invest_stock_data or score_data is required.")

    inserted_count = save_investment_portfolio(payload_rows, portfolio_strategy_id)
    if inserted_count == 0:
        raise ValueError("Nothing was invested: there is no cash to buy these stocks with.")
    _clear_portfolio_summary_cache()
    return {
        "status": "success",
        "portfolio_strategy_id": portfolio_strategy_id,
        "inserted_investments": inserted_count,
    }


def get_live_portfolio(strategy_id: str) -> dict[str, Any]:
    return get_portfolio_detail(strategy_id)


def get_live_combained_portfolio(strategy_id: str) -> dict[str, Any]:
    return get_combained_portfolio_detail(strategy_id)


def _update_position_as_exited(investment_id: ObjectId, exit_price: float, exit_qty: int, exit_rank: int = 0) -> bool:
    db = MongoData()._db
    result = db[INVESTMENT_COLLECTION].update_one(
        {"_id": investment_id},
        {
            "$set": {
                "exit_price": round(exit_price, 2),
                "exit_date": datetime.utcnow(),
                "exit_qty": exit_qty,
                "exit_rank": exit_rank,
                "position_status": 2,
            }
        },
    )
    if result.modified_count > 0:
        _clear_portfolio_summary_cache()
    return result.modified_count > 0


def rebalance_portfolio(strategy_id: str) -> dict[str, Any]:
    from scanner.price_filter import price_bounds, rank_with_price_filter

    detail = get_portfolio_detail(strategy_id)
    # the filter saved with the strategy applies to every rebalance's new buys
    min_price, max_price = price_bounds(detail.get("portfolio") or {}, require_enabled=True)
    score_request = {
        "index_name": detail.get("strategy_index"),
        "sectors": detail.get("sector"),
        "min_price": None,  # score everything; the price filter is applied below, to buys only
        "max_price": None,
        "top_n": detail.get("entry_rank"),
        "total_capital": detail.get("starting_capital"),
        "score_date": nse_trade_date(),
        "formula": detail.get("formula"),
    }
    score_result = generate_stock_scores(score_request)
    stocks_scored = score_result.get("stocks_scored", [])
    if not stocks_scored:
        # without a ranking every holding would look "below exit rank" and be sold
        raise ValueError(f"Rebalance not done, nothing was changed: {score_result.get('message') or 'no stocks could be scored.'}")
    active_positions = [row for row in detail.get("investments", []) if int(row.get("position_status", 1) or 1) == 1]
    held = {str(row.get("symbol") or "").strip() for row in active_positions}
    stocks_scored = rank_with_price_filter(stocks_scored, min_price, max_price, held)
    score_map = {str(item.get("symbol")): item for item in stocks_scored}

    db = MongoData()._db
    starting_capital = _safe_float(detail.get("starting_capital"))
    # Derived fresh from the ledger's own records every call — see
    # _compute_idle_cash's docstring for why this replaced a persisted
    # cash_balance field (that drifted out of sync whenever something
    # outside rebalance_portfolio touched an investment doc directly).
    cash_balance = _compute_idle_cash(starting_capital, detail.get("investments", []))

    total_investment_amount = sum(_safe_float(stock.get("ltp")) * int(_safe_float(stock.get("position_qty"), 0)) for stock in active_positions)

    exited_stocks: list[dict[str, Any]] = []
    update_status: list[dict[str, Any]] = []
    insert_status: list[dict[str, Any]] = []
    exit_stock_investment_amount = 0.0

    exit_rank_threshold = int(_safe_float(detail.get("exit_rank"), 0))
    entry_rank_threshold = int(_safe_float(detail.get("entry_rank"), 0))
    for stock in active_positions:
        symbol = str(stock.get("symbol") or "").strip()
        current_rank = int(_safe_float((score_map.get(symbol) or {}).get("rank"), 999999))
        if symbol and current_rank > exit_rank_threshold:
            entry_price = _safe_float(stock.get("entry_price"))
            ltp = _safe_float(stock.get("ltp"), entry_price)
            qty = int(_safe_float(stock.get("position_qty"), 0))
            entry_amount = round(entry_price * qty, 2)
            exit_value = qty * ltp
            ok = _update_position_as_exited(_as_object_id(stock.get("_id")), ltp, qty, current_rank)
            update_status.append({"symbol": symbol, "status": "Updated" if ok else "Failed"})
            exited_stocks.append(
                {
                    "symbol": symbol,
                    "entry_price": round(entry_price, 2),
                    "entry_amount": entry_amount,
                    "exit_price": round(ltp, 2),
                    "exit_date": datetime.utcnow().isoformat(),
                    "exit_qty": qty,
                    "exit_value": round(exit_value, 2),
                    "pnl": round(exit_value - entry_amount, 2),
                }
            )
            exit_stock_investment_amount += exit_value

    cash_balance += exit_stock_investment_amount
    active_symbols = {str(p.get("symbol") or "").strip() for p in active_positions if int(p.get("position_status", 1) or 1) == 1}
    exited_symbols = {str(item.get("symbol") or "").strip() for item in exited_stocks}
    # New buys follow the same rule as the EOD Score page and the backtest (scanner/buy_plan.py):
    # every open slot gets an equal budget; cash left over buys one share of a stock whose budget fell
    # short; with Stock Rollover on, a stock that still cannot be bought is replaced by the next ranked
    # one that fits; otherwise it is only skipped.
    from scanner.buy_plan import plan_buys, skip_reason
    from scanner.rollover import roll_over

    portfolio_settings = detail.get("portfolio") or {}
    rollover = portfolio_settings.get("stock_rollover") is True
    reuse_leftover = portfolio_settings.get("reuse_leftover_cash") is True
    ranked_rows = sorted(stocks_scored, key=lambda row: _safe_float(row.get("rank"), 999999))
    row_of = {str(row.get("symbol") or "").strip(): row for row in ranked_rows}
    price_of = lambda symbol: _safe_float((row_of.get(symbol) or {}).get("last_price"))
    held_after = len(active_symbols - exited_symbols)
    open_slots = max(entry_rank_threshold - held_after, 0)  # also fills slots left empty by an earlier skip
    top_symbols = [str(row.get("symbol") or "").strip() for row in ranked_rows[:entry_rank_threshold]]
    candidates = [symbol for symbol in top_symbols if symbol not in active_symbols][:open_slots]
    if rollover and candidates:
        candidates = roll_over(candidates, [str(row.get("symbol") or "").strip() for row in ranked_rows],
                               cash_balance, price_of, active_symbols)
    bought, skipped = plan_buys(candidates, price_of, cash_balance, reuse_leftover=reuse_leftover)
    budget = cash_balance / len(candidates) if candidates else 0.0
    new_buy_investment_amount = 0.0
    skipped_status: list[dict[str, Any]] = []
    for symbol, qty, ltp in bought:
        stock = row_of[symbol]
        investment_amount = round(qty * ltp, 2)
        db[INVESTMENT_COLLECTION].insert_one(
            {
                "symbol": stock.get("symbol"),
                "entry_price": ltp,
                "entry_date": datetime.utcnow(),
                "strategy_id": _as_object_id(strategy_id),
                "position_status": 1,
                "position_qty": qty,
                "exited_qty": 0,
                "symbol_type": "equity",
                "sector": stock.get("sector"),
                "universe": stock.get("universe"),
                "score": stock.get("score"),
                "rank": stock.get("rank"),
                "investment_amount": investment_amount,
            }
        )
        insert_status.append(
            {
                "symbol": stock.get("symbol"),
                "status": "Inserted",
                "entry_price": round(ltp, 2),
                "qty": qty,
                "investment_amount": investment_amount,
                "rank": stock.get("rank"),
                "sector": stock.get("sector"),
                "score": stock.get("score"),
            }
        )
        cash_balance -= investment_amount
        new_buy_investment_amount += investment_amount
    for symbol, ltp in skipped:
        # kept on record as "skipped" (status 3), with the reason, not as a holding
        stock = row_of[symbol]
        reason = skip_reason(ltp, budget, cash_balance, rollover)
        db[INVESTMENT_COLLECTION].insert_one(
            {
                "symbol": stock.get("symbol"),
                "entry_price": ltp,
                "entry_date": datetime.utcnow(),
                "strategy_id": _as_object_id(strategy_id),
                "position_status": SKIPPED_STATUS,
                "position_qty": 0,
                "exited_qty": 0,
                "symbol_type": "equity",
                "sector": stock.get("sector"),
                "universe": stock.get("universe"),
                "score": stock.get("score"),
                "rank": stock.get("rank"),
                "investment_amount": 0.0,
                "budget": round(budget, 2),
                "skip_reason": reason,
            }
        )
        skipped_status.append({"symbol": stock.get("symbol"), "rank": stock.get("rank"), "entry_price": round(ltp, 2), "reason": reason})
    if bought or skipped:
        _clear_portfolio_summary_cache()

    return {
        "total_investment_before": round(total_investment_amount, 2),
        "exit_stock_value": round(exit_stock_investment_amount, 2),
        "new_buy_amount": round(new_buy_investment_amount, 2),
        "remaining_capital_after": round(cash_balance, 2),
        "exited_count": len(exited_stocks),
        "new_buy_count": len(insert_status),
        "exited_stocks": exited_stocks,
        "update_status": update_status,
        "insert_status": insert_status,
        "skipped_stocks": skipped_status,
    }


def rebalance_combained_portfolio(strategy_id: str) -> dict[str, Any]:
    return rebalance_portfolio(strategy_id)


def invest_goldbees_strategy(strategy_id: str) -> dict[str, Any]:
    detail = get_portfolio_detail(strategy_id)
    active_positions = [row for row in detail.get("investments", []) if int(row.get("position_status", 1) or 1) == 1]
    exited_stocks: list[dict[str, Any]] = []
    update_status: list[dict[str, Any]] = []
    db = MongoData()._db

    total_investment_amount = sum(_safe_float(stock.get("entry_price")) * int(_safe_float(stock.get("position_qty"), 0)) for stock in active_positions)
    current_investment_amount = sum(_safe_float(stock.get("ltp")) * int(_safe_float(stock.get("position_qty"), 0)) for stock in active_positions)
    # cash the portfolio really has: starting capital less what the open holdings cost, plus what
    # every earlier exit made or lost (leaving that out bought gold with money that was not there)
    current_remaining_amount = _compute_idle_cash(_safe_float(detail.get("starting_capital")), detail.get("investments", []))
    remaining_payment = current_remaining_amount + current_investment_amount

    for stock in active_positions:
        symbol = str(stock.get("symbol") or "").strip()
        ltp = _safe_float(stock.get("ltp"), _safe_float(stock.get("entry_price")))
        qty = int(_safe_float(stock.get("position_qty"), 0))
        ok = _update_position_as_exited(_as_object_id(stock.get("_id")), ltp, qty, 0)
        update_status.append({"symbol": symbol, "status": "Updated" if ok else "Failed"})
        exited_stocks.append(
            {
                "symbol": symbol,
                "exit_price": round(ltp, 2),
                "exit_date": datetime.utcnow().isoformat(),
                "exit_qty": qty,
                "exit_value": round(qty * ltp, 2),
            }
        )

    gold_cash = max(0.0, (remaining_payment - 1000.0) * (_safe_float(detail.get("uncorrelated_asset_allocation")) / 100.0))
    gold_ltp = _build_live_price_map([{"symbol": "GOLDBEES", "position_status": 1}], allow_history_fallback=True)[0].get("GOLDBEES")
    if not gold_ltp:
        gold_ltp = _load_latest_closes(["GOLDBEES"]).get("GOLDBEES", 0.0)
    if not gold_ltp:
        gold_ltp = 125.4
    gold_qty = int(gold_cash // gold_ltp) if gold_ltp > 0 else 0
    investment_amount = gold_qty * gold_ltp
    insert_status: list[dict[str, Any]] = []
    if gold_qty > 0:
        db[INVESTMENT_COLLECTION].insert_one(
            {
                "symbol": "GOLDBEES",
                "entry_price": round(gold_ltp, 2),
                "position_qty": gold_qty,
                "rank": 0,
                "universe": "nifty_500",
                "sector": "Gold",
                "score": 0,
                "investment_amount": round(investment_amount, 2),
                "perf_1M": 0,
                "perf_3M": 0,
                "perf_6M": 0,
                "perf_1Y": 0,
                "vol_1M": 0,
                "vol_3M": 0,
                "vol_6M": 0,
                "vol_1Y": 0,
                "entry_date": datetime.utcnow(),
                "strategy_id": _as_object_id(strategy_id),
                "position_status": 1,
                "exited_qty": 0,
                "symbol_type": "equity",
            }
        )
        insert_status.append({"symbol": "GOLDBEES", "status": "Inserted"})
        _clear_portfolio_summary_cache()

    return {
        "total_investment_before": round(total_investment_amount, 2),
        "exit_stock_value": round(current_investment_amount, 2),
        "remaining_capital_after": round(remaining_payment - investment_amount, 2),
        "exited_count": len(exited_stocks),
        "new_buy_count": len(insert_status),
        "exited_stocks": exited_stocks,
        "update_status": update_status,
        "insert_status": insert_status,
    }


def exit_goldbees_strategy(strategy_id: str) -> dict[str, Any]:
    detail = get_portfolio_detail(strategy_id)
    gold_rows = [
        row
        for row in detail.get("investments", [])
        if int(row.get("position_status", 1) or 1) == 1 and str(row.get("symbol") or "").strip().upper() == "GOLDBEES"
    ]
    if not gold_rows:
        raise ValueError("No active GOLDBEES position found.")

    exited_stocks = []
    update_status = []
    for stock in gold_rows:
        symbol = str(stock.get("symbol") or "").strip()
        ltp = _safe_float(stock.get("ltp"), _safe_float(stock.get("entry_price")))
        qty = int(_safe_float(stock.get("position_qty"), 0))
        ok = _update_position_as_exited(_as_object_id(stock.get("_id")), ltp, qty, 0)
        update_status.append({"symbol": symbol, "status": "Updated" if ok else "Failed"})
        exited_stocks.append(
            {
                "symbol": symbol,
                "exit_price": round(ltp, 2),
                "exit_date": datetime.utcnow().isoformat(),
                "exit_qty": qty,
                "exit_value": round(qty * ltp, 2),
            }
        )

    return {
        "status": "success",
        "exited_count": len(exited_stocks),
        "new_buy_count": 0,
        "exited_stocks": exited_stocks,
        "update_status": update_status,
    }


# =====================================================================
# Scanner Backtest
# =====================================================================
def run_scanner_backtest(payload: dict[str, Any]) -> dict[str, Any]:
    if str(payload.get("score_model") or "current").strip().lower() == "old":
        from scanner.service_before_change_score_code import run_scanner_backtest as _old_fn
        return _old_fn({k: v for k, v in payload.items() if k != "score_model"})

    from scanner.backtest_engine import (
        ultra_backtest_v2_fastest_fixed_v3,
        load_index_daily,
        load_stocks_bulk,
        get_universe_stocks,
    )

    DEFAULT_FORMULA = "((70% * 6 Month Volatility) + (20% * 3 Month Performance) + (10% * 1 Year Performance)) / 3 Month Volatility"
    DEFAULT_FILTER_ACTION = "go_cash"
    DEFAULT_UNIVERSES = ["nifty_50", "nifty_500"]
    DEFAULT_GOLD_ALLOC = 0.85

    # Basic portfolio settings
    capital = float(payload.get("starting_capital", 1_000_000))
    indexes = payload.get("indexes", DEFAULT_UNIVERSES)
    entry_rank = int(payload.get("entry_rank", 12))
    exit_rank = int(payload.get("exit_rank", 40))
    rebalance_frequency = str(payload.get("rebalance_frequency", "Monthly"))
    rebalance_day = int(payload.get("rebalance_date", 10))
    from scanner.price_filter import price_bounds
    min_price, max_price = price_bounds(payload)
    formula = str(payload.get("formula", DEFAULT_FORMULA)).strip() or DEFAULT_FORMULA
    strategy_name = str(payload.get("strategy_name", "My Strategy")).strip() or "My Strategy"

    start_date_str = payload.get("start_date")
    end_date_str = payload.get("end_date")
    start_dt = datetime.strptime(str(start_date_str), "%Y-%m-%d")
    end_dt = datetime.strptime(str(end_date_str), "%Y-%m-%d")

    # Regime filter
    exit_regime_filter_status = bool(payload.get("regime_filter_status", True))
    from scanner.market_filter import clean_params
    from scanner.charges import charge_settings
    charges = charge_settings(payload)
    indicator_name = str(payload.get("regime_indicator") or "supertrend").lower()
    regime_timeframe = str(payload.get("regime_timeframe") or "weekly").lower()
    indicator_params = clean_params(indicator_name, payload.get("regime_params"))
    regime_filter_indexes = str(payload.get("regime_filter_indexes", "nifty_500")).strip()
    regime_filter_action = str(payload.get("regime_filter_action", DEFAULT_FILTER_ACTION))

    # Uncorrelated asset
    uncorrelated_asset_status = bool(payload.get("uncorrelated_asset_status", True))
    uncorrelated_asset_type = str(payload.get("uncorrelated_asset_type", "gold_bees"))
    uncorrelated_asset_allocation = int(payload.get("uncorrelated_asset_allocation", 85))
    gold_alloc = uncorrelated_asset_allocation / 100.0 if uncorrelated_asset_type == "gold_bees" else DEFAULT_GOLD_ALLOC

    # Per-stock stop-loss auto-rebalance
    stoploss_status = bool(payload.get("stoploss_status", False))
    stoploss_percent = payload.get("stoploss_percent")
    stoploss_percent = float(stoploss_percent) if stoploss_percent not in (None, "") else None
    stoploss_rebalance_timing = str(payload.get("stoploss_rebalance_timing", "same_day"))

    # Off by default (unchecked) — preserves every existing strategy's original
    # fixed cash/len(candidates) slot sizing. Checked = a candidate too
    # expensive for its own slot rolls that slot's leftover cash into the
    # remaining buy candidates instead of leaving it idle.
    reuse_leftover_cash_status = bool(payload.get("reuse_leftover_cash", False))

    print(f"\n=== Scanner Backtest Configuration ===")
    print(f"Strategy: {strategy_name} | Indexes: {indexes} | Capital: {capital:,.0f}")
    print(f"Entry: {entry_rank} | Exit: {exit_rank} | {rebalance_frequency} day={rebalance_day}")
    print(f"Regime: {regime_timeframe} {indicator_name} {indicator_params} ({regime_filter_indexes}) → {regime_filter_action}")
    print(f"Gold: {uncorrelated_asset_type} alloc={gold_alloc:.0%} | Start: {start_dt.date()} | End: {end_dt.date()}")

    # Load data
    from scanner.sector_filter import symbols_in_sectors
    stock_symbols = symbols_in_sectors(get_universe_stocks(indexes), payload.get("sectors"))
    print(f"Loaded {len(stock_symbols)} symbols.")

    df_index = load_index_daily(regime_filter_indexes, start_dt, end_dt)
    regime_history = load_index_daily(regime_filter_indexes, pd.Timestamp(start_dt) - pd.DateOffset(years=10), end_dt)
    df_gold = load_index_daily(uncorrelated_asset_type, start_dt, end_dt)
    extended_start = pd.Timestamp(start_dt) - pd.Timedelta(days=500)
    # full price history: the price filter is applied per scoring date inside the engine
    df_stocks = load_stocks_bulk(stock_symbols, extended_start, end_dt)

    print("Running backtest...")
    (
        metrics,
        eq_df,
        trades_df,
        monthly_json,
        monthly_stats_json,
        equity_curve_json,
        snapshots_df,
        monthly_equity_json,
        yearly_equity_json,
        daily_json,
        weekly_json,
        monthly_final_json,
        yearly_final_json,
        quarterly_json,
        monthly_closed_json,
        closed_trades_df,
        regime_events,
        stoploss_events,
    ) = ultra_backtest_v2_fastest_fixed_v3(
        df_index,
        df_stocks,
        df_gold,
        start_date=start_dt,
        end_date=end_dt,
        top_n=entry_rank,
        initial_capital=capital,
        gold_alloc=gold_alloc,
        FORMULA=formula,
        EXIT_RANK=exit_rank,
        EXIT_REGIME_FILTER_STATUS=exit_regime_filter_status,
        UNCORRELATED_ASSET_STATUS=uncorrelated_asset_status,
        INDICATOR_NAME=indicator_name,
        INDICATOR_PARAMS=indicator_params,
        REGIME_TIMEFRAME=regime_timeframe,
        REGIME_HISTORY=regime_history,
        ALTERNATIVE_REBALANCE_DAY=str(payload.get("alternative_rebalance_day") or "next_day"),
        CHARGES=charges,
        GOLD_AT_START=bool(payload.get("gold_at_start", False)),
        FILTER_ACTION=regime_filter_action,
        REBALANCE_FREQUENCY=rebalance_frequency,
        REBALANCE_DAY_OR_WEEK=rebalance_day,
        UNIVERSE_INDEXES=indexes,
        MIN_PRICE=min_price,
        MAX_PRICE=max_price,
        STOCK_ROLLOVER=bool(payload.get("stock_rollover", False)),
        STOPLOSS_STATUS=stoploss_status,
        STOPLOSS_PERCENT=stoploss_percent,
        STOPLOSS_BUY_TIMING=stoploss_rebalance_timing,
        REUSE_LEFTOVER_CASH_STATUS=reuse_leftover_cash_status,
    )

    # Serialize closed_trades_df — convert Timestamps to ISO strings for JSON safety
    closed_trades_json: list[dict[str, Any]] = []
    if closed_trades_df is not None and not closed_trades_df.empty:
        ct = closed_trades_df.copy()
        for col in ["buy_date", "sell_date"]:
            if col in ct.columns:
                ct[col] = ct[col].apply(lambda v: v.strftime("%Y-%m-%d") if pd.notna(v) and hasattr(v, "strftime") else (str(v) if pd.notna(v) else None))
        closed_trades_json = ct.to_dict(orient="records")

    # Regime events Excel export disabled: it wrote regime_events_XXXX.xlsx to disk on every backtest
    # and the files piled up. The frontend builds the report download from the API response instead.
    # # Build flat regime events rows for Excel
    # regime_excel_rows = []
    # for ev in (regime_events or []):
    #     base = {
    #         "Signal Date": ev.get("signal_date", ""),
    #         "Signal": ev.get("signal", ""),
    #         "Trade Date": ev.get("sell_date", ev.get("buy_date", "")),
    #     }
    #     if ev.get("signal") == "Sell":
    #         for s in ev.get("stocks_sold", []):
    #             regime_excel_rows.append({**base, "Action": s.get("action", "SELL_SIGNAL"), "Symbol": s["symbol"], "Qty": s["qty"], "Price": s["price"], "Rank": s.get("rank", "")})
    #         for s in ev.get("stocks_skipped", []):
    #             regime_excel_rows.append({**base, "Action": "SKIPPED_NO_PRICE", "Symbol": s["symbol"], "Qty": "", "Price": "", "Rank": ""})
    #         g = ev.get("gold_bought")
    #         if g:
    #             regime_excel_rows.append({**base, "Action": "BUY_GOLDBEES", "Symbol": "gold_bees", "Qty": g["qty"], "Price": g["price"], "Rank": ""})
    #     else:
    #         g = ev.get("gold_sold")
    #         if g:
    #             regime_excel_rows.append({**base, "Action": "SELL_GOLDBEES", "Symbol": "gold_bees", "Qty": g["qty"], "Price": g["price"], "Rank": ""})
    #         for s in ev.get("stocks_bought", []):
    #             regime_excel_rows.append({**base, "Action": s.get("action", "BUY_REENTER"), "Symbol": s["symbol"], "Qty": s["qty"], "Price": s["price"], "Rank": s.get("rank", "")})

    # if regime_excel_rows:
    #     import random
    #     df_regime = pd.DataFrame(regime_excel_rows)
    #     out_path = f"regime_events_{random.randint(1000, 9999)}.xlsx"
    #     df_regime.to_excel(out_path, index=False)
    #     print(f"📁 Regime Events Excel → {out_path}")

    # Benchmark line: the regime-filter index unless the user picked another one. Only the
    # reported "index" series changes — trading, regime signals and rebalance dates are untouched.
    benchmark_index = str(payload.get("benchmark_index") or regime_filter_indexes).strip() or regime_filter_indexes
    if benchmark_index != regime_filter_indexes:
        equity_curve_json = _rebase_benchmark_series(equity_curve_json, benchmark_index, start_dt, end_dt)
    daily_equity_json = _daily_equity_with_benchmark(eq_df, benchmark_index, start_dt, end_dt)

    return {
        "status": "success",
        "benchmark_index": benchmark_index,
        # every trading day: portfolio value + benchmark close (equity_curve_json is month-end only)
        "daily_equity_json": daily_equity_json,
        "metrics": metrics,
        "monthly_roi": monthly_json,
        "equity_curve_json": equity_curve_json,
        "daily_drawdown_json": metrics.pop("daily_drawdown_json", []),
        "monthly_drawdown_json": metrics.pop("monthly_drawdown_json", []),
        "equity_details": eq_df.to_dict(orient="records"),
        "trade_history": trades_df.to_dict(orient="records"),
        "closed_trades_json": closed_trades_json,
        "monthly_equity_json": monthly_equity_json,
        "yearly_equity_json": yearly_equity_json,
        "daily_json": daily_json,
        "weekly_json": weekly_json,
        "monthly_final_json": monthly_final_json,
        "yearly_final_json": yearly_final_json,
        "quarterly_json": quarterly_json,
        "monthly_closed_json": monthly_closed_json,
        "regime_events": regime_events or [],
        "stoploss_events": stoploss_events or [],
    }


def _bees_ratio_rebalance_dates(
    trading_dates: pd.DatetimeIndex,
    start_date: pd.Timestamp,
    end_date: pd.Timestamp,
    rebalance_frequency: str,
    rebalance_day_or_week: int,
    alternative_rebalance_day: str,
) -> list[pd.Timestamp]:
    """Rebalance-cycle target dates for the bees-ratio strategy, resolved
    against the real trading-day series two ways:
      - "next_day": snap forward to the next available trading day — same
        forward-only behavior as backtest_engine.generate_rebalance_dates
        (backtest_engine.py:452), which this mirrors for monthly/weekly/
        bi-weekly/bi-monthly.
      - "current_day": keep a cycle only if its target date is itself
        exactly a trading day; otherwise that cycle is dropped, not
        substituted — per explicit user confirmation this option means
        "exact date only," unlike generate_rebalance_dates' forward-snap.
    """
    freq = str(rebalance_frequency or "monthly").strip().lower()
    day_or_week = int(rebalance_day_or_week)
    weekday_map = {1: "MON", 2: "TUE", 3: "WED", 4: "THU", 5: "FRI"}
    weekday_code = weekday_map.get(day_or_week, "MON")

    targets: list[pd.Timestamp] = []
    if freq == "monthly":
        for m in pd.date_range(start_date, end_date, freq="MS"):
            targets.append(m + pd.DateOffset(days=day_or_week - 1))
    elif freq == "weekly":
        targets.extend(pd.date_range(start_date, end_date, freq=f"W-{weekday_code}"))
    elif freq == "bi-weekly":
        targets.extend(pd.date_range(start_date, end_date, freq=f"W-{weekday_code}")[::2])
    elif freq == "bi-monthly":
        for m in pd.date_range(start_date, end_date, freq="MS"):
            targets.append(m + pd.Timedelta(days=7) + pd.DateOffset(days=day_or_week - 1))
    else:
        return _bees_ratio_rebalance_dates(
            trading_dates, start_date, end_date, "monthly", rebalance_day_or_week, alternative_rebalance_day
        )

    dates: list[pd.Timestamp] = []
    for target in targets:
        if target < start_date or target > end_date:
            continue
        if alternative_rebalance_day == "current_day":
            if target in trading_dates:
                dates.append(target)
        else:
            candidates = trading_dates[trading_dates >= target]
            if len(candidates):
                cand = candidates.min()
                if cand <= end_date:
                    dates.append(cand)

    return sorted(set(dates))


def run_bees_ratio_backtest(payload: dict[str, Any]) -> dict[str, Any]:
    """Two-asset ratio-rotation backtest for the /scanner/bees-ratio page:
    on each scheduled rebalance date, hold `target_index` when
    close(index)/close(target_index) is below `ratio`, hold `index` when
    it's above, and do nothing when the desired side is already held (a
    trade only happens when the ratio crosses the threshold and flips the
    desired side) — rules confirmed directly with the user. Response shape
    (metrics / equity_curve_json / trade_history) mirrors run_scanner_backtest's
    (service.py:5000) so the frontend can render it with the same patterns,
    even though this is a dedicated, much simpler engine — nothing like a
    2-asset ratio rotation exists in ultra_backtest_v2_fastest_fixed_v3
    (backtest_engine.py), which is a multi-stock ranked-portfolio strategy.
    """
    from scanner.backtest_engine import load_index_daily

    index_symbol = str(payload.get("index") or "").strip().lower()
    target_symbol = str(payload.get("target_index") or "").strip().lower()
    if not index_symbol or not target_symbol:
        raise ValueError("index and target_index are required.")
    if index_symbol == target_symbol:
        raise ValueError("index and target_index must be different.")

    try:
        threshold = float(payload.get("ratio"))
    except (TypeError, ValueError):
        raise ValueError("ratio must be a number.")

    capital = float(payload.get("starting_capital", 1_000_000))
    if capital <= 0:
        raise ValueError("starting_capital must be greater than 0.")

    rebalance_frequency = str(payload.get("rebalance_frequency") or "monthly")
    rebalance_day = int(payload.get("rebalance_date") or 1)
    alternative_rebalance_day = str(payload.get("alternative_rebalance_day") or "next_day").strip().lower()

    start_date_str = payload.get("start_date")
    end_date_str = payload.get("end_date")
    start_dt = datetime.strptime(str(start_date_str), "%Y-%m-%d")
    end_dt = datetime.strptime(str(end_date_str), "%Y-%m-%d")
    if start_dt > end_dt:
        raise ValueError("start_date cannot be after end_date.")

    df_index = load_index_daily(index_symbol, start_dt, end_dt)
    df_target = load_index_daily(target_symbol, start_dt, end_dt)
    if df_index.empty:
        raise ValueError(f"No price history found for index={index_symbol} in this date range.")
    if df_target.empty:
        raise ValueError(f"No price history found for target_index={target_symbol} in this date range.")

    # Full daily series = union of both symbols' trading days, forward-filled
    # so a day only one side traded on still has a usable price for both —
    # needed for the daily mark-to-market equity curve, not just rebalance days.
    all_dates = df_index.index.union(df_target.index).sort_values()
    index_close = df_index["i_close_price"].reindex(all_dates).ffill()
    target_close = df_target["i_close_price"].reindex(all_dates).ffill()

    valid_mask = index_close.notna() & target_close.notna()
    all_dates = all_dates[valid_mask]
    index_close = index_close[valid_mask]
    target_close = target_close[valid_mask]
    if len(all_dates) == 0:
        raise ValueError("No overlapping trading history for index and target_index in this date range.")

    rebalance_dates = _bees_ratio_rebalance_dates(
        all_dates, pd.Timestamp(start_dt), pd.Timestamp(end_dt),
        rebalance_frequency, rebalance_day, alternative_rebalance_day,
    )
    rebalance_set = set(rebalance_dates)
    price_by_symbol = {index_symbol: index_close, target_symbol: target_close}

    cash = capital
    qty = 0.0
    current_holding: str | None = None
    trade_history: list[dict[str, Any]] = []
    # One row per rebalance date actually checked (whether or not it resulted
    # in a switch) — index_price/target_price/ratio here are exactly
    # index_price / target_price, the same values the switch decision above
    # uses, so this is a direct audit trail for verifying the ratio math.
    ratio_checks: list[dict[str, Any]] = []
    total_switches = 0

    for d in all_dates:
        if d not in rebalance_set:
            continue
        date_str = d.strftime("%Y-%m-%d")
        index_price_today = float(index_close.loc[d])
        target_price_today = float(target_close.loc[d])
        if target_price_today <= 0:
            continue
        ratio_value = index_price_today / target_price_today

        if ratio_value < threshold:
            desired: str | None = target_symbol
        elif ratio_value > threshold:
            desired = index_symbol
        else:
            desired = current_holding  # exactly on threshold -> no action

        action = "NO_ACTION"
        if desired is not None and desired != current_holding:
            action = f"SWITCH_TO_{desired.upper()}"

        ratio_checks.append({
            "date": date_str,
            "index_symbol": index_symbol,
            "index_price": round(index_price_today, 4),
            "target_symbol": target_symbol,
            "target_price": round(target_price_today, 4),
            "ratio": round(ratio_value, 6),
            "threshold": threshold,
            "holding_before": current_holding or "cash",
            "action": action,
        })

        if desired is None or desired == current_holding:
            continue

        if current_holding is not None:
            sell_price = float(price_by_symbol[current_holding].loc[d])
            cash += qty * sell_price
            trade_history.append({
                "date": date_str, "action": "SELL", "symbol": current_holding,
                "price": round(sell_price, 2), "qty": round(qty, 4),
                "cash_after": round(cash, 2), "portfolio_value_after": round(cash, 2),
            })
            qty = 0.0
            current_holding = None

        buy_price = float(price_by_symbol[desired].loc[d])
        if buy_price > 0:
            qty = cash / buy_price
            cash -= qty * buy_price
            current_holding = desired
            total_switches += 1
            trade_history.append({
                "date": date_str, "action": "BUY", "symbol": desired,
                "price": round(buy_price, 2), "qty": round(qty, 4),
                "cash_after": round(cash, 2), "portfolio_value_after": round(cash + qty * buy_price, 2),
            })

    # Daily mark-to-market equity curve (portfolio) + buy-and-hold-`index`
    # benchmark (index), both scaled to the same starting capital — same
    # {date, portfolio, index} shape ScannerBacktest.tsx's createEquityChart
    # (ScannerBacktest.tsx:643) already expects.
    index_start_price = float(index_close.iloc[0])
    equity_curve_json: list[dict[str, Any]] = []
    portfolio_values: list[float] = []
    running_cash = capital
    running_qty = 0.0
    running_holding: str | None = None
    trade_iter = iter(trade_history)
    next_trade = next(trade_iter, None)

    for d in all_dates:
        date_str = d.strftime("%Y-%m-%d")
        while next_trade is not None and next_trade["date"] == date_str:
            if next_trade["action"] == "SELL":
                running_cash = next_trade["cash_after"]
                running_qty = 0.0
                running_holding = None
            else:
                running_qty = next_trade["qty"]
                running_cash = next_trade["cash_after"]
                running_holding = next_trade["symbol"]
            next_trade = next(trade_iter, None)

        if running_holding is None:
            portfolio_value = running_cash
        else:
            portfolio_value = running_cash + running_qty * float(price_by_symbol[running_holding].loc[d])

        portfolio_values.append(portfolio_value)
        benchmark_value = float(index_close.loc[d]) / index_start_price * capital
        equity_curve_json.append({
            "date": date_str,
            "portfolio": round(portfolio_value, 2),
            "index": round(benchmark_value, 2),
        })

    final_capital = portfolio_values[-1] if portfolio_values else capital
    total_return = (final_capital - capital) / capital * 100.0 if capital else 0.0

    portfolio_series = pd.Series(portfolio_values, index=pd.to_datetime(all_dates))
    years = max((portfolio_series.index[-1] - portfolio_series.index[0]).days / 365.25, 1e-9)
    cagr = ((final_capital / capital) ** (1.0 / years) - 1.0) * 100.0 if capital > 0 and final_capital > 0 else 0.0

    # Drawdown stats — same peak/bottom/recovery methodology run_scanner_backtest's
    # engine uses (backtest_engine.py:1587-1631), reapplied to our own portfolio series.
    rolling_max = portfolio_series.cummax()
    drawdown_pct_series = (portfolio_series - rolling_max) / rolling_max * 100.0
    max_drawdown = abs(float(drawdown_pct_series.min())) if len(drawdown_pct_series) else 0.0

    dd_start_date = dd_bottom_date = dd_recovery_date = None
    dd_duration_days = 0
    dd_start_portfolio = dd_bottom_portfolio = dd_drop_amount = dd_drop_percent = None
    daily_drawdown_json: list[dict[str, Any]] = []

    if len(portfolio_series):
        dd_end = drawdown_pct_series.idxmin()
        at_peak = portfolio_series.loc[:dd_end] == rolling_max.loc[:dd_end]
        dd_start_candidates = portfolio_series.loc[:dd_end][at_peak]
        dd_start = dd_start_candidates.index[-1] if len(dd_start_candidates) else portfolio_series.index[0]

        start_value = float(portfolio_series.loc[dd_start])
        bottom_value = float(portfolio_series.loc[dd_end])
        drop_amount = start_value - bottom_value
        drop_percent = (drop_amount / start_value * 100.0) if start_value else 0.0

        after_dd = portfolio_series.loc[dd_end:]
        recovered = after_dd[after_dd >= start_value]
        recovery_ts = recovered.index[0] if len(recovered) else None
        duration_days = (
            (recovery_ts - dd_start).days if recovery_ts is not None else (portfolio_series.index[-1] - dd_start).days
        )

        dd_start_date = dd_start.strftime("%Y-%m-%d")
        dd_bottom_date = dd_end.strftime("%Y-%m-%d")
        dd_recovery_date = recovery_ts.strftime("%Y-%m-%d") if recovery_ts is not None else None
        dd_duration_days = int(duration_days)
        dd_start_portfolio = round(start_value, 2)
        dd_bottom_portfolio = round(bottom_value, 2)
        dd_drop_amount = round(drop_amount, 2)
        dd_drop_percent = round(drop_percent, 2)

        daily_drawdown_json = [
            {
                "date": ts.strftime("%Y-%m-%d"),
                "portfolio_value": round(float(portfolio_series.loc[ts]), 2),
                "peak_value": round(float(rolling_max.loc[ts]), 2),
                "drawdown_rupee": round(float(portfolio_series.loc[ts] - rolling_max.loc[ts]), 2),
                "drawdown_pct": round(float(drawdown_pct_series.loc[ts]), 4),
            }
            for ts in portfolio_series.index
        ]

    # Closed (round-trip) trades — every SELL in trade_history always closes the
    # position opened by the immediately preceding BUY (we always fully exit
    # before entering the other side, so there's never an overlapping/ambiguous
    # pairing) — same FIFO-closed-trade concept run_scanner_backtest's engine
    # uses (backtest_engine.py:1270 _closed_trades_fifo), just trivial here
    # since it's always exactly one open lot at a time.
    closed_trades: list[dict[str, Any]] = []
    pending_buy: dict[str, Any] | None = None
    for trade in trade_history:
        if trade["action"] == "BUY":
            pending_buy = trade
        elif trade["action"] == "SELL" and pending_buy is not None:
            buy_date = datetime.strptime(pending_buy["date"], "%Y-%m-%d")
            sell_date = datetime.strptime(trade["date"], "%Y-%m-%d")
            buy_price = pending_buy["price"]
            sell_price = trade["price"]
            roi = (sell_price - buy_price) / buy_price * 100.0 if buy_price else 0.0
            closed_trades.append({
                "symbol": pending_buy["symbol"],
                "buy_date": buy_date,
                "sell_date": sell_date,
                "buy_price": buy_price,
                "sell_price": sell_price,
                "roi": roi,
                "holding_days": (sell_date - buy_date).days,
            })
            pending_buy = None

    total_trades = len(closed_trades)
    wins = [t for t in closed_trades if t["roi"] > 0]
    losses = [t for t in closed_trades if t["roi"] < 0]
    win_rate = (len(wins) / total_trades * 100.0) if total_trades else 0.0
    avg_win = (sum(t["roi"] for t in wins) / len(wins)) if wins else 0.0
    avg_loss = (sum(t["roi"] for t in losses) / len(losses)) if losses else 0.0
    biggest_winner = max(wins, key=lambda t: t["roi"]) if wins else None
    biggest_loser = min(losses, key=lambda t: t["roi"]) if losses else None
    # how much a winning trade makes on average for every 1 a losing trade loses
    risk_reward = (avg_win / abs(avg_loss)) if wins and losses and avg_loss else None
    years_bt = max((end_dt - start_dt).days / 365.0, 1e-9)
    avg_trades_per_year = total_trades / years_bt

    metrics: dict[str, Any] = {
        "invested_capital": round(capital, 2),
        "final_capital": round(final_capital, 2),
        "total_return": round(total_return, 2),
        "gagr": round(cagr, 2),
        "max_drawdown": round(max_drawdown, 2),
        "total_trades": total_trades,
        "no_of_winners": len(wins),
        "no_of_losers": len(losses),
        "win_rate_percent": round(win_rate, 3),
        "avg_winners_roi_percent": round(avg_win, 3),
        "avg_losers_roi_percent": round(avg_loss, 3),
        "biggest_winner_roi_percent": round(biggest_winner["roi"], 3) if biggest_winner else 0.0,
        "biggest_winner_stock": biggest_winner["symbol"] if biggest_winner else None,
        "biggest_winner_holding_days": biggest_winner["holding_days"] if biggest_winner else 0,
        "biggest_winner_holding_start_date": biggest_winner["buy_date"].strftime("%Y-%m-%d") if biggest_winner else None,
        "biggest_winner_holding_end_date": biggest_winner["sell_date"].strftime("%Y-%m-%d") if biggest_winner else None,
        "biggest_winner_holding_buy_price": round(biggest_winner["buy_price"], 2) if biggest_winner else None,
        "biggest_winner_holding_sell_price": round(biggest_winner["sell_price"], 2) if biggest_winner else None,
        "biggest_loser_roi_percent": round(biggest_loser["roi"], 3) if biggest_loser else 0.0,
        "biggest_loser_stock": biggest_loser["symbol"] if biggest_loser else None,
        "biggest_loser_holding_days": biggest_loser["holding_days"] if biggest_loser else 0,
        "biggest_loser_holding_start_date": biggest_loser["buy_date"].strftime("%Y-%m-%d") if biggest_loser else None,
        "biggest_loser_holding_end_date": biggest_loser["sell_date"].strftime("%Y-%m-%d") if biggest_loser else None,
        "biggest_loser_holding_buy_price": round(biggest_loser["buy_price"], 2) if biggest_loser else None,
        "biggest_loser_holding_sell_price": round(biggest_loser["sell_price"], 2) if biggest_loser else None,
        "risk_reward": round(risk_reward, 3) if risk_reward is not None else None,
        "avg_trades_per_year": round(avg_trades_per_year, 2),
        "drawdown_start_date": dd_start_date,
        "drawdown_bottom_date": dd_bottom_date,
        "drawdown_recovery_date": dd_recovery_date,
        "drawdown_duration_days": dd_duration_days,
        "drawdown_start_portfolio": dd_start_portfolio,
        "drawdown_bottom_portfolio": dd_bottom_portfolio,
        "drawdown_drop_amount": dd_drop_amount,
        "drawdown_drop_percent": dd_drop_percent,
        "total_switches": total_switches,
        "final_holding": running_holding or "cash",
    }

    closed_trades_json = [
        {
            "symbol": t["symbol"],
            "buy_date": t["buy_date"].strftime("%Y-%m-%d"),
            "sell_date": t["sell_date"].strftime("%Y-%m-%d"),
            "buy_price": round(t["buy_price"], 2),
            "sell_price": round(t["sell_price"], 2),
            "roi": round(t["roi"], 3),
            "holding_days": t["holding_days"],
        }
        for t in closed_trades
    ]

    return {
        "status": "success",
        "metrics": metrics,
        "equity_curve_json": equity_curve_json,
        "daily_drawdown_json": daily_drawdown_json,
        "trade_history": trade_history,
        "closed_trades_json": closed_trades_json,
        "rebalance_dates": [d.strftime("%Y-%m-%d") for d in rebalance_dates],
        "ratio_checks": ratio_checks,
    }


def _xml_local_name(tag: str) -> str:
    return str(tag).split("}", 1)[-1]


def _sheet_rows_from_xml(file_bytes: bytes) -> dict[str, list[list[str]]]:
    root = ET.fromstring(file_bytes)
    sheet_map: dict[str, list[list[str]]] = {}

    for worksheet in root.iter():
        if _xml_local_name(worksheet.tag) != "Worksheet":
            continue
        sheet_name = (
            worksheet.attrib.get("{urn:schemas-microsoft-com:office:spreadsheet}Name")
            or worksheet.attrib.get("ss:Name")
            or worksheet.attrib.get("Name")
            or ""
        ).strip()
        if not sheet_name:
            continue

        table = next((child for child in worksheet if _xml_local_name(child.tag) == "Table"), None)
        if table is None:
            sheet_map[sheet_name] = []
            continue

        rows: list[list[str]] = []
        for row in table:
            if _xml_local_name(row.tag) != "Row":
                continue
            values: list[str] = []
            cursor = 1
            for cell in row:
                if _xml_local_name(cell.tag) != "Cell":
                    continue
                index_attr = (
                    cell.attrib.get("{urn:schemas-microsoft-com:office:spreadsheet}Index")
                    or cell.attrib.get("ss:Index")
                    or cell.attrib.get("Index")
                )
                target_index = int(index_attr) if str(index_attr or "").isdigit() else cursor
                while cursor < target_index:
                    values.append("")
                    cursor += 1
                data = next((child for child in cell if _xml_local_name(child.tag) == "Data"), None)
                values.append((data.text if data is not None and data.text is not None else "".join(cell.itertext())).strip())
                cursor += 1
            rows.append(values)
        sheet_map[sheet_name] = rows

    return sheet_map


def parse_single_file_inputs(file_bytes: bytes, file_name: str) -> dict[str, Any]:
    try:
        sheet_map = _sheet_rows_from_xml(file_bytes)
    except Exception as exc:
        raise ValueError(f"{file_name} could not be parsed.") from exc

    inputs_rows = sheet_map.get("Inputs", [])
    if not inputs_rows:
        raise ValueError(f"{file_name} is missing the Inputs sheet.")

    input_map: dict[str, str] = {
        str(row[0]).strip(): str(row[1]).strip() if len(row) > 1 else ""
        for row in inputs_rows
        if row and str(row[0]).strip()
    }

    def _int_input(key: str, default: int) -> int:
        try:
            return int(float(input_map.get(key, str(default)) or str(default)))
        except (ValueError, TypeError):
            return default

    def _float_input(key: str, default: float) -> float:
        try:
            return float(input_map.get(key, str(default)) or str(default))
        except (ValueError, TypeError):
            return default

    # Uses exact same keys/defaults as run_backtest_from_file_inputs → run_scanner_backtest
    return {
        "status": "success",
        "inputs": {
            "strategy_name": input_map.get("Strategy Name", ""),
            "starting_capital": _float_input("Starting Capital", 300000.0),
            "indexes": [p.strip() for p in input_map.get("Universe", "nifty_50").split(",") if p.strip()],
            "entry_rank": _int_input("No Of Stocks in Portfolio", 12),
            "exit_rank": _int_input("Exit Rank", 25),
            "stock_price_min": _float_input("Min Price", 0.0),
            "stock_price_max": _float_input("Max Price", 0.0),
            "rebalance_frequency": input_map.get("Rebalance Frequency", "monthly"),
            "rebalance_date": input_map.get("Rebalance Date", ""),
            "alternative_rebalance_day": input_map.get("Alternate Rebalance Day", "next_day"),
            "position_sizing": input_map.get("Position Sizing", "equal_weight"),
            "start_date": input_map.get("Start Date", ""),
            "end_date": input_map.get("End Date", ""),
            "regime_filter": input_map.get("Regime Filter", "supertrend_1_2_5"),
            "regime_filter_action": input_map.get("Regime Filter Action", "go_cash"),
            "regime_filter_indexes": input_map.get("Regime Filter Index", "nifty_500"),
            "uncorrelated_asset_type": input_map.get("Asset Type", "gold_bees"),
            "uncorrelated_asset_allocation": _int_input("Asset Alloc", 100),
            "formula": input_map.get("Formula", DEFAULT_FORMULA),
        },
    }


def _rows_to_objects(rows: list[list[str]]) -> list[dict[str, str]]:
    if not rows:
        return []
    headers = [str(header or "").strip() for header in rows[0]]
    records: list[dict[str, str]] = []
    for row in rows[1:]:
        if not any(str(cell or "").strip() for cell in row):
            continue
        records.append({
            header: str(row[index] if index < len(row) else "").strip()
            for index, header in enumerate(headers)
            if header
        })
    return records


def _parse_sheet_number(value: str) -> Any:
    text = str(value or "").strip().replace(",", "").replace("%", "")
    if not text:
        return ""
    try:
        number = float(text)
    except ValueError:
        return str(value or "").strip()
    return int(number) if number.is_integer() else round(number, 6)


def _metric_label_to_key(label: str) -> str:
    explicit = {
        "total trade": "total_trades",
        "no.of winners": "no_of_winners",
        "no.of losers": "no_of_losers",
        "win rate(%)": "win_rate_percent",
        "avg. winners roi(%)": "avg_winners_roi_percent",
        "avg. losers roi(%)": "avg_losers_roi_percent",
        "biggest winner roi(%)": "biggest_winner_roi_percent",
        "biggest loser roi(%)": "biggest_loser_roi_percent",
        "risk to reward": "risk_reward",
        "max. dd(%)": "max_drawdown",
        "cagr(%)": "gagr",
        "avg. trade per year": "avg_trades_per_year",
        "kurtosis(monthlyroi)": "kurtosis_monthly_roi",
        "kurtosis(traderoi)": "kurtosis_trade_roi",
        "std": "std",
        "calmar ratio": "calmar_ratio",
        "invested capital": "invested_capital",
        "current capital": "final_capital",
        "total return(%)": "total_return",
    }
    normalized = str(label or "").strip().lower()
    if normalized in explicit:
        return explicit[normalized]
    normalized = re.sub(r"[()%.]", "", normalized)
    normalized = re.sub(r"[^a-z0-9]+", "_", normalized).strip("_")
    return normalized


def parse_multi_strategy_reports(files: list[dict[str, Any]]) -> dict[str, Any]:
    started_at = time.perf_counter()
    reports: list[dict[str, Any]] = []

    for index, item in enumerate(files, start=1):
        file_bytes = item.get("content") or b""
        file_name = str(item.get("file_name") or f"strategy_{index}.xls")
        strategy_name = str(item.get("strategy_name") or f"Strategy {index}").strip() or f"Strategy {index}"
        if not file_bytes:
            raise ValueError(f"Upload file missing for {strategy_name}.")

        try:
            sheet_map = _sheet_rows_from_xml(file_bytes)
        except Exception as exc:
            raise ValueError(f"{file_name} could not be parsed.") from exc

        inputs_rows = sheet_map.get("Inputs", [])
        metrics_rows = sheet_map.get("Performance Metrics", [])
        monthly_breakup_rows = sheet_map.get("Monthly Breakup", [])
        local_daily_rows = sheet_map.get("Local Daily Report", [])
        weekly_rows = sheet_map.get("Weekly Json", [])
        monthly_final_rows = sheet_map.get("Monthly Final Json", [])
        yearly_rows = sheet_map.get("Yearly Final Json", [])
        daily_drawdown_rows = sheet_map.get("Daily Drawdown", [])

        if not inputs_rows or not metrics_rows or not local_daily_rows:
            raise ValueError(f"{file_name} is missing required report sheets.")

        input_map = {str(row[0]).strip(): str(row[1]).strip() if len(row) > 1 else "" for row in inputs_rows if row and str(row[0]).strip()}
        metrics: dict[str, Any] = {}
        for row in metrics_rows[1:]:
            label = str(row[0] if row else "").strip()
            if not label or label in {"Start Date", "End date"}:
                continue
            metrics[_metric_label_to_key(label)] = _parse_sheet_number(row[1] if len(row) > 1 else "")

        monthly_rows_payload: list[dict[str, Any]] = []
        for row in monthly_breakup_rows[1:]:
            if not any(str(cell or "").strip() for cell in row):
                continue
            values = []
            for cell in row[1:13]:
                text = str(cell or "").strip() or "-"
                numeric = _safe_float(str(text).replace("%", ""), default=np.nan)
                values.append({
                    "value": text,
                    "positive": None if text == "-" or np.isnan(numeric) else bool(numeric >= 0),
                })
            total_text = str(row[13] if len(row) > 13 else "-").strip() or "-"
            total_numeric = _safe_float(total_text.replace("%", ""), default=np.nan)
            monthly_rows_payload.append({
                "year": str(row[0] if row else "--").strip() or "--",
                "values": values,
                "total": total_text,
                "totalPositive": None if total_text == "-" or np.isnan(total_numeric) else bool(total_numeric >= 0),
            })

        reports.append({
            "id": f"parsed-{index}",
            "strategyName": strategy_name,
            "fileName": file_name,
            "form": {
                "strategy_name": input_map.get("Strategy Name", strategy_name),
                "starting_capital": input_map.get("Starting Capital", "300000"),
                "indexes": [part.strip() for part in input_map.get("Universe", "").split(",") if part.strip()],
                "entry_rank": input_map.get("No Of Stocks in Portfolio", "12"),
                "exit_rank": input_map.get("Exit Rank", "25"),
                "rebalance_frequency": input_map.get("Rebalance Frequency", "monthly"),
                "alternative_rebalance_day": input_map.get("Alternate Rebalance Day", "next_day"),
                "start_date": input_map.get("Start Date", ""),
                "end_date": input_map.get("End Date", ""),
                "regime_filter": input_map.get("Regime Filter", "supertrend_1_2_5"),
                "regime_filter_action": input_map.get("Regime Filter Action", "go_cash"),
                "regime_filter_indexes": input_map.get("Regime Filter Index", "nifty_500"),
                "uncorrelated_asset_type": input_map.get("Asset Type", "gold_bees"),
                "uncorrelated_asset_allocation": input_map.get("Asset Alloc", "100"),
                "position_sizing": input_map.get("Position Sizing", "equal_weight"),
                "formula": input_map.get("Formula", DEFAULT_FORMULA),
            },
            "metrics": metrics,
            "monthlyBreakupRows": monthly_rows_payload,
            "localDailyRows": [
                {
                    "date": row.get("Date", "--"),
                    "portfolio_value": _safe_float(row.get("Portfolio Value"), 0.0),
                    "daily_pnl": _safe_float(row.get("Daily PnL"), 0.0),
                    "daily_roi": _safe_float(row.get("Daily ROI"), 0.0),
                    "index_value": _safe_float(row.get("Index Value"), 0.0),
                    "index_daily_pnl": _safe_float(row.get("Index Daily PnL"), 0.0),
                }
                for row in _rows_to_objects(local_daily_rows)
            ],
            "weeklyRows": _rows_to_objects(weekly_rows),
            "monthlyFinalRows": _rows_to_objects(monthly_final_rows),
            "yearlyRows": _rows_to_objects(yearly_rows),
            "dailyDrawdownRows": [
                {
                    "date": row.get("date") or row.get("Date") or "",
                    "drawdown_pct": _safe_float(row.get("drawdown_pct"), 0.0),
                    "peak_value": _safe_float(row.get("peak_value"), 0.0),
                    "bottom_value": _safe_float(row.get("bottom_value"), 0.0),
                    "drawdown_rupee": _safe_float(row.get("drawdown_rupee"), 0.0),
                }
                for row in _rows_to_objects(daily_drawdown_rows)
            ],
        })

    combined_report = _build_combined_multi_strategy_report(reports) if len(reports) > 1 else None
    elapsed_ms = round((time.perf_counter() - started_at) * 1000, 2)
    return {
        "status": "success",
        "strategy_count": len(reports),
        "processing_ms": elapsed_ms,
        "reports": reports,
        "combined_report": combined_report,
    }


def _build_combined_multi_strategy_report(reports: list[dict[str, Any]]) -> dict[str, Any] | None:
    if len(reports) < 2:
        return None

    daily_maps: list[dict[str, dict[str, Any]]] = []
    for report in reports:
        rows = report.get("localDailyRows") or []
        daily_maps.append({str(row.get("date") or ""): row for row in rows if str(row.get("date") or "")})

    all_dates = sorted({date for rows in daily_maps for date in rows.keys()})
    if not all_dates:
        return None

    combined_daily: list[dict[str, Any]] = []
    prev_portfolio = 0.0
    prev_index = 0.0
    for index, date in enumerate(all_dates):
        portfolio_value = sum(_safe_float(rows.get(date, {}).get("portfolio_value"), 0.0) for rows in daily_maps)
        index_value = sum(_safe_float(rows.get(date, {}).get("index_value"), 0.0) for rows in daily_maps)
        daily_pnl = portfolio_value - (prev_portfolio if index > 0 else portfolio_value)
        index_daily_pnl = index_value - (prev_index if index > 0 else index_value)
        daily_roi = (daily_pnl / prev_portfolio) * 100 if index > 0 and prev_portfolio else 0.0
        combined_daily.append({
            "date": date,
            "portfolio_value": round(portfolio_value, 2),
            "daily_pnl": round(daily_pnl, 2),
            "daily_roi": round(daily_roi, 4),
            "index_value": round(index_value, 2),
            "index_daily_pnl": round(index_daily_pnl, 2),
        })
        prev_portfolio = portfolio_value
        prev_index = index_value

    combined_drawdown: list[dict[str, Any]] = []
    running_peak = 0.0
    max_drawdown = 0.0
    # track the single worst drawdown event
    _dd_start_date = ""
    _dd_start_portfolio = 0.0
    _dd_bottom_date = ""
    _dd_bottom_portfolio = 0.0
    _dd_recovery_date = ""
    _cur_dd_start_date = ""
    _cur_dd_start_portfolio = 0.0
    _in_drawdown = False
    for row in combined_daily:
        portfolio_value = _safe_float(row.get("portfolio_value"), 0.0)
        date_str = str(row.get("date", ""))
        if portfolio_value > running_peak:
            if _in_drawdown and not _dd_recovery_date:
                _dd_recovery_date = date_str
            running_peak = portfolio_value
            _in_drawdown = False
        drawdown_pct = ((portfolio_value - running_peak) / running_peak) * 100 if running_peak else 0.0
        if drawdown_pct < 0 and not _in_drawdown:
            _in_drawdown = True
            _cur_dd_start_date = date_str
            _cur_dd_start_portfolio = running_peak
        if drawdown_pct < max_drawdown:
            max_drawdown = drawdown_pct
            _dd_start_date = _cur_dd_start_date
            _dd_start_portfolio = _cur_dd_start_portfolio
            _dd_bottom_date = date_str
            _dd_bottom_portfolio = portfolio_value
            _dd_recovery_date = ""
        combined_drawdown.append({
            "date": date_str,
            "drawdown_pct": round(drawdown_pct, 4),
            "peak_value": round(running_peak, 2),
            "bottom_value": round(portfolio_value, 2),
            "drawdown_rupee": round(portfolio_value - running_peak, 2),
        })

    def _combine_period_rows(row_key: str, rows_key: str, start_key: str, end_key: str) -> list[dict[str, Any]]:
        bucket_map: dict[str, dict[str, Any]] = {}
        for report in reports:
            for row in report.get(rows_key) or []:
                bucket = str(row.get(row_key) or "").strip()
                if not bucket:
                    continue
                current = bucket_map.setdefault(bucket, {
                    row_key: bucket,
                    "start_date": row.get("start_date") or "",
                    "end_date": row.get("end_date") or "",
                    "portfolio_start_value": 0.0,
                    "portfolio_end_value": 0.0,
                    "portfolio_return": 0.0,
                    "pnl_rupee": 0.0,
                })
                current["start_date"] = min(
                    [value for value in [str(current.get("start_date") or ""), str(row.get("start_date") or "")] if value]
                ) if current.get("start_date") or row.get("start_date") else ""
                current["end_date"] = max(
                    [value for value in [str(current.get("end_date") or ""), str(row.get("end_date") or "")] if value]
                ) if current.get("end_date") or row.get("end_date") else ""
                current["portfolio_start_value"] += _safe_float(row.get(start_key), 0.0)
                current["portfolio_end_value"] += _safe_float(row.get(end_key), 0.0)
                current["portfolio_return"] += _safe_float(row.get("portfolio_return"), _safe_float(row.get("pnl_rupee"), 0.0))
                current["pnl_rupee"] += _safe_float(row.get("pnl_rupee"), _safe_float(row.get("portfolio_return"), 0.0))

        results: list[dict[str, Any]] = []
        for bucket in sorted(bucket_map.keys()):
            row = bucket_map[bucket]
            start_val = _safe_float(row.get("portfolio_start_value"), 0.0)
            end_val = _safe_float(row.get("portfolio_end_value"), 0.0)
            pnl = end_val - start_val if not row.get("pnl_rupee") else _safe_float(row.get("pnl_rupee"), 0.0)
            roi = (pnl / start_val) * 100 if start_val else 0.0
            results.append({
                row_key: bucket,
                "start_date": row.get("start_date") or "",
                "end_date": row.get("end_date") or "",
                "portfolio_start_value": round(start_val, 2),
                "portfolio_end_value": round(end_val, 2),
                "portfolio_return": round(pnl, 2),
                "pnl_rupee": round(pnl, 2),
                "portfolio_roi": round(roi, 3),
            })
        return results

    weekly_rows = _combine_period_rows("week", "weeklyRows", "portfolio_start_value", "portfolio_end_value")
    monthly_final_rows = _combine_period_rows("month", "monthlyFinalRows", "portfolio_start_value", "portfolio_end_value")
    yearly_rows = _combine_period_rows("year", "yearlyRows", "portfolio_start_value", "portfolio_end_value")

    # Build monthly breakup as simple average of each strategy's displayed monthly ROI %
    # Use monthlyBreakupRows (built from monthly_roi / Monthly_ROI_Pct) — same source as UI display
    monthly_breakup_rows: list[dict[str, Any]] = []
    strategy_monthly_roi_maps: list[dict[str, dict[int, float]]] = []
    for report in reports:
        yr_map: dict[str, dict[int, float]] = {}
        for row in (report.get("monthlyBreakupRows") or []):
            yr = str(row.get("year") or "")
            if not yr:
                continue
            for month_idx, cell in enumerate(row.get("values") or [], start=1):
                val_str = str(cell.get("value") or "").replace("%", "").strip()
                if not val_str or val_str == "-":
                    continue
                try:
                    yr_map.setdefault(yr, {})[month_idx] = float(val_str)
                except ValueError:
                    pass
        strategy_monthly_roi_maps.append(yr_map)

    all_years_set: set[str] = set()
    for yr_map in strategy_monthly_roi_maps:
        all_years_set.update(yr_map.keys())

    strategy_names = [str(r.get("strategyName") or f"Strategy {i + 1}") for i, r in enumerate(reports)]

    for year in sorted(all_years_set):
        values = []
        year_total = 0.0
        for month in range(1, 13):
            breakdown = [
                {"name": strategy_names[i], "value": f"{yr_map[year][month]:.2f}%", "positive": yr_map[year][month] >= 0}
                for i, yr_map in enumerate(strategy_monthly_roi_maps)
                if year in yr_map and month in yr_map[year]
            ]
            if not breakdown:
                values.append({"value": "-", "positive": None})
            else:
                month_rois = [float(b["value"].replace("%", "")) for b in breakdown]
                avg_roi = sum(month_rois) / len(month_rois)
                year_total += avg_roi
                values.append({"value": f"{avg_roi:.2f}%", "positive": avg_roi >= 0, "breakdown": breakdown})
        monthly_breakup_rows.append({
            "year": year,
            "values": values,
            "total": f"{year_total:.2f}%",
            "totalPositive": year_total >= 0,
        })

    invested_capital = sum(_safe_float(report.get("metrics", {}).get("invested_capital"), _safe_float(report.get("form", {}).get("starting_capital"), 0.0)) for report in reports)
    final_capital = _safe_float(combined_daily[-1]["portfolio_value"], 0.0)
    total_return = ((final_capital - invested_capital) / invested_capital) * 100 if invested_capital else 0.0
    no_of_winners = int(sum(_safe_float(report.get("metrics", {}).get("no_of_winners"), 0.0) for report in reports))
    no_of_losers = int(sum(_safe_float(report.get("metrics", {}).get("no_of_losers"), 0.0) for report in reports))
    total_trades = int(sum(_safe_float(report.get("metrics", {}).get("total_trades"), 0.0) for report in reports)) or (no_of_winners + no_of_losers)
    _winner_rois = [_safe_float(r.get("metrics", {}).get("avg_winners_roi_percent"), 0.0) for r in reports]
    avg_winners_roi_percent = sum(_winner_rois) / len(_winner_rois) if _winner_rois else 0.0

    _loser_rois = [_safe_float(r.get("metrics", {}).get("avg_losers_roi_percent"), 0.0) for r in reports]
    avg_losers_roi_percent = sum(_loser_rois) / len(_loser_rois) if _loser_rois else 0.0
    win_rate_percent = (no_of_winners / total_trades) * 100 if total_trades else 0.0
    _rr_values = [_safe_float(r.get("metrics", {}).get("risk_reward"), 0.0) for r in reports]
    risk_reward = sum(_rr_values) / len(_rr_values) if _rr_values else 0.0

    def _metric_avg(key: str) -> float | None:
        vals = [_safe_float(r.get("metrics", {}).get(key), None) for r in reports]
        vals = [v for v in vals if v is not None]
        return round(sum(vals) / len(vals), 4) if vals else None

    kurtosis_monthly_roi = _metric_avg("kurtosis_monthly_roi")
    kurtosis_trade_roi = _metric_avg("kurtosis_trade_roi")
    std = _metric_avg("std")

    _dd_duration_days = (
        (pd.to_datetime(_dd_bottom_date) - pd.to_datetime(_dd_start_date)).days
        if _dd_start_date and _dd_bottom_date else 0
    )

    start_date = pd.to_datetime(all_dates[0])
    end_date = pd.to_datetime(all_dates[-1])
    years_bt = max(1e-9, (end_date - start_date).days / 365)
    cagr = (((final_capital / invested_capital) ** (1 / years_bt)) - 1) * 100 if invested_capital and final_capital > 0 else 0.0
    avg_trades_per_year = total_trades / years_bt if years_bt else 0.0
    calmar_ratio = (cagr / abs(max_drawdown)) if max_drawdown else 0.0

    winner_source = max(reports, key=lambda report: _safe_float(report.get("metrics", {}).get("biggest_winner_roi_percent"), -1e9))
    loser_source = min(reports, key=lambda report: _safe_float(report.get("metrics", {}).get("biggest_loser_roi_percent"), 1e9))

    metrics = {
        "invested_capital": round(invested_capital, 2),
        "final_capital": round(final_capital, 2),
        "total_return": round(total_return, 2),
        "total_trades": total_trades,
        "no_of_winners": no_of_winners,
        "no_of_losers": no_of_losers,
        "win_rate_percent": round(win_rate_percent, 3),
        "avg_winners_roi_percent": round(avg_winners_roi_percent, 3),
        "avg_losers_roi_percent": round(avg_losers_roi_percent, 3),
        "biggest_winner_roi_percent": round(_safe_float(winner_source.get("metrics", {}).get("biggest_winner_roi_percent"), 0.0), 3),
        "biggest_winner_stock": winner_source.get("metrics", {}).get("biggest_winner_stock"),
        "biggest_winner_holding_days": int(_safe_float(winner_source.get("metrics", {}).get("biggest_winner_holding_days"), 0.0)),
        "biggest_winner_holding_start_date": winner_source.get("metrics", {}).get("biggest_winner_holding_start_date"),
        "biggest_winner_holding_end_date": winner_source.get("metrics", {}).get("biggest_winner_holding_end_date"),
        "biggest_winner_holding_buy_price": winner_source.get("metrics", {}).get("biggest_winner_holding_buy_price"),
        "biggest_winner_holding_sell_price": winner_source.get("metrics", {}).get("biggest_winner_holding_sell_price"),
        "biggest_loser_roi_percent": round(_safe_float(loser_source.get("metrics", {}).get("biggest_loser_roi_percent"), 0.0), 3),
        "biggest_loser_stock": loser_source.get("metrics", {}).get("biggest_loser_stock"),
        "biggest_loser_holding_days": int(_safe_float(loser_source.get("metrics", {}).get("biggest_loser_holding_days"), 0.0)),
        "biggest_loser_holding_start_date": loser_source.get("metrics", {}).get("biggest_loser_holding_start_date"),
        "biggest_loser_holding_end_date": loser_source.get("metrics", {}).get("biggest_loser_holding_end_date"),
        "biggest_loser_holding_buy_price": loser_source.get("metrics", {}).get("biggest_loser_holding_buy_price"),
        "biggest_loser_holding_sell_price": loser_source.get("metrics", {}).get("biggest_loser_holding_sell_price"),
        "risk_reward": round(risk_reward, 3),
        "max_drawdown": round(abs(max_drawdown), 3),
        "gagr": round(cagr, 3),
        "avg_trades_per_year": round(avg_trades_per_year, 2),
        "calmar_ratio": round(calmar_ratio, 3),
        "drawdown_start_date": _dd_start_date or None,
        "drawdown_start_portfolio": round(_dd_start_portfolio, 2) if _dd_start_portfolio else None,
        "drawdown_bottom_date": _dd_bottom_date or None,
        "drawdown_bottom_portfolio": round(_dd_bottom_portfolio, 2) if _dd_bottom_portfolio else None,
        "drawdown_drop_percent": round(abs(max_drawdown), 3) if max_drawdown else None,
        "drawdown_drop_amount": round(_dd_start_portfolio - _dd_bottom_portfolio, 2) if _dd_start_portfolio and _dd_bottom_portfolio else None,
        "drawdown_duration_days": _dd_duration_days or None,
        "drawdown_recovery_date": _dd_recovery_date or None,
        **({"kurtosis_monthly_roi": kurtosis_monthly_roi} if kurtosis_monthly_roi is not None else {}),
        **({"kurtosis_trade_roi": kurtosis_trade_roi} if kurtosis_trade_roi is not None else {}),
        **({"std": std} if std is not None else {}),
    }

    combined_form = {
        "strategy_name": "Combined Strategy",
        "starting_capital": str(round(invested_capital, 2)),
        "indexes": [report.get("strategyName") or report.get("form", {}).get("strategy_name") for report in reports],
        "entry_rank": "",
        "exit_rank": "",
        "rebalance_frequency": "combined",
        "alternative_rebalance_day": "",
        "start_date": str(all_dates[0]),
        "end_date": str(all_dates[-1]),
        "regime_filter": "",
        "regime_filter_action": "",
        "regime_filter_indexes": "",
        "uncorrelated_asset_type": "",
        "uncorrelated_asset_allocation": "",
        "position_sizing": "",
        "formula": "",
    }

    # Build combined equity_curve_json by summing portfolio values across strategies.
    # Each strategy's equity_curve_json has {date, portfolio, index} — sum portfolio,
    # use index from first strategy that has a value (index values should be consistent).
    equity_maps: list[dict[str, dict[str, Any]]] = []
    for report in reports:
        curve = report.get("equity_curve_json") or []
        em: dict[str, dict[str, Any]] = {str(pt.get("date") or ""): pt for pt in curve if str(pt.get("date") or "")}
        equity_maps.append(em)

    combined_equity_curve: list[dict[str, Any]] = []
    all_equity_dates = sorted({d for em in equity_maps for d in em.keys()})
    for d in all_equity_dates:
        portfolio_sum = 0.0
        index_val = 0.0
        for em in equity_maps:
            pt = em.get(d)
            if pt:
                portfolio_sum += float(pt.get("portfolio") or 0)
                if not index_val:
                    index_val = float(pt.get("index") or 0)
        combined_equity_curve.append({
            "date": d,
            "portfolio": round(portfolio_sum, 2),
            "index": round(index_val, 2),
        })

    # Build combined monthly_roi using the same month set as individual reports.
    # monthly_roi items have: {month, Monthly_ROI_Pct, MonthPnL, Capital_Base, CumBeforeMonth}
    # We use Capital_Base (start value) and MonthPnL (pnl) directly — NOT monthlyFinalRows —
    # because monthlyFinalRows uses calendar-month periods while monthly_roi uses rebalancing periods.
    roi_maps: list[dict[str, dict[str, Any]]] = []
    for report in reports:
        rm: dict[str, dict[str, Any]] = {}
        for item in (report.get("monthly_roi") or []):
            month_key = str(item.get("month") or "").strip()
            if month_key:
                rm[month_key] = item
        roi_maps.append(rm)

    all_roi_months = sorted({m for rm in roi_maps for m in rm.keys()})
    combined_monthly_roi: list[dict[str, Any]] = []
    for month in all_roi_months:
        total_start_val = 0.0
        total_pnl = 0.0
        present_items: list[dict[str, Any]] = []

        for i in range(len(reports)):
            roi_item = roi_maps[i].get(month)
            if roi_item is None:
                continue
            present_items.append(roi_item)
            capital_base = _safe_float(roi_item.get("Capital_Base"), 0.0)
            month_pnl = _safe_float(roi_item.get("MonthPnL"), 0.0)
            total_start_val += capital_base
            total_pnl += month_pnl

        if not present_items:
            continue

        total_end_val = total_start_val + total_pnl
        combined_roi = (total_pnl / total_start_val * 100) if total_start_val else 0.0
        cum_before = sum(_safe_float(item.get("CumBeforeMonth"), 0.0) for item in present_items)

        entry: dict[str, Any] = {
            "month": month,
            "Monthly_ROI_Pct": round(combined_roi, 4),
            "MonthPnL": round(total_pnl, 2),
            "CumBeforeMonth": round(cum_before, 2),
            "Capital_Base": round(total_start_val, 2),
        }
        if total_start_val:
            entry["Start_Value"] = round(total_start_val, 2)
            entry["End_Value"] = round(total_end_val, 2)
        combined_monthly_roi.append(entry)

    return {
        "id": "combined-report",
        "strategyName": "Combined Strategy",
        "fileName": ", ".join(str(report.get("fileName") or "") for report in reports),
        "form": combined_form,
        "metrics": metrics,
        "monthlyBreakupRows": monthly_breakup_rows,
        "localDailyRows": combined_daily,
        "weeklyRows": weekly_rows,
        "monthlyFinalRows": monthly_final_rows,
        "yearlyRows": yearly_rows,
        "dailyDrawdownRows": combined_drawdown,
        "monthly_roi": [],
        "equity_curve_json": combined_equity_curve,
    }


def _build_monthly_breakup_from_monthly_roi(monthly_roi: list[dict[str, Any]]) -> list[dict[str, Any]]:
    year_months: dict[str, dict[int, float]] = {}
    for item in monthly_roi:
        month_str = str(item.get("month", ""))
        if len(month_str) < 7:
            continue
        year = month_str[:4]
        try:
            month = int(month_str[5:7])
        except (ValueError, IndexError):
            continue
        roi = float(item.get("Monthly_ROI_Pct", 0) or 0)
        year_months.setdefault(year, {})[month] = roi

    rows: list[dict[str, Any]] = []
    for year in sorted(year_months.keys()):
        months = year_months[year]
        values: list[dict[str, Any]] = []
        year_total = 0.0
        has_any = False
        for m in range(1, 13):
            if m in months:
                roi = months[m]
                year_total += roi
                has_any = True
                values.append({"value": f"{roi:.2f}%", "positive": roi >= 0})
            else:
                values.append({"value": "-", "positive": None})
        total_str = f"{year_total:.2f}%" if has_any else "-"
        rows.append({
            "year": year,
            "values": values,
            "total": total_str,
            "totalPositive": None if not has_any else year_total >= 0,
        })
    return rows


def _backtest_result_to_report(
    result: dict[str, Any],
    payload: dict[str, Any],
    strategy_name: str,
    report_id: str,
    file_name: str = "",
) -> dict[str, Any]:
    """Map run_scanner_backtest() result → ParsedStrategyReport dict (shared by rerun and multi-payload paths)."""
    import numpy as np
    import pandas as pd

    backtest_metrics: dict[str, Any] = dict(result.get("metrics") or {})
    daily_json: list[dict[str, Any]] = list(result.get("daily_json") or [])
    weekly_json: list[dict[str, Any]] = list(result.get("weekly_json") or [])
    monthly_final_json: list[dict[str, Any]] = list(result.get("monthly_final_json") or [])
    yearly_final_json: list[dict[str, Any]] = list(result.get("yearly_final_json") or [])
    daily_drawdown_json: list[dict[str, Any]] = list(result.get("daily_drawdown_json") or [])
    monthly_roi: list[dict[str, Any]] = list(result.get("monthly_roi") or [])
    equity_curve_json: list[dict[str, Any]] = list(result.get("equity_curve_json") or [])
    trade_history: list[dict[str, Any]] = list(result.get("trade_history") or [])
    closed_trades_json: list[dict[str, Any]] = list(result.get("closed_trades_json") or [])
    monthly_closed_json: list[dict[str, Any]] = list(result.get("monthly_closed_json") or [])
    monthly_equity_json: list[dict[str, Any]] = list(result.get("monthly_equity_json") or [])

    date_to_index: dict[str, float] = {}
    try:
        from scanner.backtest_engine import load_index_daily as _load_idx
        start_dt = datetime.strptime(str(payload["start_date"]), "%Y-%m-%d")
        end_dt = datetime.strptime(str(payload["end_date"]), "%Y-%m-%d")
        df_idx = _load_idx(str(payload.get("regime_filter_indexes", "nifty_500")), start_dt, end_dt)
        if "i_close_price" in df_idx.columns:
            _col: str | None = "i_close_price"
        elif "ch_closing_price" in df_idx.columns:
            _col = "ch_closing_price"
        else:
            _numeric_cols = df_idx.select_dtypes(include=[np.number]).columns
            _col = str(_numeric_cols[0]) if len(_numeric_cols) else None
        if _col and not df_idx.empty:
            date_to_index = {
                str(pd.Timestamp(d).date()): round(float(p), 2)
                for d, p in zip(df_idx.index, df_idx[_col])
            }
    except Exception:
        pass

    local_daily_rows: list[dict[str, Any]] = []
    prev_idx_val = 0.0
    for row in daily_json:
        date_str = str(row.get("date", ""))
        portfolio_value = float(row.get("portfolio_end_value", 0) or 0)
        daily_pnl = float(row.get("pnl_rupee", 0) or 0)
        daily_roi = float(row.get("portfolio_roi", 0) or 0)
        idx_val = date_to_index.get(date_str, prev_idx_val)
        idx_daily_pnl = round(idx_val - prev_idx_val, 2) if prev_idx_val and idx_val else 0.0
        local_daily_rows.append({
            "date": date_str,
            "portfolio_value": portfolio_value,
            "daily_pnl": round(daily_pnl, 2),
            "daily_roi": round(daily_roi, 4),
            "index_value": idx_val,
            "index_daily_pnl": idx_daily_pnl,
        })
        if idx_val:
            prev_idx_val = idx_val

    form: dict[str, Any] = {
        "strategy_name": str(payload.get("strategy_name", strategy_name)),
        "starting_capital": str(int(float(payload.get("starting_capital", 300000)))),
        "indexes": list(payload.get("indexes", [])),
        "entry_rank": str(payload.get("entry_rank", "")),
        "exit_rank": str(payload.get("exit_rank", "")),
        "rebalance_frequency": str(payload.get("rebalance_frequency", "")),
        "rebalance_date": str(payload.get("rebalance_date", "")),
        "alternative_rebalance_day": str(payload.get("alternative_rebalance_day", "")),
        "start_date": str(payload.get("start_date", "")),
        "end_date": str(payload.get("end_date", "")),
        "regime_filter": str(payload.get("regime_filter", "")),
        "regime_indicator": str(payload.get("regime_indicator") or "supertrend"),
        "regime_timeframe": str(payload.get("regime_timeframe") or "weekly"),
        "regime_params": payload.get("regime_params") or {},
        "charges_status": bool(payload.get("charges_status")),
        "gold_at_start": bool(payload.get("gold_at_start", False)),
        "brokerage_per_order": str(payload.get("brokerage_per_order", 0)),
        "slippage_percent": str(payload.get("slippage_percent", 0)),
        "regime_filter_action": str(payload.get("regime_filter_action", "")),
        "regime_filter_indexes": str(payload.get("regime_filter_indexes", "")),
        "uncorrelated_asset_type": str(payload.get("uncorrelated_asset_type", "")),
        "uncorrelated_asset_allocation": str(payload.get("uncorrelated_asset_allocation", "")),
        "position_sizing": str(payload.get("position_sizing", "")),
        "formula": str(payload.get("formula", "")),
        "stock_price_min": str(payload.get("stock_price_min", payload.get("min_price", 0) or 0)),
        "stock_price_max": str(payload.get("stock_price_max", payload.get("max_price", 0) or 0)),
    }

    return {
        "id": report_id,
        "strategyName": strategy_name,
        "fileName": file_name,
        "form": form,
        "metrics": backtest_metrics,
        "monthlyBreakupRows": _build_monthly_breakup_from_monthly_roi(monthly_roi),
        "localDailyRows": local_daily_rows,
        "weeklyRows": weekly_json,
        "monthlyFinalRows": monthly_final_json,
        "yearlyRows": yearly_final_json,
        "dailyDrawdownRows": [
            {
                "date": str(r.get("date", "")),
                "drawdown_pct": float(r.get("drawdown_pct", 0) or 0),
                "peak_value": float(r.get("peak_value", 0) or 0),
                "bottom_value": float(r.get("portfolio_value", r.get("bottom_value", 0)) or 0),
                "drawdown_rupee": float(r.get("drawdown_rupee", 0) or 0),
            }
            for r in daily_drawdown_json
        ],
        "equity_curve_json": equity_curve_json,
        "monthly_roi": monthly_roi,
        "trade_history": trade_history,
        "closed_trades_json": closed_trades_json,
        "monthly_closed_json": monthly_closed_json,
        "monthly_equity_json": monthly_equity_json,
        "daily_json": daily_json,
    }


def run_multi_backtest_from_payloads(strategies: list[dict[str, Any]]) -> dict[str, Any]:
    """Run run_scanner_backtest for each strategy payload — same path as /run_backtest but batched."""
    started_at = time.perf_counter()
    reports: list[dict[str, Any]] = []

    for index, item in enumerate(strategies, start=1):
        payload = dict(item)
        strategy_name = str(payload.pop("_strategy_name", payload.get("strategy_name", f"Strategy {index}"))).strip() or f"Strategy {index}"
        # align min/max price field names for run_scanner_backtest (0 = no filter → None)
        if payload.get("min_price") is None and payload.get("stock_price_min"):
            payload["min_price"] = payload["stock_price_min"]
        if payload.get("max_price") is None and payload.get("stock_price_max"):
            payload["max_price"] = payload["stock_price_max"]

        result = run_scanner_backtest(payload)
        reports.append(_backtest_result_to_report(
            result=result,
            payload=payload,
            strategy_name=strategy_name,
            report_id=f"multi-{index}",
        ))

    combined_report = _build_combined_multi_strategy_report(reports) if len(reports) > 1 else None
    elapsed_ms = round((time.perf_counter() - started_at) * 1000, 2)

    return {
        "status": "success",
        "strategy_count": len(reports),
        "processing_ms": elapsed_ms,
        "reports": reports,
        "combined_report": combined_report,
    }


def run_backtest_from_file_inputs(files: list[dict[str, Any]]) -> dict[str, Any]:
    started_at = time.perf_counter()
    reports: list[dict[str, Any]] = []

    for file_index, item in enumerate(files, start=1):
        file_bytes = item.get("content") or b""
        file_name = str(item.get("file_name") or f"strategy_{file_index}.xls")
        strategy_name = str(item.get("strategy_name") or f"Strategy {file_index}").strip() or f"Strategy {file_index}"

        if not file_bytes:
            raise ValueError(f"Upload file missing for {strategy_name}.")

        try:
            sheet_map = _sheet_rows_from_xml(file_bytes)
        except Exception as exc:
            raise ValueError(f"{file_name} could not be parsed as XML.") from exc

        inputs_rows = sheet_map.get("Inputs", [])
        if not inputs_rows:
            raise ValueError(f"{file_name} is missing the Inputs sheet.")

        input_map: dict[str, str] = {
            str(row[0]).strip(): str(row[1]).strip() if len(row) > 1 else ""
            for row in inputs_rows
            if row and str(row[0]).strip()
        }

        def _int_input(key: str, default: int) -> int:
            try:
                return int(float(input_map.get(key, str(default)) or str(default)))
            except (ValueError, TypeError):
                return default

        def _float_input(key: str, default: float) -> float:
            try:
                return float(input_map.get(key, str(default)) or str(default))
            except (ValueError, TypeError):
                return default

        payload: dict[str, Any] = {
            "strategy_name": input_map.get("Strategy Name", strategy_name),
            "starting_capital": _float_input("Starting Capital", 300000.0),
            "indexes": [p.strip() for p in input_map.get("Universe", "nifty_50").split(",") if p.strip()],
            "entry_rank": _int_input("No Of Stocks in Portfolio", 12),
            "exit_rank": _int_input("Exit Rank", 25),
            "min_price": _float_input("Min Price", 0.0) or None,
            "max_price": _float_input("Max Price", 0.0) or None,
            "rebalance_frequency": input_map.get("Rebalance Frequency", "monthly"),
            "rebalance_date": _int_input("Rebalance Date", 10),
            "alternative_rebalance_day": input_map.get("Alternate Rebalance Day", "next_day"),
            "start_date": input_map.get("Start Date", "2019-01-01"),
            "end_date": input_map.get("End Date", "2026-01-01"),
            "regime_filter": input_map.get("Regime Filter", "supertrend_1_2_5"),
            "regime_filter_action": input_map.get("Regime Filter Action", "go_cash"),
            "regime_filter_indexes": input_map.get("Regime Filter Index", "nifty_500"),
            "uncorrelated_asset_type": input_map.get("Asset Type", "gold_bees"),
            "uncorrelated_asset_allocation": _int_input("Asset Alloc", 100),
            "position_sizing": input_map.get("Position Sizing", "equal_weight"),
            "formula": input_map.get("Formula", DEFAULT_FORMULA),
            "regime_filter_status": True,
            "uncorrelated_asset_status": True,
        }

        result = run_scanner_backtest(payload)
        reports.append(_backtest_result_to_report(
            result=result,
            payload=payload,
            strategy_name=strategy_name,
            report_id=f"backtest-{file_index}",
            file_name=file_name,
        ))

    combined_report = _build_combined_multi_strategy_report(reports) if len(reports) > 1 else None
    elapsed_ms = round((time.perf_counter() - started_at) * 1000, 2)

    return {
        "status": "success",
        "strategy_count": len(reports),
        "processing_ms": elapsed_ms,
        "reports": reports,
        "combined_report": combined_report,
    }


def _fill_missing_fields(doc: dict[str, Any]) -> list[dict[str, Any]]:
    """Update pipeline: insert the doc if the (symbol, date) row is new; on an
    existing row only fill fields that are absent/null (e.g. ch_volume), never
    overwrite a value already there (bhavcopy's official prev close etc.)."""
    return [{"$set": {k: {"$ifNull": [f"${k}", {"$literal": v}]} for k, v in doc.items()}}]


def import_angelone_history(start_date: str, end_date: str, progress_print=print) -> dict[str, Any]:
    """Bulk backfill from Angel One: stocks from the angelone.in web chart API
    (by scanner_stocks_list.angelone_symbol_id), indexes/BEES from SmartAPI.

    Unlike the broker branch of sync_scanner_historical_data — which skips any
    symbol that already has *some* rows in the range — this upserts every
    (symbol, date), so a long range fills gaps and never creates duplicates.
    Existing rows keep every value they already have; only null/missing fields are filled.
    """
    from pymongo import UpdateOne

    from_dt = _parse_ymd_date(start_date, field_name="start_date")
    to_dt = _parse_ymd_date(end_date, field_name="end_date")
    if from_dt > to_dt:
        raise ValueError("start_date cannot be after end_date.")

    db = MongoData()._db
    holidays = _load_market_holiday_dates()
    target_dates: set[str] = set()
    day = from_dt
    while day <= to_dt:
        ds = day.strftime("%Y-%m-%d")
        if day.weekday() < 5 and ds not in holidays:
            target_dates.add(ds)
        day += timedelta(days=1)
    fetch_from = from_dt - timedelta(days=HISTORICAL_LOOKBACK_BUFFER_DAYS)  # for previous close

    stock_coll = db[HISTORY_COLLECTION]
    index_coll = db[INDEX_HISTORY_COLLECTION]
    stocks = list(db[STOCKS_COLLECTION].find(
        {"angelone_symbol_id": {"$exists": True, "$ne": ""}},
        {"_id": 0, "symbol": 1, "tradingsymbol": 1, "kite_token": 1, "token": 1, "instrument_token": 1,
         "exchange_token": 1, "angelone_symbol_id": 1},
    ))
    progress_print(f"📅 {start_date} → {end_date}: {len(target_dates)} trading days, {len(stocks)} stocks")

    stock_inserted = stock_updated = 0
    failed: list[dict[str, str]] = []
    corporate_action_skips: list[dict[str, Any]] = []
    for n, row in enumerate(stocks, 1):
        symbol, kite_token = _resolve_stock_kite_token(row)
        try:
            candles: list[dict[str, Any]] = []
            chunk_from = fetch_from
            while chunk_from <= to_dt:
                chunk_to = min(chunk_from + timedelta(days=400), to_dt)
                candles.extend(_angelone.fetch_angelone_web_daily_candles(row["angelone_symbol_id"], chunk_from, chunk_to))
                chunk_from = chunk_to + timedelta(days=1)
        except ValueError:
            raise  # token expired — every later call would fail too
        except Exception as exc:
            failed.append({"symbol": symbol, "reason": str(exc)[:200]})
            progress_print(f"[{n}/{len(stocks)}] ⚠️ {symbol}: {exc}")
            continue
        seen: set[str] = set()
        candles = [c for c in candles if not (c["date"] in seen or seen.add(c["date"]))]  # chunk-edge dupes
        docs = _transform_scanner_stock_candles(symbol, kite_token, candles, target_dates)
        # Angel's chart bars are split/bonus-adjusted; stored rows are actual
        # (bhavcopy) prices. Where they disagree a corporate action happened
        # later, so Angel's bars up to that date are on a different price
        # scale — don't drop them into gaps between unadjusted rows.
        ohlc = ("ch_opening_price", "ch_high_price", "ch_low_price", "ch_closing_price")
        stored = {
            r["ch_timestamp"]: r
            for r in stock_coll.find(
                {"h_symbol": symbol, "ch_timestamp": {"$gte": start_date, "$lte": end_date}},
                {"_id": 0, "ch_timestamp": 1, **{f: 1 for f in ohlc}},
            )
        }

        def _differs(doc: dict[str, Any]) -> bool:
            row_ = stored[doc["ch_timestamp"]]
            return any(
                abs(_safe_float(doc[f]) - _safe_float(row_.get(f))) > max(0.05, 0.001 * abs(_safe_float(row_.get(f))))
                for f in ohlc if row_.get(f) is not None
            )

        adjusted_upto = max(
            (d["ch_timestamp"] for d in docs if d["ch_timestamp"] in stored and _differs(d)),
            default="",
        )
        if adjusted_upto:
            dropped = sum(1 for d in docs if d["ch_timestamp"] <= adjusted_upto and d["ch_timestamp"] not in stored)
            docs = [d for d in docs if d["ch_timestamp"] > adjusted_upto]
            corporate_action_skips.append({"symbol": symbol, "adjusted_upto": adjusted_upto, "gap_days_skipped": dropped})
            progress_print(f"[{n}/{len(stocks)}] ℹ️ {symbol}: Angel prices adjusted up to {adjusted_upto} — only newer days used")
        for doc in docs:
            doc["angelone_symbol_id"] = row["angelone_symbol_id"]
        if docs:
            res = stock_coll.bulk_write([
                UpdateOne({"h_symbol": symbol, "ch_timestamp": d["ch_timestamp"]},
                          _fill_missing_fields(d), upsert=True)
                for d in docs
            ], ordered=False)
            stock_inserted += res.upserted_count
            stock_updated += res.modified_count
        if n % 50 == 0:
            progress_print(f"[{n}/{len(stocks)}] stocks — inserted {stock_inserted}, updated {stock_updated}, failed {len(failed)}")

    index_inserted = index_updated = 0
    index_rows = _load_scanner_index_master(db, {})
    angel = _angelone.build_angelone_client(db)
    for key, irow in sorted(index_rows.items()):
        exchange, token = irow.get("angelone_exchange") or "", irow.get("angelone_token") or ""
        if not token or not exchange:
            exchange, token = _angelone.resolve_index_instrument(irow)
        if not token:
            failed.append({"symbol": key, "reason": "no_angelone_index_token"})
            continue
        try:
            candles = _angelone.fetch_angelone_daily_candles(angel, exchange, token, fetch_from, to_dt)
        except Exception as exc:
            failed.append({"symbol": key, "reason": str(exc)[:200]})
            progress_print(f"⚠️ index {key}: {exc}")
            continue
        docs = _transform_scanner_index_candles(irow["normalized_symbol"], str(irow["raw_symbol"]), candles, target_dates)
        if docs:
            res = index_coll.bulk_write([
                UpdateOne({"i_symbol": d["i_symbol"], "ih_timestamp": d["ih_timestamp"]},
                          _fill_missing_fields(d), upsert=True)
                for d in docs
            ], ordered=False)
            index_inserted += res.upserted_count
            index_updated += res.modified_count
    progress_print(f"📉 indexes — inserted {index_inserted}, updated {index_updated}")

    return {
        "status": "success",
        "start_date": start_date,
        "end_date": end_date,
        "trading_days": len(target_dates),
        "stocks": len(stocks),
        "stock_records_inserted": stock_inserted,
        "stock_records_updated": stock_updated,
        "index_records_inserted": index_inserted,
        "index_records_updated": index_updated,
        "corporate_action_skips": corporate_action_skips,
        "failed": failed,
    }



def sync_sensex_from_angelone(start_date: str, end_date: str) -> dict[str, Any]:
    """SENSEX is a BSE index, so NSE's index bhavcopy never has it; fill its daily rows
    from Angel One SmartAPI (only missing (symbol, date) rows are inserted)."""
    from pymongo import UpdateOne

    db = MongoData()._db
    coll = db[INDEX_HISTORY_COLLECTION]
    from_dt = _parse_ymd_date(start_date, field_name="start_date") - timedelta(days=10)
    to_dt = _parse_ymd_date(end_date, field_name="end_date")
    smart = _angelone.build_angelone_client(db)
    candles = _angelone.fetch_angelone_daily_candles(smart, "BSE", "99919000", from_dt, to_dt)
    ops = []
    prev_close = None
    for c in sorted(candles, key=lambda x: x["date"]):
        close = float(c["close"])
        if c["date"] >= start_date:
            if prev_close is None:
                prev_row = coll.find_one({"i_symbol": "sensex", "ih_timestamp": {"$lt": c["date"]}}, sort=[("ih_timestamp", -1)])
                prev_close = float(prev_row["i_close_price"]) if prev_row else close
            ops.append(UpdateOne({"i_symbol": "sensex", "ih_timestamp": c["date"]}, {"$setOnInsert": {
                "i_symbol": "sensex", "index_symbol": "SENSEX", "ih_timestamp": c["date"],
                "i_open_price": float(c["open"]), "i_high_price": float(c["high"]), "i_low_price": float(c["low"]),
                "i_close_price": close, "i_volume": int(c.get("volume") or 0), "i_previous_close": prev_close,
                "i_ch": round((close - prev_close) / prev_close * 100, 2) if prev_close else 0.0, "is_bees": False,
            }}, upsert=True))
        prev_close = close
    inserted = coll.bulk_write(ops, ordered=False).upserted_count if ops else 0
    return {"status": "success", "inserted": inserted, "days": len(ops)}


def _daily_equity_with_benchmark(eq_df, benchmark_index: str, start_dt, end_dt) -> list[dict[str, Any]]:
    """One row per trading day from the engine's equity series: {date, portfolio, index}, where
    index is benchmark_index's close on that day (last close on or before it)."""
    if eq_df is None or len(eq_df) == 0 or "date" not in eq_df or "value" not in eq_df:
        return []
    rows = []
    for d, v in zip(pd.to_datetime(eq_df["date"], errors="coerce"), eq_df["value"]):
        if pd.isna(d) or v is None or pd.isna(v):
            continue
        rows.append({"date": d.strftime("%Y-%m-%d"), "portfolio": round(float(v), 2)})
    return _rebase_benchmark_series(rows, benchmark_index, start_dt, end_dt)


def _rebase_benchmark_series(rows: list[dict[str, Any]], benchmark_index: str, start_dt, end_dt) -> list[dict[str, Any]]:
    """Replace each row's "index" value with benchmark_index's close on that date (last close on
    or before it). Rows keep their other fields; an unknown index leaves the rows unchanged."""
    if not rows:
        return rows
    from scanner.backtest_engine import load_index_daily
    df_b = load_index_daily(benchmark_index, start_dt - timedelta(days=15), end_dt)
    if df_b is None or df_b.empty:
        print(f"[benchmark] no data for {benchmark_index}; keeping the regime index as benchmark")
        return rows
    closes = df_b["i_close_price"].astype(float).sort_index()
    out = []
    for row in rows:
        ts = pd.to_datetime(row.get("date"), errors="coerce")
        new = dict(row)
        if not pd.isna(ts):
            prior = closes.loc[:ts.normalize()]
            if not prior.empty:
                new["index"] = round(float(prior.iloc[-1]), 2)
        out.append(new)
    return out

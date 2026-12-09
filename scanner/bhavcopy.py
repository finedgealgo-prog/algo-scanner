"""
NSE end-of-day bhavcopy fetcher — the broker-free source for daily stock and
index OHLC (no login, token, TOTP, static IP or paid data plan). Used by
sync_scanner_historical_data's source="bhavcopy" path and the daily
_auto_daily_bhavcopy_sync loop in api.py.

Two files per trading day, both on nsearchives.nseindia.com:
  - CM (equity) bhavcopy: every NSE-listed security incl. ETFs (GOLDBEES,
    NIFTYBEES, ...). UDiFF format from 2024-07-08 onward; the legacy
    cmDDMMMYYYYbhav.csv.zip format covers earlier dates.
  - ind_close_all_DDMMYYYY.csv: every NSE index (Nifty 50, Nifty Bank,
    India VIX, ...). Same format throughout. BSE indices (SENSEX) aren't in it.

NSE publishes both ~18:00-19:00 IST; until then (and on holidays) the URLs
404, which is reported as None rather than raised.
"""
from __future__ import annotations

import csv
import io
import time
import zipfile
from datetime import date
from typing import Any

import requests

_HEADERS = {
    "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Safari/537.36",
    "Accept": "*/*",
    "Referer": "https://www.nseindia.com/",
}
_ARCHIVE = "https://nsearchives.nseindia.com/content"
_REQUEST_GAP_SECONDS = 0.5
# Legacy archive paths use English month abbreviations; spelled out so the
# URL doesn't depend on the process locale the way strftime("%b") does.
_MONTHS = ("JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC")

# When a symbol has rows in several series, EQ wins; the rest cover stocks
# moved to trade-to-trade / SME segments.
SERIES_PRIORITY = ("EQ", "BE", "BZ", "SM", "ST")

_session = requests.Session()
_session.headers.update(_HEADERS)
_last_request_at = 0.0


def _get(url: str) -> bytes | None:
    global _last_request_at
    wait = _REQUEST_GAP_SECONDS - (time.monotonic() - _last_request_at)
    if wait > 0:
        time.sleep(wait)
    _last_request_at = time.monotonic()
    resp = _session.get(url, timeout=30)
    if resp.status_code == 404:
        return None
    resp.raise_for_status()
    return resp.content


def _num(value: Any) -> float:
    try:
        return float(str(value).strip().replace(",", ""))
    except (TypeError, ValueError):
        return 0.0


def _unzip_csv(content: bytes) -> list[dict[str, str]]:
    with zipfile.ZipFile(io.BytesIO(content)) as zf:
        with zf.open(zf.namelist()[0]) as fh:
            return list(csv.DictReader(io.TextIOWrapper(fh, encoding="utf-8-sig")))


def fetch_cm_bhavcopy(day: date) -> dict[str, dict[str, Any]] | None:
    """{TICKER: candle} for one trading day, or None if NSE has no file for it.

    candle = {series, open, high, low, close, prev_close, volume, isin}; one
    row per ticker, picked by SERIES_PRIORITY.
    """
    content = _get(f"{_ARCHIVE}/cm/BhavCopy_NSE_CM_0_0_0_{day:%Y%m%d}_F_0000.csv.zip")
    if content is not None and content[:2] == b"PK":
        rows = [
            {
                "symbol": r.get("TckrSymb", ""), "series": r.get("SctySrs", ""),
                "open": r.get("OpnPric"), "high": r.get("HghPric"), "low": r.get("LwPric"),
                "close": r.get("ClsPric"), "prev_close": r.get("PrvsClsgPric"),
                "volume": r.get("TtlTradgVol"), "isin": r.get("ISIN", ""),
            }
            for r in _unzip_csv(content)
        ]
    else:
        mon = _MONTHS[day.month - 1]
        content = _get(f"{_ARCHIVE}/historical/EQUITIES/{day:%Y}/{mon}/cm{day:%d}{mon}{day:%Y}bhav.csv.zip")
        if content is None or content[:2] != b"PK":
            return None
        rows = [
            {
                "symbol": r.get("SYMBOL", ""), "series": r.get("SERIES", ""),
                "open": r.get("OPEN"), "high": r.get("HIGH"), "low": r.get("LOW"),
                "close": r.get("CLOSE"), "prev_close": r.get("PREVCLOSE"),
                "volume": r.get("TOTTRDQTY"), "isin": r.get("ISIN", ""),
            }
            for r in _unzip_csv(content)
        ]

    out: dict[str, dict[str, Any]] = {}
    for r in rows:
        symbol = str(r["symbol"] or "").strip().upper()
        series = str(r["series"] or "").strip().upper()
        if not symbol or series not in SERIES_PRIORITY:
            continue
        existing = out.get(symbol)
        if existing and SERIES_PRIORITY.index(existing["series"]) <= SERIES_PRIORITY.index(series):
            continue
        out[symbol] = {
            "series": series,
            "open": _num(r["open"]),
            "high": _num(r["high"]),
            "low": _num(r["low"]),
            "close": _num(r["close"]),
            "prev_close": _num(r["prev_close"]),
            "volume": int(_num(r["volume"])),
            "isin": str(r["isin"] or "").strip(),
        }
    return out


def fetch_index_bhavcopy(day: date) -> dict[str, dict[str, Any]] | None:
    """{UPPERCASED NSE INDEX NAME: candle} for one trading day, or None.

    candle = {open, high, low, close, prev_close, volume}. prev_close is
    derived from "Points Change" since the file has no previous-close column.
    """
    content = _get(f"{_ARCHIVE}/indices/ind_close_all_{day:%d%m%Y}.csv")
    if content is None:
        return None
    text = content.decode("utf-8-sig", errors="replace")
    if "Index Name" not in text[:200]:
        return None

    out: dict[str, dict[str, Any]] = {}
    for r in csv.DictReader(io.StringIO(text)):
        name = str(r.get("Index Name") or "").strip().upper()
        close = _num(r.get("Closing Index Value"))
        if not name or close <= 0:
            continue
        out[name] = {
            "open": _num(r.get("Open Index Value")),
            "high": _num(r.get("High Index Value")),
            "low": _num(r.get("Low Index Value")),
            "close": close,
            "prev_close": round(close - _num(r.get("Points Change")), 2),
            "volume": int(_num(r.get("Volume"))),
        }
    return out

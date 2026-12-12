"""
angelone.py
───────────
Angel One SmartAPI daily candles for /scanner/sync_historical_data?source=angelone.

Data-only use: no order placement, no OAuth redirect. Login is the TOTP flow
(generateSession with client code + MPIN + current TOTP), so the app's
redirect URL is never hit.

Credentials live in kite_market_config like Dhan's do:
    {"broker": "angelone", "enabled": False,
     "api_key": "...", "user_id": "<client code>", "pin": "<MPIN>", "totp": "<TOTP secret>"}
enabled stays False on purpose — other code picks "the enabled broker" for
live feeds/orders, and Angel One is only for this historical sync.

Symbol → token mapping comes from Angel's public scrip master, downloaded
once per process per day.
"""

from __future__ import annotations

import re
import threading
import time
from datetime import date, datetime, timedelta, timezone
from typing import Any

import requests

SCRIP_MASTER_URL = "https://margincalculator.angelone.in/OpenAPI_File/files/OpenAPIScripMaster.json"
ANGEL_DAILY_CHUNK_DAYS = 1900  # ONE_DAY interval allows up to 2000 days per request
# getCandleData limits (smartapi.angelbroking.com/docs/RateLimit): 2/sec, 40/min,
# 2000/hour. The hourly cap is the binding one for a long sync: 3600/2000 = 1.8s.
# Rejected calls count against the quota too, so pacing (not retrying) is the fix.
_MIN_CALL_GAP_SECONDS = 1.85

_master_lock = threading.Lock()
_master_day: date | None = None
_equity_tokens: dict[str, str] = {}               # "RELIANCE" -> "2885" (NSE, -EQ series)
_index_tokens: dict[str, tuple[str, str]] = {}    # "NIFTY50" -> ("NSE", "99926000")
_nse_symbol_by_token: dict[str, str] = {}         # "9313" -> "STLTECH-BE" (NSE cash, any series)

_call_lock = threading.Lock()
_last_call_at = 0.0


def _norm(value: Any) -> str:
    return re.sub(r"[^A-Z0-9]", "", str(value or "").upper())


# ── credentials / login ───────────────────────────────────────────────────────

def load_angelone_credentials(db) -> dict[str, str]:
    cfg = db["kite_market_config"].find_one({"broker": "angelone"}) or {}
    creds = {
        "api_key": str(cfg.get("api_key") or "").strip(),
        "client_code": str(cfg.get("user_id") or "").strip(),
        "pin": str(cfg.get("pin") or "").strip(),
        "totp": str(cfg.get("totp") or "").strip().replace(" ", ""),
    }
    missing = [k for k, v in creds.items() if not v]
    if missing:
        field_names = {"api_key": "api_key", "client_code": "user_id", "pin": "pin", "totp": "totp"}
        raise ValueError(
            "Angel One credentials missing in kite_market_config {broker: 'angelone'}: "
            + ", ".join(field_names[m] for m in missing)
        )
    return creds


def build_angelone_client(db):
    """Logged-in SmartConnect. Raises ValueError with Angel's message on failure."""
    import pyotp
    from SmartApi import SmartConnect

    creds = load_angelone_credentials(db)
    smart = SmartConnect(api_key=creds["api_key"], timeout=20)
    try:
        otp = pyotp.TOTP(creds["totp"]).now()
    except Exception as exc:
        raise ValueError(f"Angel One TOTP secret is invalid: {exc}") from exc
    session = smart.generateSession(creds["client_code"], creds["pin"], otp)
    if not isinstance(session, dict) or not session.get("status"):
        message = (session or {}).get("message") if isinstance(session, dict) else session
        raise ValueError(f"Angel One login failed: {message}")
    return smart


# ── scrip master ──────────────────────────────────────────────────────────────

def _ensure_scrip_master() -> None:
    global _master_day
    with _master_lock:
        if _master_day == date.today() and _equity_tokens:
            return
        resp = requests.get(SCRIP_MASTER_URL, timeout=120)
        resp.raise_for_status()
        rows = resp.json()

        equity: dict[str, str] = {}
        index: dict[str, tuple[str, str]] = {}
        by_token: dict[str, str] = {}
        for row in rows:
            exch = str(row.get("exch_seg") or "")
            token = str(row.get("token") or "").strip()
            if not token:
                continue
            inst_type = str(row.get("instrumenttype") or "")
            symbol = str(row.get("symbol") or "").strip().upper()
            if exch == "NSE" and not inst_type and symbol.endswith("-EQ"):
                equity[symbol[:-3]] = token
            if exch == "NSE" and not inst_type and re.search(r"-(EQ|BE|BZ|SM|ST)$", symbol):
                by_token[token] = symbol
            elif inst_type == "AMXIDX" and exch in ("NSE", "BSE"):
                for key in (_norm(row.get("name")), _norm(symbol)):
                    # NSE wins over BSE when both normalise to the same key.
                    if key and (key not in index or (exch == "NSE" and index[key][0] != "NSE")):
                        index[key] = (exch, token)

        _equity_tokens.clear()
        _equity_tokens.update(equity)
        _index_tokens.clear()
        _index_tokens.update(index)
        _nse_symbol_by_token.clear()
        _nse_symbol_by_token.update(by_token)
        _master_day = date.today()


def resolve_equity_token(symbol: str) -> str:
    _ensure_scrip_master()
    return _equity_tokens.get(str(symbol or "").strip().upper(), "")


def resolve_stock(symbol: str, nse_token: str = "") -> tuple[str, str]:
    """(angel_token, angel_symbol) for an NSE stock, or ("", "").

    By symbol in the EQ series first. Falls back to the stock's NSE exchange
    token, which survives renames (HEG -> HEGAM, ICICIPRULI -> ICICILIFE) and
    series moves (STLTECH-EQ -> STLTECH-BE) — Angel's NSE token is the NSE
    exchange token.
    """
    _ensure_scrip_master()
    symbol = str(symbol or "").strip().upper()
    token = _equity_tokens.get(symbol)
    if token:
        return token, f"{symbol}-EQ"
    nse_token = str(nse_token or "").strip()
    if nse_token and nse_token in _nse_symbol_by_token:
        return nse_token, _nse_symbol_by_token[nse_token]
    return "", ""


def resolve_index_instrument(index_row: dict[str, Any]) -> tuple[str, str]:
    """(exchange, token) for a scanner_index_stocks row, or ("", "").

    BEES rows are ETFs, so they are looked up as NSE equities first —
    otherwise e.g. symbol "SMALLCAP" would hit BSE's SMLCAP index.
    """
    _ensure_scrip_master()
    candidates = [
        index_row.get("kite_key"),
        index_row.get("raw_symbol"),
        index_row.get("name"),
        str(index_row.get("normalized_symbol") or "").replace("_", " "),
    ]
    candidates = [str(c or "").strip().upper() for c in candidates if str(c or "").strip()]

    def _as_equity() -> tuple[str, str]:
        for cand in candidates:
            token = _equity_tokens.get(cand.replace(" ", ""))
            if token:
                return "NSE", token
        return "", ""

    def _as_index() -> tuple[str, str]:
        for cand in candidates:
            hit = _index_tokens.get(_norm(cand))
            if hit:
                return hit
        return "", ""

    first, second = (_as_equity, _as_index) if index_row.get("is_bees") else (_as_index, _as_equity)
    hit = first()
    return hit if hit[1] else second()


# ── live LTP (market quote) ───────────────────────────────────────────────────
# Market-quote limits: up to 50 tokens per call, 1 call/sec. A logged-in session is reused for a
# few hours so creating a portfolio does not log in every time.
_QUOTE_BATCH = 50
_QUOTE_GAP_SECONDS = 1.05
_SESSION_MAX_AGE_SECONDS = 4 * 3600
_session_lock = threading.Lock()
_session_client = None
_session_at = 0.0


def _quote_client(db, fresh: bool = False):
    global _session_client, _session_at
    with _session_lock:
        if fresh or _session_client is None or time.monotonic() - _session_at > _SESSION_MAX_AGE_SECONDS:
            _session_client = build_angelone_client(db)
            _session_at = time.monotonic()
        return _session_client


def fetch_angelone_quotes(db, exchange_tokens: dict[str, list[str]], mode: str = "FULL") -> dict[tuple[str, str], dict[str, Any]]:
    """Market quotes from Angel One, keyed by (exchange, token).

    mode "FULL" gives open / high / low / ltp / close (= previous close) / tradeVolume /
    exchTradeTime; "LTP" just the last price. Up to 50 tokens per call (across exchanges),
    one call per ~second. Raises ValueError if Angel One cannot be logged in to or keeps
    rejecting a batch.
    """
    pairs = [(ex, str(tok)) for ex, toks in exchange_tokens.items() for tok in dict.fromkeys(toks) if str(tok).strip()]
    if not pairs:
        return {}
    client = _quote_client(db)
    out: dict[tuple[str, str], dict[str, Any]] = {}
    for i in range(0, len(pairs), _QUOTE_BATCH):
        batch = pairs[i:i + _QUOTE_BATCH]
        body: dict[str, list[str]] = {}
        for ex, tok in batch:
            body.setdefault(ex, []).append(tok)
        if i:
            time.sleep(_QUOTE_GAP_SECONDS)
        resp: Any = None
        for attempt in range(3):
            try:
                resp = client.getMarketData(mode, body)
            except Exception as exc:  # network / expired session
                resp = {"status": False, "message": str(exc)}
            if isinstance(resp, dict) and resp.get("status"):
                break
            message = str(resp.get("message") if isinstance(resp, dict) else resp)
            if "rate" in message.lower() or "too many" in message.lower():
                time.sleep(2.0 * (attempt + 1))
            else:
                client = _quote_client(db, fresh=True)  # session may have expired: log in again
        if not isinstance(resp, dict) or not resp.get("status"):
            message = resp.get("message") if isinstance(resp, dict) else resp
            raise ValueError(f"Angel One quote request failed: {message}")
        for item in (resp.get("data") or {}).get("fetched") or []:
            out[(str(item.get("exchange") or ""), str(item.get("symbolToken") or ""))] = item
    return out


def _nse_tokens_for(db, wanted: list[str], stocks_collection: str) -> dict[str, str]:
    """{symbol: NSE token} from scanner_stocks_list.angelone_symbol_id, else Angel's scrip master."""
    token_by_symbol: dict[str, str] = {}
    for row in db[stocks_collection].find({"symbol": {"$in": wanted}}, {"_id": 0, "symbol": 1, "angelone_symbol_id": 1}):
        sym = str(row.get("symbol") or "").strip().upper()
        tok = str(row.get("angelone_symbol_id") or "").strip()
        if sym and tok.isdigit():
            token_by_symbol[sym] = tok
    for sym in wanted:
        if sym not in token_by_symbol:
            tok = resolve_equity_token(sym)
            if tok:
                token_by_symbol[sym] = tok
    return token_by_symbol


def watch_symbols(db, symbols: list[str], stocks_collection: str = "scanner_stocks_list") -> int:
    """Subscribe these stocks on the live websocket (without waiting for prices); returns how many."""
    from scanner.angelone_ws import get_live_ltps

    wanted = sorted({str(s or "").strip().upper() for s in symbols if str(s or "").strip()})
    tokens = list(dict.fromkeys(_nse_tokens_for(db, wanted, stocks_collection).values()))
    if tokens:
        get_live_ltps(db, tokens, wait=0)
    return len(tokens)


def fetch_angelone_ltp_map(db, symbols: list[str], stocks_collection: str = "scanner_stocks_list") -> dict[str, float]:
    """Current LTP for NSE stocks from Angel One: {"RELIANCE": 1234.5, ...}, from the live
    websocket (angelone_ws.py) with REST quotes as the fallback.

    Tokens come from scanner_stocks_list.angelone_symbol_id, else Angel's scrip master.
    Raises ValueError when Angel One cannot be logged in to (credentials / TOTP / server).
    Symbols Angel does not return are simply missing from the result.
    """
    wanted = sorted({str(s or "").strip().upper() for s in symbols if str(s or "").strip()})
    if not wanted:
        return {}
    token_by_symbol = _nse_tokens_for(db, wanted, stocks_collection)
    symbol_by_token = {tok: sym for sym, tok in token_by_symbol.items()}
    # websocket first (up to 1000 stocks, no per-call limit); REST only for what it lacks
    try:
        from scanner.angelone_ws import get_live_ltps
        live = get_live_ltps(db, list(symbol_by_token))
    except Exception as exc:
        print(f"[angelone-ws] unavailable, using REST quotes: {exc}", flush=True)
        live = {}
    ltp_map: dict[str, float] = {symbol_by_token[tok]: ltp for tok, ltp in live.items() if tok in symbol_by_token}
    missing = [tok for tok in symbol_by_token if tok not in live]
    quotes = fetch_angelone_quotes(db, {"NSE": missing}, mode="LTP")
    for (_ex, tok), item in quotes.items():
        sym = symbol_by_token.get(tok)
        try:
            ltp = float(item.get("ltp") or 0)
        except (TypeError, ValueError):
            ltp = 0.0
        if sym and ltp > 0:
            ltp_map[sym] = round(ltp, 2)
    return ltp_map


# ── candles ───────────────────────────────────────────────────────────────────

def _throttle() -> None:
    global _last_call_at
    with _call_lock:
        wait = _MIN_CALL_GAP_SECONDS - (time.monotonic() - _last_call_at)
        if wait > 0:
            time.sleep(wait)
        _last_call_at = time.monotonic()


def _retry_delay(message: str, attempt: int) -> float:
    lowered = message.lower()
    if "access rate" in lowered or "too many requests" in lowered or "AB1021" in message:
        return 5.0 + 5.0 * attempt  # back off so the minute/hour window can drain
    return min(1.5 * (attempt + 1), 6.0)  # network errors / timeouts


def fetch_angelone_daily_candles(
    smart,
    exchange: str,
    token: str,
    from_date: datetime,
    to_date: datetime,
    *,
    retries: int = 6,
) -> list[dict[str, Any]]:
    """Daily OHLCV as [{date, open, high, low, close, volume}], same shape the
    Kite/Dhan fetchers return so _transform_scanner_*_candles reads it as-is."""
    params = {
        "exchange": exchange,
        "symboltoken": str(token),
        "interval": "ONE_DAY",
        # Daily candles are stamped 00:00 IST — a 09:15 fromdate drops the first day.
        "fromdate": from_date.strftime("%Y-%m-%d 00:00"),
        "todate": to_date.strftime("%Y-%m-%d 23:59"),
    }
    last_message = ""
    for attempt in range(retries):
        _throttle()
        try:
            resp = smart.getCandleData(dict(params))
        except Exception as exc:
            # SmartConnect raises on HTTP-level rate limiting ("Access denied because of
            # exceeding access rate").
            last_message = str(exc)
            time.sleep(_retry_delay(last_message, attempt))
            continue
        if isinstance(resp, dict) and resp.get("status"):
            candles = []
            for row in resp.get("data") or []:
                if not row or len(row) < 6:
                    continue
                candles.append({
                    "date": str(row[0])[:10],
                    "open": row[1],
                    "high": row[2],
                    "low": row[3],
                    "close": row[4],
                    "volume": row[5],
                })
            return candles
        last_message = str((resp or {}).get("message") if isinstance(resp, dict) else resp)
        error_code = str((resp or {}).get("errorcode") or "") if isinstance(resp, dict) else ""
        # AG8001/AG8002 = invalid/expired token — retrying won't help.
        if error_code in ("AG8001", "AG8002", "AB1010"):
            raise ValueError(f"Angel One session invalid: {last_message}")
        if "no data" in last_message.lower():
            return []
        time.sleep(_retry_delay(f"{error_code} {last_message}", attempt))
    raise RuntimeError(f"Angel One candle fetch failed: {last_message or 'unknown error'}")


# ── persist tokens on the stock / index docs ─────────────────────────────────

def sync_angelone_tokens(db) -> dict[str, Any]:
    """Write the Angel One symboltoken onto every scanner_stocks_list doc as
    angelone_symbol_id, and angelone_token / angelone_exchange onto scanner_index_stocks. Safe to re-run (e.g.
    after adding stocks); rows Angel doesn't list get the fields removed so a
    stale token never lingers."""
    from pymongo import UpdateOne

    _ensure_scrip_master()
    now = datetime.utcnow()

    stock_ops, stock_missing, stock_changed = [], [], []
    for doc in db["scanner_stocks_list"].find(
        {}, {"symbol": 1, "tradingsymbol": 1, "exchange_token": 1, "dhan_security_id": 1}
    ):
        symbol = str(doc.get("symbol") or doc.get("tradingsymbol") or "").strip().upper()
        nse_token = str(doc.get("exchange_token") or doc.get("dhan_security_id") or "")
        token, angel_symbol = resolve_stock(symbol, nse_token)
        if not token:
            stock_missing.append(symbol)
            stock_ops.append(UpdateOne({"_id": doc["_id"]}, {"$unset": {
                "angelone_symbol_id": "",
            }}))
            continue
        if angel_symbol.rsplit("-", 1)[0] != symbol or (nse_token and nse_token != token):
            stock_changed.append({"symbol": symbol, "angelone_symbol": angel_symbol,
                                  "nse_token_in_db": nse_token, "angelone_symbol_id": token})
        stock_ops.append(UpdateOne({"_id": doc["_id"]}, {"$set": {
            "angelone_symbol_id": token,
        }}))
    if stock_ops:
        db["scanner_stocks_list"].bulk_write(stock_ops, ordered=False)

    index_ops, index_missing, index_mapped = [], [], {}
    for doc in db["scanner_index_stocks"].find(
        {}, {"symbol": 1, "tradingsymbol": 1, "name": 1, "normalized_symbol": 1, "filter_symbol": 1, "is_bees": 1}
    ):
        key = str(doc.get("symbol") or "").strip().upper()
        row = {
            "kite_key": key,
            "raw_symbol": doc.get("tradingsymbol") or doc.get("symbol"),
            "name": doc.get("name"),
            "normalized_symbol": doc.get("normalized_symbol") or doc.get("filter_symbol"),
            "is_bees": doc.get("is_bees"),
        }
        exchange, token = resolve_index_instrument(row)
        label = key or str(doc.get("name") or "")
        if not token:
            index_missing.append(label)
            continue
        index_mapped[label] = f"{exchange}:{token}"
        index_ops.append(UpdateOne({"_id": doc["_id"]}, {"$set": {
            "angelone_token": token, "angelone_exchange": exchange, "angelone_updated_at": now,
        }}))
    if index_ops:
        db["scanner_index_stocks"].bulk_write(index_ops, ordered=False)

    return {
        "status": "success",
        "stocks_mapped": len(stock_ops) - len(stock_missing),
        "stocks_missing": stock_missing,
        "stocks_renamed_or_token_changed": stock_changed,
        "indexes_mapped": index_mapped,
        "indexes_missing": index_missing,
    }


# ── angelone.in web chart API (stocks only) ──────────────────────────────────
# The endpoint the angelone.in chart page calls, authenticated with the web
# login's non-trade access token. Not SmartAPI, so not bound by getCandleData's
# 40/min, 2000/hour limits — tested 0.5s pacing with no rejections. NSE equity
# only: there is no index route (nse/index, bse/index return 404), so indexes
# still go through SmartAPI.
#
# The token is the browser login's session cookie (prod_non_trade_access_token). It expires daily
# (~24h), so it lives in Mongo, not in code:
#     kite_market_config {broker: "angelone"}.web_access_token   (required)
#     kite_market_config {broker: "angelone"}.web_client_code    (optional, defaults to user_id)
# Update that field after logging in to angelone.in; no restart is needed (re-read every minute).
WEB_CHART_URL = "https://www.angelone.in/charts/v2/nse/equity"
_WEB_CREDS_TTL_SECONDS = 60
_web_creds_lock = threading.Lock()
_web_creds: tuple[str, str] = ("", "")
_web_creds_at = 0.0


def _web_credentials(force: bool = False) -> tuple[str, str]:
    """(client_code, non_trade_access_token) from kite_market_config, cached for a minute."""
    global _web_creds, _web_creds_at
    with _web_creds_lock:
        if force or not _web_creds[1] or time.monotonic() - _web_creds_at > _WEB_CREDS_TTL_SECONDS:
            from features.mongo_data import MongoData

            cfg = MongoData()._db["kite_market_config"].find_one(
                {"broker": "angelone"}, {"_id": 0, "web_access_token": 1, "web_client_code": 1, "user_id": 1}
            ) or {}
            token = str(cfg.get("web_access_token") or "").strip()
            client = str(cfg.get("web_client_code") or cfg.get("user_id") or "").strip()
            if not token:
                raise ValueError(
                    "Angel One web token missing: set kite_market_config {broker: 'angelone'}.web_access_token "
                    "(the prod_non_trade_access_token cookie from angelone.in)."
                )
            _web_creds = (client, token)
            _web_creds_at = time.monotonic()
        return _web_creds
WEB_MIN_CALL_GAP_SECONDS = 0.6

_web_call_lock = threading.Lock()
_web_last_call_at = 0.0
_IST = timezone(timedelta(hours=5, minutes=30))


def _web_throttle() -> None:
    global _web_last_call_at
    with _web_call_lock:
        wait = WEB_MIN_CALL_GAP_SECONDS - (time.monotonic() - _web_last_call_at)
        if wait > 0:
            time.sleep(wait)
        _web_last_call_at = time.monotonic()


def fetch_angelone_web_daily_candles(
    symbol_id: str,
    from_date: datetime,
    to_date: datetime,
    *,
    retries: int = 4,
) -> list[dict[str, Any]]:
    """Daily OHLCV for an NSE stock by its angelone_symbol_id, as
    [{date, open, high, low, close, volume}] like the other fetchers.

    The API takes a bar count ending at "to" rather than a from-date, so ask
    for one bar per calendar day in the range (always >= trading days) and
    drop anything before from_date.
    """
    bars = max((to_date.date() - from_date.date()).days + 1, 1)
    body = {
        "action": "Req",
        "topic": f"1.{symbol_id}",  # 1 = NSE cash segment
        "rtype": "OHLCV",
        "period": "I",
        "type": "D",                # D = daily bars (M = monthly)
        "duration": 1,
        "bars": bars,
        "to": to_date.strftime("%Y-%m-%dT23:59:00.000+05:30"),
        "sort": "ASC",
    }
    last_message = ""
    for attempt in range(retries):
        _web_throttle()
        # read from Mongo (cached a minute), so an updated token is picked up without a restart
        web_client_code, web_token = _web_credentials()
        headers = {
            "accept": "*/*",
            "content-type": "application/json",
            "origin": "https://www.angelone.in",
            "referer": "https://www.angelone.in/trade/tradeone/chart",
            "x-consumer": "SPARK_WEB",
            "x-tokentype": "non_trade_access_token",
            "x-requestid": f"{web_client_code}_471_{int(time.time() * 1000)}",
            "user-agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/142.0.0.0 Safari/537.36",
        }
        try:
            resp = requests.post(
                WEB_CHART_URL, json=body, headers=headers, timeout=20,
                cookies={"prod_non_trade_access_token": web_token},
            )
        except requests.RequestException as exc:
            last_message = str(exc)
            time.sleep(2.0 * (attempt + 1))
            continue
        if resp.status_code == 200:
            start = from_date.strftime("%Y-%m-%d")
            candles = []
            for bar in resp.json() or []:
                day = datetime.fromtimestamp(int(bar["time"]) / 1000, _IST).strftime("%Y-%m-%d")
                if day < start:
                    continue
                candles.append({
                    "date": day,
                    "open": bar.get("open"),
                    "high": bar.get("high"),
                    "low": bar.get("low"),
                    "close": bar.get("close"),
                    "volume": bar.get("volume"),
                })
            return candles
        last_message = f"HTTP {resp.status_code}: {resp.text[:200]}"
        if resp.status_code in (401, 403):
            raise ValueError(f"Angel One web token rejected/expired — update kite_market_config {{broker: 'angelone'}}.web_access_token. {last_message}")
        if resp.status_code == 400 and "no content" in resp.text:
            return []
        time.sleep(3.0 * (attempt + 1) if resp.status_code == 429 else 1.0)
    raise RuntimeError(f"Angel One web candle fetch failed: {last_message or 'unknown error'}")

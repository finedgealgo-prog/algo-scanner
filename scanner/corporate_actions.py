"""
corporate_actions.py
────────────────────
Keeps scanner_stock_historical_data on one price basis — split/bonus/
consolidation/rights/demerger adjusted up to the latest day — as new
corporate actions go ex.

Daily flow (api.py's bhavcopy job calls run_corporate_action_cycle after the
day's sync):
  1. fetch NSE corporate actions (equities + SME) for a window around today
     into scanner_corporate_actions (raw, upserted);
  2. for every price-changing action whose ex-date has arrived and whose
     ex-date row is in the DB, compute the factor and scale every earlier
     row of that stock (prices x factor, volume / factor);
  3. record it in scanner_corporate_action_adjustments so it is never
     applied twice — and so the bhavcopy sync, which re-writes the last few
     days, writes those older days on the adjusted basis too
     (adjustment_multiplier()).

Factors (same rules as the 2026-12-08 full rebuild, rebuild_adjusted.py):
  bonus a:b            -> b / (a + b)
  split/consolidation  -> new FV / old FV
  rights a:b @ S       -> TERP / cum price = (b*P + a*S) / ((a+b)*P)
  demerger/arrangement -> ex-date open / previous close (special pre-open)
Dividends are not adjusted.

An adjustment whose result still leaves an ex-date move outside 0.6x-1.6x is
NOT applied automatically: it is stored with status "review" for a person to
check, since that usually means the action text was misread.
"""
from __future__ import annotations

import datetime as _dt
import re
import time
from typing import Any

import requests
from pymongo import UpdateMany, UpdateOne

RAW_COLLECTION = "scanner_corporate_actions"
APPLIED_COLLECTION = "scanner_corporate_action_adjustments"
HISTORY_COLLECTION = "scanner_stock_historical_data"
# Everything up to this ex-date is already inside the 2026-12-08 full rebuild.
REBUILD_BASIS_DATE = "2026-12-07"

PRICE_FIELDS = (
    "ch_opening_price", "ch_high_price", "ch_low_price", "ch_closing_price",
    "ch_previous_cls_price", "ch_last_traded_price", "ch_52week_high_price", "ch_52week_low_price",
)

_NSE_HEADERS = {
    "user-agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/142.0 Safari/537.36",
    "accept": "application/json, text/plain, */*",
    "referer": "https://www.nseindia.com/companies-listing/corporate-filings-actions",
}


# ── NSE feed ─────────────────────────────────────────────────────────────────

def fetch_nse_corporate_actions(from_date: _dt.date, to_date: _dt.date) -> list[dict[str, Any]]:
    session = requests.Session()
    session.headers.update(_NSE_HEADERS)
    out: list[dict[str, Any]] = []
    for index in ("equities", "sme"):
        url = (f"https://www.nseindia.com/api/corporates-corporateActions?index={index}"
               f"&from_date={from_date:%d-%m-%Y}&to_date={to_date:%d-%m-%Y}")
        for attempt in range(4):
            try:
                rows = session.get(url, timeout=40).json()
                if isinstance(rows, list):
                    for r in rows:
                        r["_feed"] = index
                    out.extend(rows)
                break
            except Exception:
                time.sleep(3 * (attempt + 1))
        time.sleep(0.6)
    return out


def _ex_date(raw: dict[str, Any]) -> str | None:
    try:
        return _dt.datetime.strptime(str(raw.get("exDate") or ""), "%d-%b-%Y").date().isoformat()
    except ValueError:
        return None


def classify(subject: str, face_value: Any = None) -> dict[str, Any] | None:
    """Price-changing action described by an NSE subject line, or None."""
    sub = subject or ""
    factor = 1.0
    kinds = []
    m = re.search(r"bonus\s*-?\s*(\d+)\s*:\s*(\d+)", sub, re.I)
    if m and not re.search(r"ncrps|debenture|preference|redeemable", sub, re.I):
        a, b = int(m.group(1)), int(m.group(2))
        if a > 0 and b > 0:
            factor *= b / (a + b)
            kinds.append("bonus")
    m = re.search(r"(?:split|sub-?\s?division|consolidat)[^0-9]*?from\s*r[se]\.?\s*([\d.]+).*?to\s*r[se]\.?\s*([\d.]+)", sub, re.I)
    if m:
        old_fv, new_fv = float(m.group(1)), float(m.group(2))
        if old_fv > 0 and new_fv > 0:
            factor *= new_fv / old_fv
            kinds.append("split" if new_fv < old_fv else "consolidation")
    if kinds:
        return {"kind": "+".join(kinds), "factor": factor}
    m = re.search(r"rights\s*(\d+)\s*:\s*(\d+)\s*@\s*premium\s*r[se]\.?\s*([\d.]+)", sub, re.I)
    if m:
        try:
            fv = float(face_value or 0)
        except (TypeError, ValueError):
            fv = 0.0
        return {"kind": "rights", "new": int(m.group(1)), "held": int(m.group(2)), "price": fv + float(m.group(3))}
    if re.search(r"demerg|scheme of ar+angement|composite scheme", sub, re.I):
        return {"kind": "demerger"}
    return None


def store_raw_actions(db, actions: list[dict[str, Any]]) -> int:
    ops = []
    for a in actions:
        ex = _ex_date(a)
        key = {"symbol": a.get("symbol"), "subject": (a.get("subject") or "").strip(), "ex_date": ex or a.get("exDate")}
        info = classify(a.get("subject") or "", a.get("faceVal"))
        ops.append(UpdateOne(key, {"$set": {**key, "isin": a.get("isin"), "series": a.get("series"),
                                            "company": a.get("comp"), "face_value": a.get("faceVal"),
                                            "record_date": a.get("recDate"), "feed": a.get("_feed"),
                                            "price_action": info, "fetched_at": _dt.datetime.utcnow()}},
                             upsert=True))
    if not ops:
        return 0
    res = db[RAW_COLLECTION].bulk_write(ops, ordered=False)
    return res.upserted_count + res.modified_count


# ── applying ─────────────────────────────────────────────────────────────────

def _db_symbol(db, nse_symbol: str) -> str | None:
    """Our h_symbol for an NSE ticker (handles tickers NSE renamed after our list was built)."""
    from scanner.service import BHAVCOPY_SYMBOL_ALIASES
    candidates = [nse_symbol] + [ours for ours, theirs in BHAVCOPY_SYMBOL_ALIASES.items() if theirs == nse_symbol]
    for c in candidates:
        if db[HISTORY_COLLECTION].find_one({"h_symbol": c}, {"_id": 1}):
            return c
    return None


def adjustment_multiplier(db, symbol: str, date: str, _cache: dict | None = None) -> float:
    """Product of applied factors with ex-date after `date` — what a raw (actual)
    price for that day must be multiplied by to sit on the current basis."""
    if _cache is not None and symbol in _cache:
        events = _cache[symbol]
    else:
        events = [(d["ex_date"], d["factor"]) for d in db[APPLIED_COLLECTION].find(
            {"h_symbol": symbol, "status": "applied"}, {"ex_date": 1, "factor": 1})]
        if _cache is not None:
            _cache[symbol] = events
    m = 1.0
    for ex, f in events:
        if ex > date:
            m *= f
    return m


def _scale_rows_before(db, symbol: str, ex_date: str, factor: float) -> int:
    set_stage = {f: {"$cond": [{"$isNumber": f"${f}"}, {"$round": [{"$multiply": [f"${f}", factor]}, 2]}, f"${f}"]}
                 for f in PRICE_FIELDS}
    set_stage["ch_volume"] = {"$cond": [{"$isNumber": "$ch_volume"},
                                        {"$toLong": {"$round": [{"$divide": ["$ch_volume", factor]}, 0]}}, "$ch_volume"]}
    res = db[HISTORY_COLLECTION].bulk_write([UpdateMany(
        {"h_symbol": symbol, "ch_timestamp": {"$lt": ex_date}}, [{"$set": set_stage}])])
    return res.modified_count


def apply_due_adjustments(db, upto: str | None = None, log=print) -> dict[str, Any]:
    upto = upto or _dt.date.today().isoformat()
    applied, waiting, review, skipped = [], [], [], []
    raw = list(db[RAW_COLLECTION].find({
        "price_action": {"$ne": None},
        "ex_date": {"$gt": REBUILD_BASIS_DATE, "$lte": upto},
    }))
    done = {(d["symbol"], d["ex_date"], d["subject"]) for d in db[APPLIED_COLLECTION].find({}, {"symbol": 1, "ex_date": 1, "subject": 1})}
    for a in sorted(raw, key=lambda r: r["ex_date"]):
        key = (a["symbol"], a["ex_date"], a["subject"])
        if key in done:
            continue
        sym = _db_symbol(db, a["symbol"])
        if not sym:
            skipped.append((a["symbol"], a["ex_date"], "not in our stock history"))
            continue
        H = db[HISTORY_COLLECTION]
        ex_row = H.find_one({"h_symbol": sym, "ch_timestamp": {"$gte": a["ex_date"]}}, sort=[("ch_timestamp", 1)])
        prev_row = H.find_one({"h_symbol": sym, "ch_timestamp": {"$lt": a["ex_date"]}}, sort=[("ch_timestamp", -1)])
        if not ex_row or not prev_row:
            waiting.append((sym, a["ex_date"], "ex-date row not synced yet"))
            continue
        info = a["price_action"]
        prev_close = float(prev_row.get("ch_closing_price") or 0)
        if prev_close <= 0:
            skipped.append((sym, a["ex_date"], "no previous close")); continue
        if info["kind"] == "rights":
            s_price = info["price"]
            factor = ((info["held"] * prev_close + info["new"] * s_price) / ((info["new"] + info["held"]) * prev_close)
                      if 0 < s_price < prev_close else 1.0)
        elif info["kind"] == "demerger":
            r = float(ex_row.get("ch_opening_price") or 0) / prev_close
            factor = r if 0.02 < r < 0.98 else 1.0
        else:
            factor = float(info["factor"])
        record = {"symbol": a["symbol"], "h_symbol": sym, "ex_date": a["ex_date"], "subject": a["subject"],
                  "kind": info["kind"], "factor": round(factor, 8), "prev_close_before": prev_close,
                  "ex_close": ex_row.get("ch_closing_price"), "at": _dt.datetime.utcnow()}
        if abs(factor - 1) < 1e-9:
            db[APPLIED_COLLECTION].insert_one({**record, "status": "no_change"}); continue
        move = float(ex_row.get("ch_closing_price") or 0) / (prev_close * factor)
        if not (0.6 <= move <= 1.6):
            db[APPLIED_COLLECTION].insert_one({**record, "status": "review", "ex_move_after_adjust": round(move, 4)})
            review.append((sym, a["ex_date"], a["subject"], round(factor, 4), round(move, 4)))
            log(f"[CORP ACTION] REVIEW {sym} {a['ex_date']} '{a['subject']}' factor={factor:.4f} leaves move x{move:.3f}")
            continue
        n = _scale_rows_before(db, sym, a["ex_date"], factor)
        # ex-date row's previous close must sit on the new basis too
        H.update_one({"_id": ex_row["_id"]}, {"$set": {"ch_previous_cls_price": round(prev_close * factor, 2)}})
        db[APPLIED_COLLECTION].insert_one({**record, "status": "applied", "rows_adjusted": n})
        applied.append((sym, a["ex_date"], a["subject"], round(factor, 6), n))
        log(f"[CORP ACTION] applied {sym} {a['ex_date']} '{a['subject']}' factor={factor:.6f} rows={n}")
    return {"applied": applied, "waiting_for_data": waiting, "needs_review": review, "skipped": skipped}


def run_corporate_action_cycle(db, today: _dt.date | None = None, export_parquet: bool = True, log=print) -> dict[str, Any]:
    """Fetch recent + upcoming actions, apply the ones that went ex, re-export parquet if anything changed."""
    today = today or _dt.date.today()
    actions = fetch_nse_corporate_actions(today - _dt.timedelta(days=30), today + _dt.timedelta(days=90))
    stored = store_raw_actions(db, actions)
    result = apply_due_adjustments(db, upto=today.isoformat(), log=log)
    result["fetched"] = len(actions)
    result["stored"] = stored
    result["upcoming"] = [
        (d["symbol"], d["ex_date"], d["subject"]) for d in db[RAW_COLLECTION].find(
            {"price_action": {"$ne": None}, "ex_date": {"$gt": today.isoformat()}}, {"symbol": 1, "ex_date": 1, "subject": 1}
        ).sort("ex_date", 1)
    ]
    if export_parquet and result["applied"]:
        from export_historical_parquet import export_all
        result["parquet"] = export_all()
    return result

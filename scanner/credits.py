"""
credits.py
──────────
Daily backtest credits and investor access for finEdge Scanner, stored in Mongo
(stock_data, same DB as user_details):

  scanner_access_settings  {_id: "global", daily_credits: 20, investor_scanner_enabled: false}
  scanner_credit_usage     {user_id, day: "YYYY-MM-DD" (IST), used, updated_at}   unique (user_id, day)
  user_details             + scanner_daily_credits (int, optional)  + scanner_enabled (bool, investors)

Per-feature config (same shape globally and per user; a user's own value REPLACES the global one):
  credits    {mode: "daily" | "one_time", amount}   global: credit_mode + daily_credits
                                                    user:   scanner_credit_mode + scanner_daily_credits
  portfolio  {enabled, count}  enabled=False means unlimited (default)
                                                    global: portfolio_limit_enabled + portfolio_limit
                                                    user:   scanner_portfolio_limit_enabled + scanner_portfolio_limit
  menus      {eod_score, portfolio}  extra scanner menus shown to an investor (Backtest is always there)
                                                    global: eod_score_enabled / portfolio_menu_enabled
                                                    user:   scanner_eod_enabled / scanner_portfolio_menu_enabled
  A user field that is absent = "use the global value".

Rules
  • Admin (user_details.is_admin) is unlimited and never charged.
  • daily mode: `amount` credits per IST day; the count starts again at 00:00 IST (a new `day`
    key — nothing has to be reset by a job). one_time mode: `amount` credits in total, never reset
    (usage is kept under day="once").
  • Every backtest run costs 1 credit, taken atomically before the run; a run that errors
    gets its credit back.
  • An investor may use the scanner only when BOTH the global investor switch and their own
    scanner_enabled flag are on.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, Optional

from bson import ObjectId
from fastapi import HTTPException
from pymongo import ReturnDocument

from features.mongo_data import MongoData

SETTINGS_COLLECTION = "scanner_access_settings"
USAGE_COLLECTION = "scanner_credit_usage"
USERS_COLLECTION = "user_details"
DEFAULT_DAILY_CREDITS = 20
MAX_DAILY_CREDITS = 100_000
MAX_PORTFOLIOS = 100_000
CREDIT_MODES = ("daily", "one_time")
ONCE_KEY = "once"
PORTFOLIO_COLLECTION = "scanner_portfolio_settings"

IST = timezone(timedelta(hours=5, minutes=30))
_indexes_ready = False


def _db():
    global _indexes_ready
    db = MongoData()._db
    if not _indexes_ready:
        db[USAGE_COLLECTION].create_index([("user_id", 1), ("day", 1)], unique=True, name="user_day_uq")
        _indexes_ready = True
    return db


def ist_today() -> str:
    return datetime.now(IST).strftime("%Y-%m-%d")


def next_reset_iso() -> str:
    now = datetime.now(IST)
    nxt = (now + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
    return nxt.isoformat()


def get_settings(db=None) -> dict[str, Any]:
    db = db if db is not None else _db()
    doc = db[SETTINGS_COLLECTION].find_one({"_id": "global"}) or {}
    return {
        "daily_credits": int(doc.get("daily_credits", DEFAULT_DAILY_CREDITS) or 0),
        "credit_mode": doc.get("credit_mode") if doc.get("credit_mode") in CREDIT_MODES else "daily",
        "eod_score_enabled": bool(doc.get("eod_score_enabled", False)),
        "portfolio_menu_enabled": bool(doc.get("portfolio_menu_enabled", False)),
        "portfolio_limit_enabled": bool(doc.get("portfolio_limit_enabled", False)),
        "portfolio_limit": int(doc.get("portfolio_limit", 0) or 0),
        "investor_scanner_enabled": bool(doc.get("investor_scanner_enabled", False)),
        "updated_at": doc.get("updated_at"),
        "updated_by": doc.get("updated_by"),
    }


def update_settings(
    user: dict,
    daily_credits: Optional[int],
    investor_scanner_enabled: Optional[bool],
    credit_mode: Optional[str] = None,
    portfolio_limit_enabled: Optional[bool] = None,
    portfolio_limit: Optional[int] = None,
    eod_score_enabled: Optional[bool] = None,
    portfolio_menu_enabled: Optional[bool] = None,
) -> dict[str, Any]:
    require_manager(user)
    changes: dict[str, Any] = {"updated_at": datetime.now(timezone.utc), "updated_by": str(user.get("_id"))}
    if daily_credits is not None:
        changes["daily_credits"] = _valid_credits(daily_credits)
    if investor_scanner_enabled is not None:
        changes["investor_scanner_enabled"] = bool(investor_scanner_enabled)
    if eod_score_enabled is not None:
        changes["eod_score_enabled"] = bool(eod_score_enabled)
    if portfolio_menu_enabled is not None:
        changes["portfolio_menu_enabled"] = bool(portfolio_menu_enabled)
    if credit_mode is not None:
        changes["credit_mode"] = _valid_mode(credit_mode)
    if portfolio_limit_enabled is not None:
        changes["portfolio_limit_enabled"] = bool(portfolio_limit_enabled)
    if portfolio_limit is not None:
        changes["portfolio_limit"] = _valid_portfolios(portfolio_limit)
    db = _db()
    db[SETTINGS_COLLECTION].update_one({"_id": "global"}, {"$set": changes}, upsert=True)
    return get_settings(db)


def _valid_credits(value: Any) -> int:
    try:
        n = int(value)
    except (TypeError, ValueError):
        raise HTTPException(status_code=400, detail="Daily credits must be a whole number.")
    if n < 0 or n > MAX_DAILY_CREDITS:
        raise HTTPException(status_code=400, detail=f"Daily credits must be between 0 and {MAX_DAILY_CREDITS}.")
    return n


def _valid_mode(value: Any) -> str:
    if value not in CREDIT_MODES:
        raise HTTPException(status_code=400, detail="Credit mode must be 'daily' or 'one_time'.")
    return str(value)


def _valid_portfolios(value: Any) -> int:
    try:
        n = int(value)
    except (TypeError, ValueError):
        raise HTTPException(status_code=400, detail="Portfolio count must be a whole number.")
    if n < 0 or n > MAX_PORTFOLIOS:
        raise HTTPException(status_code=400, detail=f"Portfolio count must be between 0 and {MAX_PORTFOLIOS}.")
    return n


def is_unlimited(user: dict) -> bool:
    return bool(user.get("is_admin"))


def is_manager(user: dict) -> bool:
    return bool(user.get("is_admin")) or str(user.get("role") or "") == "subadmin"


def require_manager(user: dict) -> None:
    if not is_manager(user):
        raise HTTPException(status_code=403, detail="Only an admin or sub-admin can change scanner access.")


def menu_enabled(user: dict, settings: dict[str, Any]) -> bool:
    if str(user.get("role") or "") != "investor":
        return True
    return bool(settings["investor_scanner_enabled"]) and bool(user.get("scanner_enabled"))


def _own_credits(user: dict) -> Optional[int]:
    own = user.get("scanner_daily_credits")
    if own is None or own == "" or isinstance(own, bool):
        return None
    try:
        return int(own)
    except (TypeError, ValueError):
        return None


def credit_config(user: dict, settings: dict[str, Any]) -> dict[str, Any]:
    """The credits that apply to this user: their own figure replaces the global one."""
    own = _own_credits(user)
    if own is None:
        return {"mode": settings["credit_mode"], "amount": int(settings["daily_credits"]), "source": "global"}
    mode = user.get("scanner_credit_mode")
    return {"mode": mode if mode in CREDIT_MODES else settings["credit_mode"], "amount": own, "source": "user"}


def portfolio_config(user: dict, settings: dict[str, Any]) -> dict[str, Any]:
    """Portfolio cap that applies to this user. enabled=False means unlimited."""
    if "scanner_portfolio_limit_enabled" in user:
        return {
            "enabled": bool(user.get("scanner_portfolio_limit_enabled")),
            "count": int(user.get("scanner_portfolio_limit") or 0),
            "source": "user",
        }
    return {"enabled": settings["portfolio_limit_enabled"], "count": settings["portfolio_limit"], "source": "global"}


def menus(user: dict, settings: dict[str, Any]) -> dict[str, bool]:
    """Which extra scanner menus this user sees (their own switch replaces the global one)."""
    if is_unlimited(user) or str(user.get("role") or "") != "investor":
        return {"eod_score": True, "portfolio": True}
    return {
        "eod_score": bool(user["scanner_eod_enabled"]) if "scanner_eod_enabled" in user else settings["eod_score_enabled"],
        "portfolio": bool(user["scanner_portfolio_menu_enabled"]) if "scanner_portfolio_menu_enabled" in user else settings["portfolio_menu_enabled"],
    }


def daily_limit(user: dict, settings: dict[str, Any]) -> int:
    """Credits available in the current window (per day, or in total for one_time)."""
    return int(credit_config(user, settings)["amount"])


def _usage_key(user: dict, settings: dict[str, Any], day: str) -> str:
    return ONCE_KEY if credit_config(user, settings)["mode"] == "one_time" else day


def owner_scope(user: dict) -> Optional[str]:
    """None = sees every portfolio (admin); otherwise the user's own id (only what they added)."""
    return None if is_unlimited(user) else str(user.get("_id") or "none")


def check_strategy_access(user: dict, strategy_id: str) -> None:
    """404 when a saved strategy belongs to someone else (admins may open any)."""
    scope = owner_scope(user)
    if scope is None:
        return
    if not ObjectId.is_valid(strategy_id):
        raise HTTPException(status_code=404, detail="Portfolio not found")
    doc = _db()[PORTFOLIO_COLLECTION].find_one({"_id": ObjectId(strategy_id)}, {"owner_id": 1})
    if doc is not None and str(doc.get("owner_id") or "") != scope:
        raise HTTPException(status_code=404, detail="Portfolio not found")


def portfolio_count(db, user_id: str) -> int:
    return db[PORTFOLIO_COLLECTION].count_documents({"owner_id": user_id})


def _used_today(db, user_id: str, day: str) -> int:
    doc = db[USAGE_COLLECTION].find_one({"user_id": user_id, "day": day}, {"used": 1})
    return int((doc or {}).get("used", 0))


def status(user: dict) -> dict[str, Any]:
    db = _db()
    settings = get_settings(db)
    uid = str(user.get("_id") or "")
    day = ist_today()
    if is_unlimited(user):
        return {"unlimited": True, "menu_enabled": True, "daily_limit": None, "used": _used_today(db, uid, day),
                "remaining": None, "day": day, "resets_at": next_reset_iso(), "credit_mode": "daily",
                "portfolio_limit": None, "portfolio_count": portfolio_count(db, uid),
                "eod_score_enabled": True, "portfolio_menu_enabled": True}
    cfg = credit_config(user, settings)
    limit = cfg["amount"]
    one_time = cfg["mode"] == "one_time"
    used = _used_today(db, uid, ONCE_KEY if one_time else day)
    pf = portfolio_config(user, settings)
    mn = menus(user, settings)
    return {
        "unlimited": False,
        "eod_score_enabled": mn["eod_score"],
        "portfolio_menu_enabled": mn["portfolio"],
        "menu_enabled": menu_enabled(user, settings),
        "credit_mode": cfg["mode"],
        "daily_limit": limit,
        "used": used,
        "remaining": max(0, limit - used),
        "day": day,
        "resets_at": None if one_time else next_reset_iso(),
        "portfolio_limit": pf["count"] if pf["enabled"] else None,
        "portfolio_count": portfolio_count(db, uid),
    }


def check_portfolio_quota(user: dict) -> None:
    """Raise 403 when saving one more portfolio would exceed the user's cap."""
    if is_unlimited(user):
        return
    db = _db()
    pf = portfolio_config(user, get_settings(db))
    if not pf["enabled"]:
        return
    uid = str(user.get("_id") or "")
    if portfolio_count(db, uid) >= pf["count"]:
        raise HTTPException(
            status_code=403,
            detail=f"Portfolio limit reached ({pf['count']}). Delete a portfolio or ask your admin to raise the limit.",
        )


def consume(user: dict) -> Optional[dict[str, Any]]:
    """Take one credit for a backtest. Returns a ticket for refund(), or None for unlimited users.
    Raises 403 when the scanner is not enabled for an investor, 429 when today's credits are used up."""
    if is_unlimited(user):
        return None
    db = _db()
    settings = get_settings(db)
    if not menu_enabled(user, settings):
        raise HTTPException(status_code=403, detail="finEdge Scanner is not enabled for your account. Please contact your admin.")
    uid = str(user.get("_id") or "")
    if not uid:
        raise HTTPException(status_code=401, detail="Login required")
    cfg = credit_config(user, settings)
    limit = cfg["amount"]
    one_time = cfg["mode"] == "one_time"
    day = ONCE_KEY if one_time else ist_today()
    col = db[USAGE_COLLECTION]
    col.update_one({"user_id": uid, "day": day}, {"$setOnInsert": {"used": 0, "created_at": datetime.now(timezone.utc)}}, upsert=True)
    doc = col.find_one_and_update(
        {"user_id": uid, "day": day, "used": {"$lt": limit}},
        {"$inc": {"used": 1}, "$set": {"updated_at": datetime.now(timezone.utc)}},
        return_document=ReturnDocument.AFTER,
    )
    if not doc:
        raise HTTPException(
            status_code=429,
            detail=(
                f"Your backtest credits are used up ({limit}/{limit}). Please contact your admin for more."
                if one_time else
                f"Today's backtest credits are used up ({limit}/{limit}). "
                "Credits reset at 12:00 AM IST — you can run a backtest again after that."
            ),
        )
    return {"user_id": uid, "day": day, "limit": limit, "used": int(doc["used"]), "one_time": one_time}


def refund(ticket: Optional[dict[str, Any]]) -> None:
    """Give back the credit of a run that failed."""
    if not ticket:
        return
    _db()[USAGE_COLLECTION].update_one(
        {"user_id": ticket["user_id"], "day": ticket["day"], "used": {"$gt": 0}},
        {"$inc": {"used": -1}, "$set": {"updated_at": datetime.now(timezone.utc)}},
    )


def ticket_summary(ticket: Optional[dict[str, Any]]) -> dict[str, Any]:
    if not ticket:
        return {"unlimited": True}
    return {"unlimited": False, "daily_limit": ticket["limit"], "used": ticket["used"],
            "remaining": max(0, ticket["limit"] - ticket["used"]),
            "resets_at": None if ticket.get("one_time") else next_reset_iso(), "credit_mode": "one_time" if ticket.get("one_time") else "daily"}


# ── per-user settings (investors / users managed by an admin or sub-admin) ──────

def _managed_user(db, manager: dict, user_id: str) -> dict:
    require_manager(manager)
    doc = db[USERS_COLLECTION].find_one({"_id": ObjectId(user_id)}) if ObjectId.is_valid(user_id) else None
    if not doc:
        raise HTTPException(status_code=404, detail="User not found")
    # a sub-admin manages only the investors they created; an admin manages everyone
    # (including sub-admins' own credits — a sub-admin can never change their own)
    if not manager.get("is_admin") and (
        str(doc.get("created_by")) != str(manager.get("_id")) or str(doc.get("role") or "") != "investor"
    ):
        raise HTTPException(status_code=404, detail="User not found")
    return doc


def user_access_view(db, doc: dict, settings: dict[str, Any], day: str) -> dict[str, Any]:
    uid = str(doc["_id"])
    own = _own_credits(doc)
    cfg = credit_config(doc, settings)
    pf = portfolio_config(doc, settings)
    return {
        "user_id": uid,
        "name": doc.get("name", ""),
        "mobile": doc.get("mobile", ""),
        "role": str(doc.get("role") or ""),
        "is_active": bool(doc.get("is_active", True)),
        "scanner_enabled": bool(doc.get("scanner_enabled", False)),
        "scanner_daily_credits": own,
        "scanner_credit_mode": doc.get("scanner_credit_mode") if own is not None and doc.get("scanner_credit_mode") in CREDIT_MODES else None,
        "effective_daily_credits": cfg["amount"],
        "effective_credit_mode": cfg["mode"],
        "credits_source": cfg["source"],
        "used_today": _used_today(db, uid, _usage_key(doc, settings, day)),
        "scanner_portfolio_limit_enabled": doc.get("scanner_portfolio_limit_enabled") if "scanner_portfolio_limit_enabled" in doc else None,
        "scanner_portfolio_limit": int(doc.get("scanner_portfolio_limit") or 0) if "scanner_portfolio_limit_enabled" in doc else None,
        "effective_portfolio_enabled": pf["enabled"],
        "effective_portfolio_limit": pf["count"],
        "portfolio_source": pf["source"],
        "portfolio_count": portfolio_count(db, uid),
        "scanner_eod_enabled": doc.get("scanner_eod_enabled") if "scanner_eod_enabled" in doc else None,
        "scanner_portfolio_menu_enabled": doc.get("scanner_portfolio_menu_enabled") if "scanner_portfolio_menu_enabled" in doc else None,
        "effective_eod_enabled": menus(doc, settings)["eod_score"],
        "effective_portfolio_menu_enabled": menus(doc, settings)["portfolio"],
    }


def list_managed(manager: dict) -> dict[str, Any]:
    """Investors the caller manages, and — for an admin — every sub-admin too (their credits are
    set by the admin; a sub-admin cannot change their own)."""
    require_manager(manager)
    db = _db()
    settings = get_settings(db)
    query: dict[str, Any] = {"role": "investor"}
    if not manager.get("is_admin"):
        query["created_by"] = str(manager.get("_id"))
    day = ist_today()
    users = [user_access_view(db, d, settings, day) for d in db[USERS_COLLECTION].find(query)]
    subadmins: list[dict[str, Any]] = []
    if manager.get("is_admin"):
        counts: dict[str, int] = {}
        for d in db[USERS_COLLECTION].find({"role": "investor"}, {"created_by": 1}):
            counts[str(d.get("created_by") or "")] = counts.get(str(d.get("created_by") or ""), 0) + 1
        for d in db[USERS_COLLECTION].find({"role": "subadmin"}).sort("name", 1):
            view = user_access_view(db, d, settings, day)
            view["investor_count"] = counts.get(view["user_id"], 0)
            subadmins.append(view)
    return {"settings": settings, "users": users, "subadmins": subadmins, "is_admin": bool(manager.get("is_admin"))}


def update_user(
    manager: dict,
    user_id: str,
    scanner_enabled: Optional[bool],
    daily_credits: Any = ...,
    clear_credits: bool = False,
    credit_mode: Optional[str] = None,
    portfolio_limit_enabled: Optional[bool] = None,
    portfolio_limit: Optional[int] = None,
    clear_portfolio: bool = False,
    eod_score_enabled: Optional[bool] = None,
    portfolio_menu_enabled: Optional[bool] = None,
    clear_menus: bool = False,
) -> dict[str, Any]:
    """Set this user's own config. clear_credits / clear_portfolio drop it, so the global value applies."""
    db = _db()
    doc = _managed_user(db, manager, user_id)
    sets: dict[str, Any] = {}
    unsets: dict[str, Any] = {}
    if scanner_enabled is not None:
        sets["scanner_enabled"] = bool(scanner_enabled)
    if clear_credits:
        unsets["scanner_daily_credits"] = ""
        unsets["scanner_credit_mode"] = ""
    else:
        if daily_credits is not ... and daily_credits is not None:
            sets["scanner_daily_credits"] = _valid_credits(daily_credits)
        if credit_mode is not None:
            sets["scanner_credit_mode"] = _valid_mode(credit_mode)
    if clear_portfolio:
        unsets["scanner_portfolio_limit_enabled"] = ""
        unsets["scanner_portfolio_limit"] = ""
    else:
        if portfolio_limit_enabled is not None:
            sets["scanner_portfolio_limit_enabled"] = bool(portfolio_limit_enabled)
        if portfolio_limit is not None:
            sets["scanner_portfolio_limit"] = _valid_portfolios(portfolio_limit)
    if clear_menus:
        unsets["scanner_eod_enabled"] = ""
        unsets["scanner_portfolio_menu_enabled"] = ""
    else:
        if eod_score_enabled is not None:
            sets["scanner_eod_enabled"] = bool(eod_score_enabled)
        if portfolio_menu_enabled is not None:
            sets["scanner_portfolio_menu_enabled"] = bool(portfolio_menu_enabled)
    update: dict[str, Any] = {}
    if sets:
        update["$set"] = sets
    if unsets:
        update["$unset"] = unsets
    if update:
        db[USERS_COLLECTION].update_one({"_id": doc["_id"]}, update)
        doc = db[USERS_COLLECTION].find_one({"_id": doc["_id"]}) or doc
    return user_access_view(db, doc, get_settings(db), ist_today())

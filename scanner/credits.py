"""
credits.py
──────────
Daily backtest credits and investor access for finEdge Scanner, stored in Mongo
(stock_data, same DB as user_details):

  scanner_access_settings  {_id: "global", daily_credits: 20, investor_scanner_enabled: false}
  scanner_credit_usage     {user_id, day: "YYYY-MM-DD" (IST), used, updated_at}   unique (user_id, day)
  user_details             + scanner_daily_credits (int, optional)  + scanner_enabled (bool, investors)

Rules
  • Admin (user_details.is_admin) is unlimited and never charged.
  • Everyone else gets  max(global daily_credits, user's scanner_daily_credits)  per IST day;
    the count starts again at 00:00 IST (a new `day` key — nothing has to be reset by a job).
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
        "investor_scanner_enabled": bool(doc.get("investor_scanner_enabled", False)),
        "updated_at": doc.get("updated_at"),
        "updated_by": doc.get("updated_by"),
    }


def update_settings(user: dict, daily_credits: Optional[int], investor_scanner_enabled: Optional[bool]) -> dict[str, Any]:
    require_manager(user)
    changes: dict[str, Any] = {"updated_at": datetime.now(timezone.utc), "updated_by": str(user.get("_id"))}
    if daily_credits is not None:
        changes["daily_credits"] = _valid_credits(daily_credits)
    if investor_scanner_enabled is not None:
        changes["investor_scanner_enabled"] = bool(investor_scanner_enabled)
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


def daily_limit(user: dict, settings: dict[str, Any]) -> int:
    own = user.get("scanner_daily_credits")
    try:
        own_n = int(own) if own is not None and own != "" else 0
    except (TypeError, ValueError):
        own_n = 0
    return max(int(settings["daily_credits"]), own_n)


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
                "remaining": None, "day": day, "resets_at": next_reset_iso()}
    limit = daily_limit(user, settings)
    used = _used_today(db, uid, day)
    return {
        "unlimited": False,
        "menu_enabled": menu_enabled(user, settings),
        "daily_limit": limit,
        "used": used,
        "remaining": max(0, limit - used),
        "day": day,
        "resets_at": next_reset_iso(),
    }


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
    limit = daily_limit(user, settings)
    day = ist_today()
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
                f"Today's backtest credits are used up ({limit}/{limit}). "
                "Credits reset at 12:00 AM IST — you can run a backtest again after that."
            ),
        )
    return {"user_id": uid, "day": day, "limit": limit, "used": int(doc["used"])}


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
            "remaining": max(0, ticket["limit"] - ticket["used"]), "resets_at": next_reset_iso()}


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
    own = doc.get("scanner_daily_credits")
    return {
        "user_id": uid,
        "name": doc.get("name", ""),
        "mobile": doc.get("mobile", ""),
        "role": str(doc.get("role") or ""),
        "is_active": bool(doc.get("is_active", True)),
        "scanner_enabled": bool(doc.get("scanner_enabled", False)),
        "scanner_daily_credits": int(own) if isinstance(own, (int, float)) else None,
        "effective_daily_credits": daily_limit(doc, settings),
        "used_today": _used_today(db, uid, day),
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


def update_user(manager: dict, user_id: str, scanner_enabled: Optional[bool], daily_credits: Any = ..., clear_credits: bool = False) -> dict[str, Any]:
    db = _db()
    doc = _managed_user(db, manager, user_id)
    sets: dict[str, Any] = {}
    unsets: dict[str, Any] = {}
    if scanner_enabled is not None:
        sets["scanner_enabled"] = bool(scanner_enabled)
    if clear_credits:
        unsets["scanner_daily_credits"] = ""
    elif daily_credits is not ... and daily_credits is not None:
        sets["scanner_daily_credits"] = _valid_credits(daily_credits)
    update: dict[str, Any] = {}
    if sets:
        update["$set"] = sets
    if unsets:
        update["$unset"] = unsets
    if update:
        db[USERS_COLLECTION].update_one({"_id": doc["_id"]}, update)
        doc = db[USERS_COLLECTION].find_one({"_id": doc["_id"]}) or doc
    return user_access_view(db, doc, get_settings(db), ist_today())

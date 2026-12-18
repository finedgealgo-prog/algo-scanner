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

import re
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


def _parse_reset(reset: Optional[str]) -> tuple[int, int]:
    """"HH:MM" (IST) -> (hour, minute); anything invalid is midnight."""
    try:
        h, m = str(reset or "00:00").split(":")
        h, m = int(h), int(m)
        if 0 <= h <= 23 and 0 <= m <= 59:
            return h, m
    except (TypeError, ValueError):
        pass
    return 0, 0


def ist_today(reset: Optional[str] = "00:00") -> str:
    """The usage window a credit belongs to: the IST date, moved back a day until `reset` (IST, HH:MM) has passed."""
    h, m = _parse_reset(reset)
    now = datetime.now(IST)
    if (now.hour, now.minute) < (h, m):
        now -= timedelta(days=1)
    return now.strftime("%Y-%m-%d")


def next_reset_iso(reset: Optional[str] = "00:00") -> str:
    h, m = _parse_reset(reset)
    now = datetime.now(IST)
    nxt = now.replace(hour=h, minute=m, second=0, microsecond=0)
    if nxt <= now:
        nxt += timedelta(days=1)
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


def _plan_scanner(user: dict) -> Optional[dict[str, Any]]:
    """The scanner settings of the user's subscription plan (Admin → Subscription Plans → finEdge Scanner).
    Applies to plain users only (free plan included) — admins, sub-admins and investors have their own
    rules. None when the plan has no scanner settings saved yet (older plans): behaviour is unchanged."""
    if is_manager(user) or str(user.get("role") or "") == "investor":
        return None
    try:
        # the user's finEdge Scanner plan (Admin → Subscription Plans → product "finEdge Scanner"): their active
        # scanner subscription, else Scanner Free. Falls back to the Simulator plan if no scanner plan exists.
        from shared.plans.service import SIM_PRODUCT_SCANNER, resolve_user_plan_for
        uid = str(user.get("_id") or "")
        plan = resolve_user_plan_for(uid, SIM_PRODUCT_SCANNER) or {}
        if "scanner_enabled" not in plan:
            from features.sim_plans import resolve_user_plan
            plan = resolve_user_plan(uid) or {}
    except Exception:
        return None
    if "scanner_enabled" not in plan:
        return None
    # a free user inside a running free trial gets the trialled plan's trial limits
    if str(plan.get("slug") or "").endswith("free"):
        try:
            trial = _active_trial(str(user.get("_id") or ""))
            overlay = _trial_overlay(plan, trial) if trial else None
            if overlay:
                return overlay
        except Exception:
            pass
    return plan


TRIALS_COLLECTION = "scanner_trials"   # {user_id, plan_id, plan_name, started_at, expires_at (UTC ISO)}


def _trial_plan_on(plan_id: Any) -> bool:
    """A trial only counts while the admin still has it switched on: the plan must exist, be active and have
    its free trial enabled. Switching it off (or deleting the plan) ends every running trial at once, exactly
    like the trial days running out."""
    from shared.plans.service import _sim_find_plan
    plan = _sim_find_plan(str(plan_id)) or {}
    return bool(plan.get("is_active") and plan.get("scanner_trial_enabled"))


def _active_trial(user_id: str) -> Optional[dict[str, Any]]:
    now = datetime.now(timezone.utc).isoformat()
    for row in _db()[TRIALS_COLLECTION].find({"user_id": user_id, "expires_at": {"$gt": now}}).sort("expires_at", -1):
        if _trial_plan_on(row.get("plan_id")):
            return row
    return None


def _trial_overlay(plan: dict[str, Any], trial: dict[str, Any]) -> Optional[dict[str, Any]]:
    """The free plan's settings with the trialled plan's TRIAL limits laid over them."""
    from shared.plans.service import _sim_find_plan
    src = _sim_find_plan(trial.get("plan_id")) or {}
    if not (src.get("scanner_trial_enabled") and src.get("is_active")):
        return None   # the admin switched the trial off meanwhile
    pf = int(src.get("scanner_trial_portfolio_limit", 1))
    return {
        **plan,
        "scanner_enabled": True,
        "scanner_backtest_enabled": bool(src.get("scanner_trial_backtest_enabled", True)),
        "scanner_credit_mode": "daily",
        "scanner_daily_credits": max(0, int(src.get("scanner_trial_daily_credits") or 0)),
        "scanner_all_formulas": bool(src.get("scanner_trial_all_formulas")),
        "scanner_allowed_formulas": list(src.get("scanner_trial_allowed_formulas") or []),
        "scanner_eod_enabled": bool(src.get("scanner_trial_eod_enabled", True)),
        "scanner_portfolio_menu_enabled": pf != 0,
        "scanner_portfolio_limit": -1 if pf < 0 else pf,
    }


def menu_enabled(user: dict, settings: dict[str, Any]) -> bool:
    if str(user.get("role") or "") != "investor":
        plan = _plan_scanner(user)
        return bool(plan["scanner_enabled"]) if plan else True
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
        plan = _plan_scanner(user)
        if plan:
            mode = plan.get("scanner_credit_mode")
            return {"mode": mode if mode in CREDIT_MODES else "daily",
                    "amount": max(0, int(plan.get("scanner_daily_credits") or 0)), "source": "plan",
                    "reset": str(plan.get("scanner_reset_time") or "00:00")}
        return {"mode": settings["credit_mode"], "amount": int(settings["daily_credits"]), "source": "global", "reset": "00:00"}
    mode = user.get("scanner_credit_mode")
    return {"mode": mode if mode in CREDIT_MODES else settings["credit_mode"], "amount": own, "source": "user", "reset": "00:00"}


def portfolio_config(user: dict, settings: dict[str, Any]) -> dict[str, Any]:
    """Portfolio cap that applies to this user. enabled=False means unlimited."""
    if "scanner_portfolio_limit_enabled" in user:
        return {
            "enabled": bool(user.get("scanner_portfolio_limit_enabled")),
            "count": int(user.get("scanner_portfolio_limit") or 0),
            "source": "user",
        }
    plan = _plan_scanner(user)
    if plan:
        cap = int(plan.get("scanner_portfolio_limit", -1))
        return {"enabled": cap >= 0, "count": max(0, cap), "source": "plan"}
    return {"enabled": settings["portfolio_limit_enabled"], "count": settings["portfolio_limit"], "source": "global"}


def menus(user: dict, settings: dict[str, Any]) -> dict[str, bool]:
    """Which extra scanner menus this user sees (their own switch replaces the global one)."""
    if is_unlimited(user) or str(user.get("role") or "") != "investor":
        plan = _plan_scanner(user)
        if plan:
            return {"eod_score": bool(plan.get("scanner_eod_enabled", True)), "portfolio": bool(plan.get("scanner_portfolio_menu_enabled", True))}
        return {"eod_score": True, "portfolio": True}
    return {
        "eod_score": bool(user["scanner_eod_enabled"]) if "scanner_eod_enabled" in user else settings["eod_score_enabled"],
        "portfolio": bool(user["scanner_portfolio_menu_enabled"]) if "scanner_portfolio_menu_enabled" in user else settings["portfolio_menu_enabled"],
    }


def backtest_enabled(user: dict) -> bool:
    """Whether the user's plan includes running backtests (plan users only; everyone else: yes)."""
    plan = _plan_scanner(user)
    return bool(plan.get("scanner_backtest_enabled", True)) if plan else True


DEFAULT_FORMULAS = ["6 Month Performance", "1 Year Performance", "1 Month Volatility"]
_ENGINE_METRIC_RE = re.compile(r"\b(\d+)\s+(Day|Week|Month|Year)s?\s+(Performance|Volatility)\b", re.I)
_LABEL_METRIC_RE = re.compile(r"\b(\d+)([DWMY])\s+Price\s+(Return|Volatility)\b", re.I)
_UNIT = {"D": "Day", "W": "Week", "M": "Month", "Y": "Year"}


def formula_metrics(formula: Any) -> set[str]:
    """Every metric a scoring formula uses, as engine names ("6 Month Performance"); screen names ("6M Price Return") too."""
    text = str(formula or "")
    out = {f"{n} {u.capitalize()} {k.capitalize()}" for n, u, k in _ENGINE_METRIC_RE.findall(text)}
    out |= {f"{n} {_UNIT[u.upper()]} {'Performance' if k.lower() == 'return' else 'Volatility'}" for n, u, k in _LABEL_METRIC_RE.findall(text)}
    return out


def formula_config(user: dict) -> dict[str, Any]:
    """{all, allowed}: all=True means every formula metric is open; otherwise only the `allowed` metrics."""
    plan = _plan_scanner(user)
    if not plan or plan.get("scanner_all_formulas", True):
        return {"all": True, "allowed": []}
    allowed = plan.get("scanner_allowed_formulas")
    return {"all": False, "allowed": list(allowed) if isinstance(allowed, list) else list(DEFAULT_FORMULAS)}


def check_formulas(user: dict, *formulas: Any) -> None:
    """403 when a formula uses a metric the user's plan does not include."""
    if is_unlimited(user):
        return
    cfg = formula_config(user)
    if cfg["all"]:
        return
    allowed = {a.lower() for a in cfg["allowed"]}
    blocked = sorted({m for f in formulas for m in formula_metrics(f) if m.lower() not in allowed})
    if blocked:
        raise HTTPException(
            status_code=403,
            detail=f"Your plan does not include: {', '.join(blocked)}. Allowed: {', '.join(cfg['allowed']) or 'none'}. Upgrade your plan to use every formula.",
        )


def daily_limit(user: dict, settings: dict[str, Any]) -> int:
    """Credits available in the current window (per day, or in total for one_time)."""
    return int(credit_config(user, settings)["amount"])


def _usage_key(user: dict, settings: dict[str, Any], day: str) -> str:
    return ONCE_KEY if credit_config(user, settings)["mode"] == "one_time" else day


def owner_scope(user: dict) -> Optional[str]:
    """None = sees every portfolio (admin); otherwise the user's own id (only what they added)."""
    return None if is_unlimited(user) else str(user.get("_id") or "none")


def check_strategy_access(user: dict, strategy_id: str, allow_locked: bool = False) -> None:
    """404 when a saved strategy belongs to someone else (admins may open any); 403 when it is locked by the
    user's plan limit (allow_locked=True lets the user still delete it)."""
    scope = owner_scope(user)
    if scope is None:
        return
    if not ObjectId.is_valid(strategy_id):
        raise HTTPException(status_code=404, detail="Portfolio not found")
    doc = _db()[PORTFOLIO_COLLECTION].find_one({"_id": ObjectId(strategy_id)}, {"owner_id": 1})
    if doc is not None and str(doc.get("owner_id") or "") != scope:
        raise HTTPException(status_code=404, detail="Portfolio not found")
    if not allow_locked and doc is not None and str(strategy_id) in locked_strategy_ids(user):
        raise HTTPException(status_code=403, detail="This portfolio is locked on your current plan. Upgrade to open it, or delete it.")


def locked_strategy_ids(user: dict) -> set[str]:
    """Saved portfolios the user owns but may NOT use any more, because their plan now allows fewer than they
    saved (e.g. 8 made during the free trial, Free allows 1). The oldest ones stay open; the rest are locked.
    Enforced here on the server — what a locked portfolio contains is never sent to the browser."""
    if is_unlimited(user):
        return set()
    db = _db()
    settings = get_settings(db)
    if not menus(user, settings)["portfolio"]:
        cap = 0
    else:
        pf = portfolio_config(user, settings)
        if not pf["enabled"]:
            return set()
        cap = max(0, int(pf["count"]))
    ids = [str(d["_id"]) for d in db[PORTFOLIO_COLLECTION].find({"owner_id": str(user.get("_id") or "")}, {"_id": 1}).sort("_id", 1)]
    return set(ids[cap:])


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
                "eod_score_enabled": True, "portfolio_menu_enabled": True,
                "backtest_enabled": True, "all_formulas": True, "allowed_formulas": []}
    cfg = credit_config(user, settings)
    limit = cfg["amount"]
    one_time = cfg["mode"] == "one_time"
    day = ist_today(cfg["reset"])
    used = _used_today(db, uid, ONCE_KEY if one_time else day)
    fm = formula_config(user)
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
        "resets_at": None if one_time else next_reset_iso(cfg["reset"]),
        "reset_time": cfg["reset"],
        "backtest_enabled": backtest_enabled(user),
        "all_formulas": fm["all"],
        "allowed_formulas": fm["allowed"],
        "portfolio_limit": pf["count"] if pf["enabled"] else None,
        "portfolio_count": portfolio_count(db, uid),
        "portfolio_locked": len(locked_strategy_ids(user)),
        "trial": trial_info(uid),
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
    if not backtest_enabled(user):
        raise HTTPException(status_code=403, detail="Backtest is not included in your plan. Upgrade your plan to run backtests.")
    uid = str(user.get("_id") or "")
    if not uid:
        raise HTTPException(status_code=401, detail="Login required")
    cfg = credit_config(user, settings)
    limit = cfg["amount"]
    one_time = cfg["mode"] == "one_time"
    day = ONCE_KEY if one_time else ist_today(cfg["reset"])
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
    return {"user_id": uid, "day": day, "limit": limit, "used": int(doc["used"]), "one_time": one_time, "reset": cfg["reset"]}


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
            "resets_at": None if ticket.get("one_time") else next_reset_iso(ticket.get("reset")), "credit_mode": "one_time" if ticket.get("one_time") else "daily"}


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


# ── free trial ────────────────────────────────────────────────────────────────
def trial_info(user_id: str) -> dict[str, Any]:
    """{active, plan_name, expires_at, days_left, used_plan_ids} for the plans page and status()."""
    col = _db()[TRIALS_COLLECTION]
    rows = list(col.find({"user_id": user_id}, {"plan_id": 1, "plan_name": 1, "expires_at": 1}))
    now = datetime.now(timezone.utc)
    live = None
    for r in rows:
        try:
            exp = datetime.fromisoformat(r["expires_at"])
        except Exception:
            continue
        if exp > now and _trial_plan_on(r.get("plan_id")) and (live is None or exp > live[1]):
            live = (r, exp)
    out: dict[str, Any] = {"active": live is not None, "used_plan_ids": [str(r["plan_id"]) for r in rows]}
    if live is None and rows:   # the last trial has ended
        last = max(rows, key=lambda r: str(r.get("expires_at") or ""))
        out.update(expired=True, expired_plan_name=last.get("plan_name"), expired_at=last.get("expires_at"))
    if live:
        out.update(plan_id=str(live[0]["plan_id"]), plan_name=live[0].get("plan_name"), expires_at=live[0]["expires_at"],
                   days_left=max(1, -(-int((live[1] - now).total_seconds()) // 86400)))
    return out

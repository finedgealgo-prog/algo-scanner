"""Per-user backtest history: the setup of every backtest a user ran, so it can be viewed and re-run.

  scanner_backtest_history   {user_id, name, form (the Backtest Setup as the UI holds it), summary,
                              result_z (the backtest result, JSON + zlib), created_at}

The saved RESULT lives HISTORY_HOURS (6 h) and is then deleted (purge_expired); the setup (form + summary)
stays so the user can still view it and run it again. Re-opening a result shows it without running
(or charging) the backtest again.
"""
from __future__ import annotations

import json
import zlib

from datetime import datetime, timedelta, timezone
from typing import Any

from bson import Binary, ObjectId
from features.mongo_data import MongoData

COLLECTION = "scanner_backtest_history"
KEEP_PER_USER = 100
HISTORY_HOURS = 6
MAX_RESULT_BYTES = 12 * 1024 * 1024  # Mongo documents are limited to 16 MB
_ready = False


def _col():
    global _ready
    col = MongoData()._db[COLLECTION]
    if not _ready:
        col.create_index([("user_id", 1), ("created_at", -1)], name="user_created")
        try:
            col.drop_index("ttl_created")  # older versions deleted the whole item after 6 h
        except Exception:
            pass
        col.create_index([("created_at", 1)], name="created_idx")
        _ready = True
    return col


def purge_expired() -> int:
    """Drop the saved results older than HISTORY_HOURS; the backtest setups are kept."""
    cutoff = datetime.now(timezone.utc) - timedelta(hours=HISTORY_HOURS)
    res = _col().update_many(
        {"created_at": {"$lt": cutoff}, "has_result": True},
        {"$unset": {"result_z": ""}, "$set": {"has_result": False, "result_expired": True}},
    )
    return res.modified_count


def _uid(user: dict[str, Any]) -> str:
    return str(user.get("_id") or "")


def add(user: dict[str, Any], form: dict[str, Any], summary: dict[str, Any] | None = None, result: dict[str, Any] | None = None) -> dict[str, Any]:
    col = _col()
    purge_expired()
    uid = _uid(user)
    doc = {
        "user_id": uid,
        "name": str(form.get("strategy_name") or "").strip(),
        "form": form,
        "summary": summary or {},
        "created_at": datetime.now(timezone.utc),
    }
    if result:
        blob = zlib.compress(json.dumps(result, default=str).encode("utf-8"), 6)
        if len(blob) <= MAX_RESULT_BYTES:
            doc["result_z"] = Binary(blob)
            doc["has_result"] = True
    res = col.insert_one(doc)
    stale = [d["_id"] for d in col.find({"user_id": uid}, {"_id": 1}).sort("created_at", -1).skip(KEEP_PER_USER)]
    if stale:
        col.delete_many({"_id": {"$in": stale}})
    return {"id": str(res.inserted_id)}


def _aware(dt: datetime) -> datetime:
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def _out(d: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": str(d["_id"]),
        "name": d.get("name") or "",
        "form": d.get("form") or {},
        "summary": d.get("summary") or {},
        "has_result": bool(d.get("has_result")),
        "expired": bool(d.get("result_expired")) or (d.get("created_at") is not None and datetime.now(timezone.utc) > _aware(d["created_at"]) + timedelta(hours=HISTORY_HOURS)),
        "expires_at": (_aware(d["created_at"]) + timedelta(hours=HISTORY_HOURS)).isoformat() if d.get("created_at") else None,
        "created_at": d["created_at"].isoformat() if d.get("created_at") else None,
    }


def get(user: dict[str, Any], item_id: str) -> dict[str, Any] | None:
    """One item with its saved result (None when it is gone: expired, deleted or not the user's)."""
    try:
        oid = ObjectId(item_id)
    except Exception:
        return None
    purge_expired()
    d = _col().find_one({"_id": oid, "user_id": _uid(user)})
    if not d:
        return None
    out = _out(d)
    out["result"] = json.loads(zlib.decompress(bytes(d["result_z"])).decode("utf-8")) if d.get("result_z") else None
    return out


def listing(user: dict[str, Any]) -> list[dict[str, Any]]:
    purge_expired()
    return [_out(d) for d in _col().find({"user_id": _uid(user)}, {"result_z": 0}).sort("created_at", -1).limit(KEEP_PER_USER)]


def remove(user: dict[str, Any], item_id: str) -> bool:
    try:
        oid = ObjectId(item_id)
    except Exception:
        return False
    return _col().delete_one({"_id": oid, "user_id": _uid(user)}).deleted_count > 0

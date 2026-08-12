"""
live_chain_daily_archive.py
-----------------------------
Daily archive step for the admin-toggled Live Option Chain Collector
(live_chain_snapshot_collector.py). That collector writes every ~60s during
its active window into option_chain_historical_data + option_chain_index_spot
— left unchecked those grow forever (option_chain_index_spot alone reached
1.75M docs / ~400MB before being manually cleared). This module runs once a
day right after the collector stops: verify no minute in the window was
missed, export that day's rows to Parquet, then delete them from Mongo so
the collection stays bounded while full history survives on disk.

Same-day archive is what was asked for (collector stops ~15:40 IST, this
runs immediately after) — worth knowing if anything downstream ever needs
"yesterday's close" out of option_chain_index_spot specifically (see
shared/features/execution_socket.py's previous-session-close lookups): once
this runs, today's rows are gone from Mongo by end of day, not just
end of retention window. Not an issue today (that lookup already tolerates
gaps by walking back further), but the place to widen the buffer if it
ever becomes one.

Both collections are scoped strictly to the collector's own rows via the
tags sync_live_option_chain_snapshot() writes them with — option_chain_
historical_data is written *only* by this collector so day-range alone is
enough there, but option_chain_index_spot is shared with the always-on live
tick dispatcher (live_tick_dispatcher.py, source="kite_live"/"dhan_live",
real broker token ids). This module only ever touches rows tagged
source LIKE "live_%" and token LIKE "LIVE_%" (the collector's own markers,
set in scanner/service.py's sync_live_option_chain_snapshot) — the tick
dispatcher's rows for the same day are left alone.
"""

from __future__ import annotations

import logging
import os
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pandas as pd
from bson import ObjectId

from features.mongo_data import MongoData

log = logging.getLogger(__name__)

_IST = timezone(timedelta(hours=5, minutes=30))
_WINDOW_START = (9, 16)
_WINDOW_END = (15, 40)

PARQUET_DIR = Path(__file__).resolve().parent.parent / "parquet_data" / "live_option_chain"
BATCH_SIZE = 20_000

# Only the collector's own rows — see module docstring.
_COLLECTOR_ROW_FILTER = {
    "source": {"$regex": "^live_"},
    "token": {"$regex": "^LIVE_"},
}

_COLLECTIONS = {
    "option_chain_historical_data": {"timestamp_col": "timestamp", "sort_cols": ["underlying", "expiry", "strike", "type", "timestamp"]},
    "option_chain_index_spot": {"timestamp_col": "timestamp", "sort_cols": ["underlying", "timestamp"]},
}


def _day_filter(day: date) -> dict:
    start = f"{day.isoformat()}T00:00:00"
    end = f"{(day + timedelta(days=1)).isoformat()}T00:00:00"
    return {"timestamp": {"$gte": start, "$lt": end}}


def check_missing_minutes(db: MongoData, day: date) -> list[str]:
    """Every expected minute in [09:16, 15:40] IST that has zero
    option_chain_index_spot rows for this collector on `day`."""
    col = db._db["option_chain_index_spot"]
    query = {**_day_filter(day), **_COLLECTOR_ROW_FILTER}
    seen_minutes = {
        str(ts)[11:16]
        for ts in col.distinct("timestamp", query)
    }

    expected: list[str] = []
    cur = datetime.combine(day, datetime.min.time()).replace(hour=_WINDOW_START[0], minute=_WINDOW_START[1])
    end = datetime.combine(day, datetime.min.time()).replace(hour=_WINDOW_END[0], minute=_WINDOW_END[1])
    while cur <= end:
        expected.append(cur.strftime("%H:%M"))
        cur += timedelta(minutes=1)

    missing = [m for m in expected if m not in seen_minutes]
    return missing


def _export_and_delete_collection(db: MongoData, collection_name: str, day: date) -> dict[str, Any]:
    cfg = _COLLECTIONS[collection_name]
    col = db._db[collection_name]
    query = {**_day_filter(day), **_COLLECTOR_ROW_FILTER}

    t0 = time.time()
    cursor = col.find(query).batch_size(BATCH_SIZE)
    docs: list[dict] = []
    ids: list[ObjectId] = []
    for doc in cursor:
        ids.append(doc.pop("_id"))
        docs.append(doc)

    if not docs:
        log.info("[LIVE CHAIN ARCHIVE] %s %s: no collector rows found — nothing to archive", collection_name, day)
        return {"collection": collection_name, "rows": 0, "deleted": 0}

    df = pd.DataFrame(docs)
    df = df.sort_values(cfg["sort_cols"]).reset_index(drop=True)

    out_dir = PARQUET_DIR / collection_name
    out_dir.mkdir(parents=True, exist_ok=True)
    target = out_dir / f"date={day.isoformat()}.parquet"
    tmp = target.with_suffix(target.suffix + ".tmp")
    df.to_parquet(tmp, engine="pyarrow", compression="zstd", index=False)
    os.replace(tmp, target)

    exported = len(df)
    deleted = 0
    for i in range(0, len(ids), BATCH_SIZE):
        chunk = ids[i:i + BATCH_SIZE]
        result = col.delete_many({"_id": {"$in": chunk}})
        deleted += result.deleted_count

    elapsed = round(time.time() - t0, 2)
    log.info(
        "[LIVE CHAIN ARCHIVE] %s %s: exported=%d deleted=%d -> %s (%.2fs)",
        collection_name, day, exported, deleted, target, elapsed,
    )
    return {"collection": collection_name, "rows": exported, "deleted": deleted, "path": str(target)}


def archive_day(day: date) -> dict[str, Any]:
    """Verify + export + delete one day's collector rows. Call this once,
    right after live_chain_snapshot_collector.collector.stop()."""
    db = MongoData()
    try:
        missing = check_missing_minutes(db, day)
        if missing:
            log.warning(
                "[LIVE CHAIN ARCHIVE] %s: %d/%d expected minutes missing (window %02d:%02d-%02d:%02d IST): %s",
                day, len(missing),
                (_WINDOW_END[0] * 60 + _WINDOW_END[1]) - (_WINDOW_START[0] * 60 + _WINDOW_START[1]) + 1,
                *_WINDOW_START, *_WINDOW_END,
                missing if len(missing) <= 20 else missing[:20] + ["..."],
            )
        else:
            log.info("[LIVE CHAIN ARCHIVE] %s: no missing minutes in collector window", day)

        results = [
            _export_and_delete_collection(db, name, day)
            for name in _COLLECTIONS
        ]
    finally:
        db.close()

    return {"day": day.isoformat(), "missing_minutes": missing, "collections": results}


if __name__ == "__main__":
    import sys
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    target_day = date.fromisoformat(sys.argv[1]) if len(sys.argv) > 1 else datetime.now(_IST).date()
    summary = archive_day(target_day)
    print(summary)

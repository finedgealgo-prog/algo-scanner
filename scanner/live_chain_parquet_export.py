"""
live_chain_parquet_export.py
------------------------------
Exports Live Option Chain Collector snapshots (stock_data.option_chain,
written by live_option_chain_collector.py) into the same Hive-partitioned
"_atm_index" Parquet architecture shared/export_optimized_parquet.py
already established for option_chain_new — same polars pipeline, same
symbol=/year=/month=/expiry=/strike_bucket= layout, same
_atm_index/symbol=/year=/month=/atm_index.parquet lookup convention
(2026-08-26).

Field differences from that template — this collector's schema
(live_option_chain_collector.py's _build_snapshot_docs) is narrower:
  - no `rho` — Black-Scholes rho isn't part of the live-greeks-chain
    payload; written as a 0.0 placeholder, same convention
    crypto_export_optimized_parquet.py uses for its own gap.
  - field is `type`, not `option_type` — renamed the same way the shared
    template already does.
  - has `security_id`/`bid`/`ask` the shared template's source collection
    doesn't — kept as extra columns rather than dropped.

Daily vs. monthly, and why filenames differ from the template: that
template processes one whole month in a single batch call, so one
`part-000.parquet` per (expiry, strike_bucket) partition is safe — nothing
else will ever write there again for that month. This module runs once a
DAY per underlying instead (collector data only exists one day at a time —
see export_and_clear_today), so a fixed `part-000.parquet` name would let
tomorrow's export silently overwrite today's file wherever they land in
the same partition. Every file this module writes is named with the
trading day instead (`part-{day}.parquet`, `atm_index_{day}.parquet`) so
each day accumulates its own file per partition — a reader already using
Hive partitioning reads every file under a partition directory together,
so this needs no reader changes, just don't assume exactly one file per
partition dir the way the monthly template can.

Two entrypoints:
  export_today(underlying, delete_after=False, day=None) -> dict
    Converts one underlying's rows for `day` (default: today) to Parquet.
    delete_after=False (Admin "Convert Now" button, router.py's
    /live-collector/convert-now) never touches Mongo — safe to run any
    time, any number of times, to check output correctness before the
    auto-clear path is trusted.

  export_and_clear_today() -> dict
    Called by the 15:40 IST market-close hook (api.py) after
    collector.stop(). Exports + clears every underlying in
    LiveOptionChainCollector's own instrument list independently — one
    underlying's export failure never blocks or deletes another
    underlying's data (six separate indices, six separate outcomes).
"""

from __future__ import annotations

import logging
import time
from datetime import datetime, timezone
from pathlib import Path

import polars as pl
from pymongo import MongoClient

from features.mongo_data import MONGO_URI

log = logging.getLogger(__name__)

DB_NAME = "stock_data"
SOURCE_COLLECTION = "option_chain"
OUT_ROOT = Path(__file__).resolve().parents[2] / "shared" / "parquet_data" / "optimized"

STRIKE_INTERVAL = 50
STRIKE_BUCKET_SIZE = 1000
DELETE_BATCH_SIZE = 20_000

PROJECTION = {
    "_id": 1, "timestamp": 1, "underlying": 1, "expiry": 1, "strike": 1,
    "type": 1, "security_id": 1, "close": 1, "oi": 1, "spot_price": 1,
    "bid": 1, "ask": 1, "iv": 1, "delta": 1, "gamma": 1, "theta": 1, "vega": 1,
}


def _fetch_day(coll, underlying: str, day: str) -> tuple[pl.DataFrame, list]:
    docs = list(coll.find({"underlying": underlying, "date": day}, PROJECTION))
    if not docs:
        return pl.DataFrame(), []
    ids = [d.pop("_id") for d in docs]
    return pl.DataFrame(docs), ids


def _transform(df: pl.DataFrame) -> pl.DataFrame:
    df = df.with_columns(
        # Strip a trailing UTC 'Z' marker if present — the writer (service.py's
        # sync_live_option_chain_snapshot) now stamps it, but rows written
        # before that fix (or not yet backfilled by the migration script)
        # won't have it; strict %S-only parsing must accept both.
        pl.col("timestamp").str.strip_suffix("Z").str.to_datetime("%Y-%m-%dT%H:%M:%S"),
        pl.col("expiry").str.to_date(),
        pl.col("type").alias("option_type"),
        pl.col("strike").round(0).cast(pl.Int32),
        pl.col("close").cast(pl.Float32),
        pl.col("oi").fill_null(0).cast(pl.Int64),
        pl.col("iv").cast(pl.Float32),
        pl.col("delta").cast(pl.Float32),
        pl.col("gamma").cast(pl.Float32),
        pl.col("theta").cast(pl.Float32),
        pl.col("vega").cast(pl.Float32),
        # Not computed upstream (fetch_full_chain/live-greeks-chain has no
        # rho) — 0.0 placeholder for schema parity with export_optimized_
        # parquet.py's Parquet layout, same convention its crypto twin uses.
        pl.lit(0.0).cast(pl.Float32).alias("rho"),
        pl.col("spot_price").cast(pl.Float32),
        pl.col("bid").cast(pl.Float32),
        pl.col("ask").cast(pl.Float32),
        pl.col("security_id").cast(pl.Utf8),
    ).drop("type")

    df = df.with_columns(
        pl.col("timestamp").dt.date().alias("trade_date"),
        (pl.col("strike") // STRIKE_BUCKET_SIZE * STRIKE_BUCKET_SIZE).cast(pl.Int32).alias("strike_bucket"),
        (((pl.col("spot_price") + STRIKE_INTERVAL / 2) / STRIKE_INTERVAL).floor() * STRIKE_INTERVAL)
        .cast(pl.Int32)
        .alias("atm_strike"),
    )
    return df.with_columns(pl.col("option_type").cast(pl.Categorical)).sort(
        ["expiry", "strike_bucket", "timestamp", "strike", "option_type"]
    )


def _write_partitions(df: pl.DataFrame, underlying: str, year: int, month: int, day: str) -> dict:
    base = OUT_ROOT / f"symbol={underlying}" / f"year={year:04d}" / f"month={month:02d}"
    written_files = 0
    written_rows = 0
    written_bytes = 0
    t0 = time.time()

    for (expiry, bucket), part in df.group_by(["expiry", "strike_bucket"], maintain_order=True):
        target_dir = base / f"expiry={expiry.isoformat()}" / f"strike_bucket={bucket}"
        target_dir.mkdir(parents=True, exist_ok=True)
        # See module docstring: day-named file, not part-000 — this module
        # runs once a day, part-000 would let tomorrow overwrite today.
        target_file = target_dir / f"part-{day}.parquet"
        part_to_write = part.drop([c for c in ("underlying", "expiry", "strike_bucket") if c in part.columns])
        part_to_write.write_parquet(target_file, compression="zstd", statistics=True, row_group_size=100_000)
        written_files += 1
        written_rows += part.height
        written_bytes += target_file.stat().st_size

    return {"files": written_files, "rows": written_rows, "bytes": written_bytes, "write_seconds": round(time.time() - t0, 2)}


def _write_atm_index(df: pl.DataFrame, underlying: str, year: int, month: int, day: str) -> Path:
    index_df = (
        df.select(["timestamp", "trade_date", "spot_price", "atm_strike"])
        .unique(subset=["timestamp"])
        .sort("timestamp")
    )
    target_dir = OUT_ROOT / "_atm_index" / f"symbol={underlying}" / f"year={year:04d}" / f"month={month:02d}"
    target_dir.mkdir(parents=True, exist_ok=True)
    target_file = target_dir / f"atm_index_{day}.parquet"
    index_df.write_parquet(target_file, compression="zstd", statistics=True)
    return target_file


def _delete_day(coll, ids: list) -> int:
    deleted = 0
    for i in range(0, len(ids), DELETE_BATCH_SIZE):
        chunk = ids[i:i + DELETE_BATCH_SIZE]
        result = coll.delete_many({"_id": {"$in": chunk}})
        deleted += result.deleted_count
    return deleted


def export_today(underlying: str, delete_after: bool = False, day: str | None = None) -> dict:
    """Export one underlying's rows for `day` (default: today, server-local
    == IST) to Parquet. delete_after=True also batch-deletes the exported
    Mongo rows once the Parquet write has actually succeeded — only ever
    pass True from export_and_clear_today (the 15:40 auto path); the Admin
    'Convert Now' button always calls this with delete_after=False."""
    underlying = underlying.strip().upper()
    day = day or datetime.now(timezone.utc).strftime("%Y-%m-%d")
    year, month = int(day[:4]), int(day[5:7])

    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    try:
        coll = client[DB_NAME][SOURCE_COLLECTION]
        t0 = time.time()
        raw, ids = _fetch_day(coll, underlying, day)
        if raw.is_empty():
            log.info("[LIVE CHAIN EXPORT] %s %s: no rows found, nothing to export", underlying, day)
            return {"underlying": underlying, "day": day, "rows": 0, "files": 0, "deleted": 0, "ok": True}

        df = _transform(raw)
        stats = _write_partitions(df, underlying, year, month, day)
        index_path = _write_atm_index(df, underlying, year, month, day)
        log.info(
            "[LIVE CHAIN EXPORT] %s %s: %d rows -> %d partition files, %.1f MB (%.2fs) + atm index %s",
            underlying, day, stats["rows"], stats["files"], stats["bytes"] / 1_048_576,
            time.time() - t0, index_path,
        )

        deleted = 0
        if delete_after:
            deleted = _delete_day(coll, ids)
            log.info("[LIVE CHAIN EXPORT] %s %s: deleted %d rows from Mongo after export", underlying, day, deleted)

        return {"underlying": underlying, "day": day, "rows": stats["rows"], "files": stats["files"], "deleted": deleted, "ok": True}
    except Exception as exc:
        log.exception("[LIVE CHAIN EXPORT] %s %s: export failed", underlying, day)
        return {"underlying": underlying, "day": day, "rows": 0, "files": 0, "deleted": 0, "ok": False, "error": str(exc)}
    finally:
        client.close()


def export_and_clear_today() -> dict:
    """Called after the Live Option Chain Collector's 15:40 IST auto-stop
    (see api.py's market-hours registration). Exports + clears every
    underlying independently — one underlying's export failure never
    blocks or deletes another underlying's data."""
    from .live_option_chain_collector import collector

    underlyings = collector.status().get("underlyings") or []
    results = [export_today(u, delete_after=True) for u in underlyings]
    ok = sum(1 for r in results if r["ok"])
    log.info("[LIVE CHAIN EXPORT] daily export+clear done: %d/%d underlyings ok", ok, len(results))
    return {"results": results, "ok_count": ok, "total": len(results)}

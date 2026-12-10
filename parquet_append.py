"""parquet_append.py
-------------------
Brings the backtest parquet files (shared/parquet_data/scanner_historical) up to date WITHOUT
rebuilding them: only days newer than the parquet's last day are read from Mongo and appended.

Why not export_historical_parquet.export_all(): it dumps the Mongo collections and overwrites the
parquet. Mongo's scanner_*_historical_data only keeps the last few trading days now, while the
parquet holds the full adjusted history (2015 →), so a full re-export would wipe that history.

Rows already in the parquet are never touched (so the split/bonus-adjusted prices written by the
full rebuild stay as they are). The file is replaced atomically and parquet_store reloads it on
its mtime change, so no restart is needed.
"""
from __future__ import annotations

import logging
import os
import time

import pandas as pd

import parquet_store
from features.mongo_data import MongoData

log = logging.getLogger(__name__)

_TARGETS = (
    ("scanner_stock_historical_data", "ch_timestamp", "h_symbol", parquet_store.STOCK_PARQUET_PATH),
    ("scanner_index_historical_data", "ih_timestamp", "i_symbol", parquet_store.INDEX_PARQUET_PATH),
)


def append_new_days() -> dict:
    """Append Mongo rows newer than each parquet's last day. Returns {file: rows_appended}."""
    db = MongoData()
    result: dict[str, int] = {}
    try:
        for coll, ts, key, path in _TARGETS:
            old = pd.read_parquet(path)
            last = old[ts].max()
            new = pd.DataFrame(list(db._db[coll].find({}, {"_id": 0})))
            if new.empty:
                result[path.name] = 0
                continue
            new[ts] = pd.to_datetime(new[ts])
            add = new[new[ts] > last].copy()
            if add.empty:
                result[path.name] = 0
                continue
            for col in old.columns:  # columns only the rebuild writes (price_basis ...) stay empty
                if col not in add.columns:
                    add[col] = pd.NA
            add = add[old.columns]
            for col, dtype in old.dtypes.items():
                try:
                    add[col] = add[col].astype(dtype)
                except (TypeError, ValueError):
                    pass
            out = pd.concat([old, add], ignore_index=True).sort_values([key, ts]).reset_index(drop=True)
            if out.duplicated([key, ts]).any():
                raise RuntimeError(f"{path.name}: duplicate ({key}, {ts}) rows after append — not written")
            tmp = str(path) + ".tmp"
            out.to_parquet(tmp, engine="pyarrow", compression="zstd", index=False)
            os.replace(tmp, path)
            result[path.name] = len(add)
            log.info("[parquet append] %s +%d rows (last day now %s)", path.name, len(add), out[ts].max().date())
    finally:
        db.close()
    return result

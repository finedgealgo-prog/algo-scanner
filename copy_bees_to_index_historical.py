"""
copy_bees_to_index_historical.py
──────────────────────────────────
Copies every doc in stock_data.scanner_bees_historical_data into
stock_data.scanner_index_historical_data, reshaping to that collection's own
doc shape (i_symbol, index_symbol, ih_timestamp, i_open_price, i_high_price,
i_low_price, i_close_price, i_volume, i_previous_close, i_ch — no
i_last_traded_price/i_unix_timestamp, those are bees-collection-only fields).
scanner_index_historical_data already carries other ETFs the same way (e.g.
i_symbol="gold_bees"), so this just extends that existing convention.

Usage:
    python copy_bees_to_index_historical.py
"""

from __future__ import annotations

from pymongo import MongoClient, UpdateOne

MONGO_URI = "mongodb://localhost:27017"
DB_NAME = "stock_data"
SOURCE_COLLECTION = "scanner_bees_historical_data"
TARGET_COLLECTION = "scanner_index_historical_data"

# i_symbol -> index_symbol (raw Dhan trading symbol), matching how every other
# row in scanner_index_historical_data pairs a normalized i_symbol with its
# raw trading/index symbol (e.g. i_symbol="nifty_bank" / index_symbol="BANKNIFTY").
INDEX_SYMBOL_BY_I_SYMBOL = {
    "nifty_bees": "NIFTYBEES",
    "smallcap_bees": "SMALLCAP",
    "midcap150_bees": "MID150BEES",
    "hngsng_bees": "HNGSNGBEES",
}


def main() -> None:
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    db = client[DB_NAME]
    source = db[SOURCE_COLLECTION]
    target = db[TARGET_COLLECTION]

    docs = list(source.find({}, {"_id": 0}))
    print(f"read {len(docs)} docs from {SOURCE_COLLECTION}")

    ops = []
    for d in docs:
        i_symbol = d["i_symbol"]
        out = {
            "i_symbol": i_symbol,
            "index_symbol": INDEX_SYMBOL_BY_I_SYMBOL.get(i_symbol, i_symbol.upper()),
            "ih_timestamp": d["ih_timestamp"],
            "i_open_price": d["i_open_price"],
            "i_high_price": d["i_high_price"],
            "i_low_price": d["i_low_price"],
            "i_close_price": d["i_close_price"],
            "i_volume": d["i_volume"],
            "i_previous_close": d["i_previous_close"],
            "i_ch": d["i_ch"],
        }
        ops.append(UpdateOne(
            {"i_symbol": out["i_symbol"], "ih_timestamp": out["ih_timestamp"]},
            {"$set": out},
            upsert=True,
        ))

    result = target.bulk_write(ops, ordered=False)
    print(f"upserted {result.upserted_count}, matched {result.matched_count} into {TARGET_COLLECTION}")


if __name__ == "__main__":
    main()

"""
Scanner-only entrypoint for the split backend.

`api.py` here is a trimmed copy of the original monolith: every /algo,
/trade, /broker, /live, /monitor, /mock route plus the simulator/signal_builder/
common imports and mounts have been removed from the source itself (not just
hidden), and the simulator/signal_builder/common packages are not present in
this folder at all. What's left only serves the "Scanner" frontend pages
(EodScore, Portfolio, PortfolioDetail, ScannerBacktest, CombainedBacktest,
MultiStrategy) — the /scanner/* REST API, including the daily market
snapshot background loop (_auto_daily_scanner_snapshot) that those pages'
change_pct/change_points figures depend on staying fresh.

No websocket here — research confirmed no Scanner page uses /ws/live-quotes
or any other socket; if that ever changes, point it at algo.websocket
(ws_main.py) like every other domain, not a local mount.

Shared dependency code (features/, zerodha_config.json, .env) lives in
../shared and is symlinked into this folder rather than duplicated — see
/media/ashok-innoppl/7CD60970D6092C48/algo-backend/shared/.

Run (from /media/ashok-innoppl/7CD60970D6092C48/algo-backend/algo.scanner):
    uvicorn scanner_main:app --reload --port 8002
"""

import asyncio
import logging

from api import app  # noqa: E402  (runs api.py's module-level setup as-is)

log = logging.getLogger(__name__)

# Algo-only background loops; features/span_file.py and
# features/backtest_engine.py stay on disk (shared features/ module) but the
# scanner process doesn't need them running. api.py's own
# _auto_start_alert_checker is skipped below — that's api.py's own algo-side
# checker, unrelated to chart_api.py's price/trendline alert-checker mounted
# just below.
SKIP_STARTUP_FUNCS = {"_span_params_startup", "_redis_prewarm", "_auto_start_alert_checker", "_auto_start_ticker"}

app.router.on_startup = [f for f in app.router.on_startup if f.__name__ not in SKIP_STARTUP_FUNCS]


# ── Chart domain (TradingView chart-state/alerts/symbol_search/
# symbol_historical_chart, under /v1 — see chart_api.py) ────────────────────
# REST-only mirror of the same chart_api.py router algo.signals mounts on
# port 8005 and algo.simulator mirrors on port 8001 (chart_api.py is
# symlinked in from ../shared/chart_api.py here too) — moved back onto this
# process (chart_api.py's own docstring documents this as the original home:
# scanner already imports the `scanner` package chart_data.py's historical-bars
# functions need, and does no per-tick heavy work). The price/trendline
# alert-checker background loop (start_chart_background_loops) stays owned
# solely by algo.signals — this process only serves the REST surface, same
# as algo.simulator's mirror.
from chart_api import router as chart_router  # noqa: E402

app.include_router(chart_router)

# ── Subscription plans (my-plan / plan catalogue / admin plan editor) ────────
# The logic lives in ../algo-2_0/shared/plans (this folder's `shared` symlink) and is the same code
# algo.simulator serves — edit it there, not here.
from shared.plans.router import router as plans_router  # noqa: E402

app.include_router(plans_router)


# ── FNO stocks / MCX commodities (moved from algo.websocket 2026-08-20 —
# see fno_stocks.py/mcx_commodities.py docstrings for why) ─────────────────
from fno_stocks import router as fno_stocks_router, _refresh_fno_cache  # noqa: E402
from mcx_commodities import router as mcx_commodities_router  # noqa: E402

app.include_router(fno_stocks_router)
app.include_router(mcx_commodities_router)


@app.on_event("startup")
async def _auto_prewarm_fno_stocks() -> None:
    """
    Runs the /fno-stocks aggregation once at boot instead of on whichever
    request happens to hit a cold (post-restart) cache — see
    fno_stocks._refresh_fno_cache's docstring on why that cold path, run
    inline on a request, is slow.
    """
    async def _bg():
        try:
            stocks = await _refresh_fno_cache()
            log.info("[STARTUP] FNO stocks cache prewarmed (%d symbols).", len(stocks))
        except Exception:
            log.exception("[STARTUP] FNO stocks prewarm failed.")
    asyncio.create_task(_bg())


# ── Live prices: keep every actively held stock subscribed on Angel One's websocket ──
def _watch_active_holdings() -> int:
    from features.mongo_data import MongoData
    from scanner.angelone import watch_symbols
    from scanner.service import INVESTMENT_COLLECTION

    db = MongoData()._db
    if not db["kite_market_config"].find_one({"broker": "angelone", "api_key": {"$nin": [None, ""]}}, {"_id": 1}):
        return 0
    # unique symbols across all portfolios; position_status 1 (or unset) = still held
    symbols = db[INVESTMENT_COLLECTION].distinct("symbol", {"position_status": {"$in": [1, None]}})
    return watch_symbols(db, symbols)


@app.on_event("startup")
async def _auto_watch_active_holdings() -> None:
    """Subscribes all held stocks at boot, then every minute picks up newly bought ones."""
    async def _loop():
        last_count = -1
        while True:
            try:
                count = await asyncio.to_thread(_watch_active_holdings)
                if count != last_count:
                    log.warning("[LIVE PRICES] watching %d actively held stocks.", count)
                    last_count = count
            except Exception:
                log.exception("[LIVE PRICES] could not subscribe active holdings.")
            await asyncio.sleep(60)
    asyncio.create_task(_loop())

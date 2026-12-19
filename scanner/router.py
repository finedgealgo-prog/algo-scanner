import asyncio
from typing import Any, Dict, List, Optional, Union

from fastapi import APIRouter, Depends, File, Form, HTTPException, Query, UploadFile
from features.auth import require_current_user

from . import credits as scanner_credits
from . import backtest_history
from .fundamentals import router as fundamentals_router
from pydantic import BaseModel

from .service import (
    backfill_missing_tokens,
    backfill_stocks_list_exchange,
    delete_portfolio,
    exit_goldbees_strategy,
    generate_combained_stock_scores,
    generate_stock_scores,
    get_combained_portfolio_detail,
    get_live_combained_portfolio,
    get_live_portfolio,
    get_combained_portfolio_detail,
    get_index_historical_chart_bars,
    get_indexes,
    get_scanner_portfolio_options,
    get_portfolio_settings,
    get_portfolio_detail,
    get_portfolio_trend,
    get_portfolio_summary_page,
    get_sectors,
    invest_goldbees_strategy,
    rebalance_combained_portfolio,
    rebalance_portfolio,
    run_scanner_backtest,
    run_bees_ratio_backtest,
    save_portfolio,
    backfill_stocks_list_kite_tokens,
    backfill_index_stocks_kite_tokens,
    get_scanner_historical_sync_status,
    get_previous_universe_stocks,
    remove_universe_field_from_stocks_list,
    request_stop_scanner_historical_sync,
    start_scanner_historical_data_sync,
    sync_scanner_daily_market_snapshot,
    sync_market_holidays,
    parse_multi_strategy_reports,
    run_backtest_from_file_inputs,
    parse_single_file_inputs,
    run_multi_backtest_from_payloads,
    kite_sync_universe_stock_list,
    sync_universe_stock_list,
    update_portfolio_investments,
    get_kite_universe_stocks,
    sync_kite_universe_to_db,
    sync_all_kite_universes_to_db,
    sync_stocks_industry_from_nse,
)

from .live_option_chain_collector import collector as _live_option_chain_collector

from scanner.sector_filter import add_sectors

router = APIRouter(prefix="/scanner", tags=["scanner"])
router.include_router(fundamentals_router)  # /scanner/fundamentals/*


class RunBacktestRequest(BaseModel):
    indexes: Optional[List[str]] = ["nifty_50"]
    sectors: Optional[List[str]] = []
    formula: Optional[str] = None
    starting_capital: float = 1_000_000
    entry_rank: int = 12
    exit_rank: int = 25
    rebalance_frequency: str = "monthly"
    rebalance_date: Union[str, int] = "10"
    alternative_rebalance_day: str = "next_day"
    position_sizing: str = "equal_weight"
    strategy_name: str = "My Strategy"
    start_date: str = "2020-01-01"
    end_date: str = "2026-01-01"
    regime_filter_status: bool = True
    regime_filter: str = "supertrend_1_2_5"
    # market filter: supertrend / ma / rsi / macd on weekly or monthly candles; see market_filter.py
    regime_indicator: str = "supertrend"
    regime_timeframe: str = "weekly"
    regime_params: Dict[str, float] = {}
    # market weak when the backtest starts: buy gold on day 1 (True) or on the first rebalance date (False)
    gold_at_start: bool = False
    # brokerage, taxes and slippage on every trade; off = none
    charges_status: bool = False
    brokerage_per_order: float = 0.0  # rupees; Kite delivery is 0
    slippage_percent: float = 0.0
    regime_filter_action: str = "go_cash"
    regime_filter_indexes: str = "nifty_500"
    # index the equity curve is compared against; empty = the regime filter index
    benchmark_index: str = ""
    uncorrelated_asset_status: bool = True
    uncorrelated_asset_type: str = "gold_bees"
    uncorrelated_asset_allocation: int = 100
    min_price: Optional[float] = None
    max_price: Optional[float] = None
    stock_price_min: Optional[float] = None
    stock_price_max: Optional[float] = None
    price_filter_status: Optional[bool] = None
    score_model: Optional[str] = "current"
    stoploss_status: bool = False
    stoploss_percent: Optional[float] = None
    stoploss_rebalance_timing: str = "same_day"
    reuse_leftover_cash: bool = False
    stock_rollover: bool = False


class BeesRatioBacktestRequest(BaseModel):
    index: str
    target_index: str
    ratio: float
    starting_capital: float = 1_000_000
    rebalance_frequency: str = "monthly"
    rebalance_date: Union[str, int] = "1"
    alternative_rebalance_day: str = "next_day"
    start_date: str
    end_date: str


class EodScoringRequest(BaseModel):
    index_name: Optional[Union[List[str], str]] = None
    index_names: Optional[Union[List[str], str]] = None
    sectors: Optional[Union[List[str], str]] = None
    min_price: Optional[Union[float, int, str]] = None
    max_price: Optional[Union[float, int, str]] = None
    top_n: int = 12
    total_capital: float = 1_000_000
    score_date: Optional[str] = None
    formula: Optional[str] = None
    index_name_1: Optional[Union[List[str], str]] = None
    index_names_1: Optional[Union[List[str], str]] = None
    sectors_1: Optional[Union[List[str], str]] = None
    min_price_1: Optional[Union[float, int, str]] = None
    max_price_1: Optional[Union[float, int, str]] = None
    top_n_1: Optional[int] = None
    total_capital_1: Optional[float] = None
    score_date_1: Optional[str] = None
    formula_1: Optional[str] = None
    score_model: Optional[str] = "current"
    reuse_leftover_cash: bool = False


class UpdatePortfolioRequest(BaseModel):
    portfolio_strategy_id: str
    invest_stock_data: Optional[list[dict[str, Any]]] = None
    score_data: Optional[list[dict[str, Any]]] = None
    total_capital: Optional[float] = None
    top_n: Optional[int] = None
    reuse_leftover_cash: bool = False


class SavePortfolioRequest(BaseModel):
    portfolio_settings: dict[str, Any]
    invest_stock_data: list[dict[str, Any]]


@router.get("/indexes")
async def scanner_indexes() -> dict[str, Any]:
    return {"status": "success", "items": get_indexes()}

@router.get("/index_closes")
async def scanner_index_closes(
    index: str = Query(..., description="Index value, e.g. nifty_50"),
    from_date: str = Query(..., alias="from", description="YYYY-MM-DD"),
    to_date: str = Query(..., alias="to", description="YYYY-MM-DD"),
) -> dict[str, Any]:
    """Daily closes of one index, from the local price data (the same data a backtest uses), for the
    backtest result's benchmark dropdown. Starts 15 days before `from` so the first day has a close."""
    from datetime import datetime, timedelta
    from scanner.backtest_engine import drop_bad_ticks, load_index_daily
    try:
        start = datetime.strptime(from_date, "%Y-%m-%d")
        end = datetime.strptime(to_date, "%Y-%m-%d")
    except ValueError as exc:
        raise HTTPException(status_code=400, detail="from and to must be YYYY-MM-DD.") from exc
    frame = drop_bad_ticks(load_index_daily(index.strip().lower(), start - timedelta(days=15), end))
    if frame is None or frame.empty:
        return {"status": "no_data", "index": index, "items": []}
    closes = frame["i_close_price"].astype(float)
    return {
        "status": "success",
        "index": index,
        "items": [{"date": d.strftime("%Y-%m-%d"), "close": round(float(v), 2)} for d, v in closes.items()],
    }


@router.get("/universes")
async def scanner_universes() -> dict[str, Any]:
    """Stock universes a backtest can run on: indices that have constituent history in
    scanner_universe_stock_list (NSE broad-market indices), labelled from /indexes."""
    from features.mongo_data import MongoData
    db = MongoData()._db
    available = set(db["scanner_universe_stock_list"].distinct("filter_symbol"))
    labels = {str(i.get("value")): i.get("label") for i in get_indexes()}
    items = [
        {"label": labels.get(v) or v.replace("_", " ").upper(), "value": v}
        for v in available
    ]
    order = ["nifty_50", "nifty_next_50", "nifty_100", "nifty_200", "nifty_500", "nifty_midcap_50",
             "nifty_midcap_100", "nifty_midcap_150", "nifty_smallcap_50", "nifty_smallcap_100",
             "nifty_smallcap_250", "nifty_large_midcap_250", "nifty_total_market"]
    items.sort(key=lambda i: (order.index(i["value"]) if i["value"] in order else len(order), i["label"]))
    return {"status": "success", "items": items}


@router.get("/quotes")
async def scanner_quotes(tokens: str = "", broker_id: str = Query(default="")) -> dict[str, Any]:
    requested_tokens = [
        str(token).strip()
        for token in str(tokens or "").split(",")
        if str(token).strip()
    ]
    requested_token_set = set(requested_tokens)
    try:
        from api import simulator_pt_quotes as _simulator_pt_quotes
    except Exception:
        from backend.api import simulator_pt_quotes as _simulator_pt_quotes
    payload = await _simulator_pt_quotes(tokens=tokens, broker_id=broker_id, include_index_defaults=False)
    if not requested_token_set:
        return payload
    quotes = payload.get("quotes") if isinstance(payload, dict) else None
    if isinstance(quotes, dict):
        payload["quotes"] = {
            token: value
            for token, value in quotes.items()
            if str(token).strip() in requested_token_set
        }
    return payload



@router.get("/sectors")
async def scanner_sectors() -> dict[str, Any]:
    return {"status": "success", "items": get_sectors()}


@router.get("/index_historical_chart")
async def scanner_index_historical_chart(
    i_symbol: str = Query(..., description="Normalized index symbol, e.g. nifty_50"),
    from_ts: Optional[int] = Query(default=None, alias="from"),
    to_ts: Optional[int] = Query(default=None, alias="to"),
    resolution: str = Query(default="1D", description="5/15/30/60/240/480 (minutes) or 1D"),
) -> dict[str, Any]:
    try:
        return get_index_historical_chart_bars(i_symbol, from_ts=from_ts, to_ts=to_ts, resolution=resolution)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.get("/sync_universe_stocks")
async def scanner_sync_universe_stocks() -> dict[str, Any]:
    try:
        return sync_universe_stock_list()
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.get("/kite_sync_universe_stocks")
async def scanner_kite_sync_universe_stocks() -> dict[str, Any]:
    try:
        return kite_sync_universe_stock_list()
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.get("/universe_stocks/{filter_symbol}")
async def scanner_universe_stocks(filter_symbol: str) -> dict[str, Any]:
    try:
        return get_kite_universe_stocks(filter_symbol)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.get("/sync_universe_to_db/{filter_symbol}")
async def scanner_sync_universe_to_db(filter_symbol: str) -> dict[str, Any]:
    try:
        return sync_kite_universe_to_db(filter_symbol)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.get("/sync_all_universes_to_db")
async def scanner_sync_all_universes_to_db() -> dict[str, Any]:
    try:
        return sync_all_kite_universes_to_db()
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.get("/sync_stocks_industry")
async def scanner_sync_stocks_industry() -> dict[str, Any]:
    try:
        return sync_stocks_industry_from_nse()
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.get("/backfill_stocks_kite_tokens")
async def scanner_backfill_stocks_kite_tokens() -> dict[str, Any]:
    try:
        return backfill_stocks_list_kite_tokens()
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.get("/backfill_missing_tokens")
async def scanner_backfill_missing_tokens() -> dict[str, Any]:
    try:
        return backfill_missing_tokens()
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.get("/backfill_stocks_exchange")
async def scanner_backfill_stocks_exchange() -> dict[str, Any]:
    try:
        return backfill_stocks_list_exchange()
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.get("/backfill_index_stocks_kite_tokens")
async def scanner_backfill_index_stocks_kite_tokens() -> dict[str, Any]:
    try:
        return backfill_index_stocks_kite_tokens()
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.get("/market_holidays")
async def scanner_market_holidays() -> dict[str, Any]:
    """Exchange holiday dates (YYYY-MM-DD), for working out the next rebalance day."""
    from scanner.service import _load_market_holiday_dates
    return {"status": "success", "dates": sorted(_load_market_holiday_dates())}


@router.get("/sync_market_holidays")
async def scanner_sync_market_holidays(
    year: int = Query(default=2026, ge=2000, le=2100),
) -> dict[str, Any]:
    try:
        return sync_market_holidays(year)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.get("/sync_historical_data")
async def scanner_sync_historical_data(
    start_date: str = Query(..., description="YYYY-MM-DD"),
    end_date: str = Query(..., description="YYYY-MM-DD"),
    source: str = Query("bhavcopy", description="bhavcopy (NSE files, no login) | broker (Angel One if configured, else Kite/Dhan) | angelone | angelone_web"),
) -> dict[str, Any]:
    try:
        return start_scanner_historical_data_sync(start_date, end_date, source=source)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@router.get("/sync_corporate_actions")
async def scanner_sync_corporate_actions() -> dict[str, Any]:
    """Fetch NSE corporate actions, adjust history for the ones that went ex, re-export parquet.
    Runs by itself after the daily bhavcopy sync; this is the manual trigger."""
    from features.mongo_data import MongoData
    from scanner.corporate_actions import run_corporate_action_cycle
    try:
        return await asyncio.to_thread(run_corporate_action_cycle, MongoData()._db)
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.get("/sync_angelone_tokens")
async def scanner_sync_angelone_tokens() -> dict[str, Any]:
    """Save Angel One tokens on scanner_stocks_list / scanner_index_stocks. Re-run after adding stocks."""
    from features.mongo_data import MongoData
    from scanner.angelone import sync_angelone_tokens
    try:
        return await asyncio.to_thread(sync_angelone_tokens, MongoData()._db)
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.get("/sync_universe_historical_data")
async def scanner_sync_universe_historical_data(
    start_date: str = Query(..., description="YYYY-MM-DD"),
    end_date: str = Query(..., description="YYYY-MM-DD"),
    source: str = Query("bhavcopy", description="bhavcopy (NSE files, no login) | broker (Angel One if configured, else Kite/Dhan) | angelone | angelone_web"),
) -> dict[str, Any]:
    try:
        return start_scanner_historical_data_sync(start_date, end_date, use_universe_list=True, source=source)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.get("/sync_daily_market_snapshot")
async def scanner_sync_daily_market_snapshot() -> dict[str, Any]:
    try:
        return sync_scanner_daily_market_snapshot()
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.get("/stop_historical_data_sync")
async def scanner_stop_historical_data_sync() -> dict[str, Any]:
    try:
        return request_stop_scanner_historical_sync()
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.get("/data_range")
async def scanner_data_range(user: dict = Depends(require_current_user)) -> dict[str, Any]:
    """First and last date with saved data; the EOD Score and Backtest calendars only allow dates in between."""
    from scanner.sync_status import get_data_range
    try:
        return await asyncio.to_thread(get_data_range)
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.get("/sync_status")
async def scanner_sync_status(days: int = Query(default=30, ge=1, le=4000), user: dict = Depends(require_current_user)) -> dict[str, Any]:
    """Per-date stock + index sync counts and status (admin / sub-admin only)."""
    scanner_credits.require_manager(user)
    from scanner.sync_status import get_sync_overview
    try:
        return await asyncio.to_thread(get_sync_overview, days)
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


class ManualSyncRequest(BaseModel):
    start_date: str
    end_date: str


@router.post("/sync_status/run")
async def scanner_manual_sync(body: ManualSyncRequest, user: dict = Depends(require_current_user)) -> dict[str, Any]:
    """Manual NSE bhavcopy sync of a date range, started in the background (admin / sub-admin only).
    Same job as the daily 18:00 run; watch progress on the Sync Status page."""
    from datetime import date as _date, datetime as _dt, timedelta as _td, timezone as _tz
    scanner_credits.require_manager(user)
    try:
        start, end = _date.fromisoformat(body.start_date), _date.fromisoformat(body.end_date)
    except ValueError:
        raise HTTPException(status_code=400, detail="Dates must be YYYY-MM-DD.")
    today = _dt.now(_tz.utc).astimezone(_tz(_td(hours=5, minutes=30))).date()
    if start > end:
        raise HTTPException(status_code=400, detail="Start date is after the end date.")
    if end > today:
        raise HTTPException(status_code=400, detail="End date can't be in the future.")
    if (end - start).days > 60:
        raise HTTPException(status_code=400, detail="Sync at most 60 days at a time.")
    try:
        return start_scanner_historical_data_sync(start.isoformat(), end.isoformat(), source="bhavcopy")
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@router.get("/historical_data_sync_status")
async def scanner_historical_data_sync_status() -> dict[str, Any]:
    try:
        return get_scanner_historical_sync_status()
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.post("/live-collector/start")
@router.get("/live-collector/start")
async def start_live_option_chain_collector() -> dict[str, Any]:
    """Starts the WS-tick-driven NIFTY option chain snapshot collector —
    builds the pre-market contract list, warms the Dhan chain feed, and
    stores one snapshot per contract per minute into stock_data.option_chain
    (the same collection OptionChainManager reads for backtests). Moved here
    from algo.simulator (lighter load on algo.scanner) — logic unchanged,
    see live_option_chain_collector.py. GET is registered alongside POST so
    the admin Monitors page's "Start" button (and a plain browser link) can
    trigger it the same way other rows there do — see algo-admin's
    src/pages/Admin/Monitors.tsx."""
    try:
        return _live_option_chain_collector.start()
    except Exception as exc:
        return {"status": "error", "message": str(exc)}


@router.post("/live-collector/stop")
async def stop_live_option_chain_collector() -> dict[str, Any]:
    try:
        return _live_option_chain_collector.stop()
    except Exception as exc:
        return {"status": "error", "message": str(exc)}


@router.get("/live-collector/status")
async def live_option_chain_collector_status() -> dict[str, Any]:
    return _live_option_chain_collector.status()


@router.get("/live-collector/snapshot-now")
async def snapshot_live_option_chain_now() -> dict[str, Any]:
    """Manual one-shot check: inserts whatever real-tick data is available
    right now for every active_option_tokens contract, immediately — no
    background thread, no waiting for the next minute boundary the way
    /live-collector/start's continuous loop does. Hit this, then check
    stock_data.option_chain straight away."""
    try:
        return _live_option_chain_collector.snapshot_now()
    except Exception as exc:
        return {"status": "error", "message": str(exc)}


@router.post("/live-collector/convert-now")
@router.get("/live-collector/convert-now")
async def convert_live_option_chain_now() -> dict[str, Any]:
    """Admin "Convert Now" button (Monitors page) — converts TODAY's rows
    (whatever is already in stock_data.option_chain right now, doesn't wait
    for market close) to Parquet for every underlying, separately, under
    shared/parquet_data/optimized/ — see live_chain_parquet_export.py's
    module docstring for the exact layout. Convert-only: never deletes
    anything from Mongo (delete_after=False on every call), unlike the
    15:40 auto market-close path (api.py's _stop_collector_and_export_
    today), which does. Exists so today's output can be checked by hand —
    file counts, row counts, a spot-check of the actual Parquet — before
    trusting the auto-clear path to run unattended."""
    from scanner.live_chain_parquet_export import export_today

    underlyings = _live_option_chain_collector.status().get("underlyings") or []
    results = [export_today(u, delete_after=False) for u in underlyings]
    return {"results": results, "ok_count": sum(1 for r in results if r["ok"]), "total": len(results)}


@router.get("/remove_universe_field")
async def scanner_remove_universe_field() -> dict[str, Any]:
    try:
        return remove_universe_field_from_stocks_list()
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.get("/previous_universe_stocks/{filter_symbol}")
async def scanner_previous_universe_stocks(filter_symbol: str) -> dict[str, Any]:
    try:
        return get_previous_universe_stocks(filter_symbol)
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.post("/eod_scoring")
async def scanner_eod_scoring(body: EodScoringRequest, user: dict = Depends(require_current_user)) -> dict[str, Any]:
    scanner_credits.check_formulas(user, body.formula)
    try:
        result = generate_stock_scores(body.model_dump())
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    return result


@router.post("/eod_scoring_combained")
async def scanner_eod_scoring_combained(body: EodScoringRequest, user: dict = Depends(require_current_user)) -> dict[str, Any]:
    scanner_credits.check_formulas(user, body.formula, body.formula_1)
    try:
        result = generate_combained_stock_scores(body.model_dump())
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    return result


@router.post("/update_portfolio")
async def scanner_update_portfolio(body: UpdatePortfolioRequest, user: dict = Depends(require_current_user)) -> dict[str, Any]:
    scanner_credits.check_strategy_access(user, body.portfolio_strategy_id)
    try:
        return update_portfolio_investments(
            body.portfolio_strategy_id,
            body.invest_stock_data,
            score_data=body.score_data,
            total_capital=body.total_capital,
            top_n=body.top_n,
            reuse_leftover_cash=body.reuse_leftover_cash,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.post("/save_portfolio")
async def scanner_save_portfolio(body: SavePortfolioRequest, user: dict = Depends(require_current_user)) -> dict[str, Any]:
    scanner_credits.check_portfolio_quota(user)  # 403 once the user's portfolio cap is reached
    try:
        return save_portfolio(body.portfolio_settings, body.invest_stock_data, owner_id=str(user.get("_id") or ""), is_admin=bool(user.get("is_admin")))
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


def _own_strategy(strategy_id: str, user: dict = Depends(require_current_user)) -> None:
    """Routes keyed by a saved strategy: only its owner (or an admin) may open it."""
    scanner_credits.check_strategy_access(user, strategy_id)


@router.delete("/portfolio/{portfolio_id}")
async def scanner_delete_portfolio(portfolio_id: str, user: dict = Depends(require_current_user)) -> dict[str, Any]:
    scanner_credits.check_strategy_access(user, portfolio_id, allow_locked=True)  # a locked portfolio can still be deleted
    try:
        return delete_portfolio(portfolio_id)
    except ValueError as exc:
        message = str(exc)
        status_code = 404 if "not found" in message.lower() else 400
        raise HTTPException(status_code=status_code, detail=message) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.get("/portfolio_summary")
async def scanner_portfolio_summary(
    portfolio_master_id: str = Query(default=""),
    skip: int = Query(default=0, ge=0),
    limit: int = Query(default=15, ge=1, le=200),
    user: dict = Depends(require_current_user),
) -> dict[str, Any]:
    try:
        return get_portfolio_summary_page(portfolio_master_id=portfolio_master_id, skip=skip, limit=limit, owner_id=scanner_credits.owner_scope(user), locked_ids=scanner_credits.locked_strategy_ids(user))
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.get("/get_portfolio")
async def scanner_get_portfolio(user: dict = Depends(require_current_user)) -> list[dict[str, str]]:
    try:
        return get_scanner_portfolio_options(owner_id=scanner_credits.owner_scope(user))
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.get("/portfolio_settings/{strategy_id}", dependencies=[Depends(_own_strategy)])
async def scanner_portfolio_settings(strategy_id: str) -> dict[str, Any]:
    try:
        return get_portfolio_settings(strategy_id)
    except ValueError as exc:
        message = str(exc)
        status_code = 404 if "not found" in message.lower() else 400
        raise HTTPException(status_code=status_code, detail=message) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.get("/detailPortfolio/{strategy_id}", dependencies=[Depends(_own_strategy)])
async def scanner_portfolio_detail(strategy_id: str) -> dict[str, Any]:
    try:
        return add_sectors(get_portfolio_detail(strategy_id))
    except ValueError as exc:
        message = str(exc)
        status_code = 404 if "not found" in message.lower() else 400
        raise HTTPException(status_code=status_code, detail=message) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.get("/combainedDetailPortfolio/{strategy_id}", dependencies=[Depends(_own_strategy)])
async def scanner_combained_portfolio_detail(strategy_id: str) -> dict[str, Any]:
    try:
        return add_sectors(get_combained_portfolio_detail(strategy_id))
    except ValueError as exc:
        message = str(exc)
        status_code = 404 if "not found" in message.lower() else 400
        raise HTTPException(status_code=status_code, detail=message) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.get("/portfolioTrend/{strategy_id}", dependencies=[Depends(_own_strategy)])
async def scanner_portfolio_trend(strategy_id: str) -> dict[str, Any]:
    try:
        return get_portfolio_trend(strategy_id)
    except ValueError as exc:
        message = str(exc)
        status_code = 404 if "not found" in message.lower() else 400
        raise HTTPException(status_code=status_code, detail=message) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.get("/live_prices/strategy/{strategy_id}", dependencies=[Depends(_own_strategy)])
async def scanner_live_portfolio(strategy_id: str) -> dict[str, Any]:
    try:
        return add_sectors(get_live_portfolio(strategy_id))
    except ValueError as exc:
        message = str(exc)
        status_code = 404 if "not found" in message.lower() else 400
        raise HTTPException(status_code=status_code, detail=message) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.get("/live_prices/combained_strategy/{strategy_id}", dependencies=[Depends(_own_strategy)])
async def scanner_live_combained_portfolio(strategy_id: str) -> dict[str, Any]:
    try:
        return add_sectors(get_live_combained_portfolio(strategy_id))
    except ValueError as exc:
        message = str(exc)
        status_code = 404 if "not found" in message.lower() else 400
        raise HTTPException(status_code=status_code, detail=message) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.get("/prtfolio/rebalance/{strategy_id}", dependencies=[Depends(_own_strategy)])
async def scanner_rebalance_portfolio(strategy_id: str) -> dict[str, Any]:
    try:
        return rebalance_portfolio(strategy_id)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.get("/prtfolio/combained_rebalance/{strategy_id}", dependencies=[Depends(_own_strategy)])
async def scanner_rebalance_combained_portfolio(strategy_id: str) -> dict[str, Any]:
    try:
        return rebalance_combained_portfolio(strategy_id)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.get("/prtfolio/invest_goldbees/{strategy_id}", dependencies=[Depends(_own_strategy)])
async def scanner_invest_goldbees(strategy_id: str) -> dict[str, Any]:
    try:
        return invest_goldbees_strategy(strategy_id)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.get("/prtfolio/exit_goldbees/{strategy_id}", dependencies=[Depends(_own_strategy)])
async def scanner_exit_goldbees(strategy_id: str) -> dict[str, Any]:
    try:
        return exit_goldbees_strategy(strategy_id)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.post("/run_backtest")
async def scanner_run_backtest(body: RunBacktestRequest, user: dict = Depends(require_current_user)) -> dict[str, Any]:
    scanner_credits.check_formulas(user, body.formula)  # 403 when the plan does not include a metric used
    ticket = scanner_credits.consume(user)  # 1 credit per backtest (429 when today's are used up)
    try:
        payload = body.model_dump()
        if payload.get("min_price") is None and payload.get("stock_price_min"):
            payload["min_price"] = payload["stock_price_min"]
        if payload.get("max_price") is None and payload.get("stock_price_max"):
            payload["max_price"] = payload["stock_price_max"]
        result = run_scanner_backtest(payload)
        if isinstance(result, dict):
            result["credits"] = scanner_credits.ticket_summary(ticket)
        return result
    except ValueError as exc:
        scanner_credits.refund(ticket)
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except HTTPException:
        scanner_credits.refund(ticket)
        raise
    except Exception as exc:
        scanner_credits.refund(ticket)
        raise HTTPException(status_code=500, detail=str(exc)) from exc


class BacktestHistoryRequest(BaseModel):
    form: Dict[str, Any]
    summary: Optional[Dict[str, Any]] = None
    result: Optional[Dict[str, Any]] = None


@router.get("/backtest_history")
async def scanner_backtest_history(user: dict = Depends(require_current_user)) -> dict[str, Any]:
    return {"items": backtest_history.listing(user)}


@router.post("/backtest_history")
async def scanner_backtest_history_add(body: BacktestHistoryRequest, user: dict = Depends(require_current_user)) -> dict[str, Any]:
    return backtest_history.add(user, body.form, body.summary, body.result)


@router.get("/backtest_history/{item_id}")
async def scanner_backtest_history_one(item_id: str, user: dict = Depends(require_current_user)) -> dict[str, Any]:
    item = backtest_history.get(user, item_id)
    if not item:
        raise HTTPException(status_code=404, detail="This history item was not found.")
    if not item.get("result"):
        raise HTTPException(status_code=410, detail="This saved result expired (results are kept for 6 hours). Run the backtest again.")
    return item


@router.delete("/backtest_history/{item_id}")
async def scanner_backtest_history_delete(item_id: str, user: dict = Depends(require_current_user)) -> dict[str, Any]:
    if not backtest_history.remove(user, item_id):
        raise HTTPException(status_code=404, detail="History item not found.")
    return {"ok": True}


@router.post("/bees_ratio_backtest")
async def scanner_bees_ratio_backtest(body: BeesRatioBacktestRequest, user: dict = Depends(require_current_user)) -> dict[str, Any]:
    ticket = scanner_credits.consume(user)  # 1 credit per backtest (429 when today's are used up)
    try:
        return run_bees_ratio_backtest(body.model_dump())
    except ValueError as exc:
        scanner_credits.refund(ticket)
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except HTTPException:
        scanner_credits.refund(ticket)
        raise
    except Exception as exc:
        scanner_credits.refund(ticket)
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.post("/multi_strategy_reports")
async def scanner_multi_strategy_reports(
    files: list[UploadFile] = File(...),
    strategy_names: list[str] = Form(...),
) -> dict[str, Any]:
    try:
        if len(files) != len(strategy_names):
            raise ValueError("Each uploaded file must have a matching strategy name.")
        payload_files = []
        for file, strategy_name in zip(files, strategy_names):
            payload_files.append({
                "file_name": file.filename or "strategy_report.xls",
                "strategy_name": strategy_name,
                "content": await file.read(),
            })
        return parse_multi_strategy_reports(payload_files)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.post("/rerun_backtest_from_files")
async def scanner_rerun_backtest_from_files(
    files: list[UploadFile] = File(...),
    strategy_names: list[str] = Form(...),
    user: dict = Depends(require_current_user),
) -> dict[str, Any]:
    ticket = scanner_credits.consume(user)  # 1 credit per backtest (429 when today's are used up)
    try:
        if len(files) != len(strategy_names):
            raise ValueError("Each uploaded file must have a matching strategy name.")
        payload_files = []
        for file, strategy_name in zip(files, strategy_names):
            payload_files.append({
                "file_name": file.filename or "strategy_report.xls",
                "strategy_name": strategy_name,
                "content": await file.read(),
            })
        return run_backtest_from_file_inputs(payload_files)
    except ValueError as exc:
        scanner_credits.refund(ticket)
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except HTTPException:
        scanner_credits.refund(ticket)
        raise
    except Exception as exc:
        scanner_credits.refund(ticket)
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.post("/parse_file_input")
async def scanner_parse_file_input(
    file: UploadFile = File(...),
) -> dict[str, Any]:
    try:
        content = await file.read()
        return parse_single_file_inputs(content, file.filename or "strategy.xls")
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@router.post("/run_backtest_multi")
async def scanner_run_backtest_multi(body: dict[str, Any], user: dict = Depends(require_current_user)) -> dict[str, Any]:
    scanner_credits.check_formulas(user, *[s.get("formula") for s in (body.get("strategies") or []) if isinstance(s, dict)])
    ticket = scanner_credits.consume(user)  # 1 credit per backtest (429 when today's are used up)
    try:
        strategies = body.get("strategies")
        if not isinstance(strategies, list) or not strategies:
            raise ValueError("strategies must be a non-empty array.")
        return run_multi_backtest_from_payloads(strategies)
    except ValueError as exc:
        scanner_credits.refund(ticket)
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except HTTPException:
        scanner_credits.refund(ticket)
        raise
    except Exception as exc:
        scanner_credits.refund(ticket)
        raise HTTPException(status_code=500, detail=str(exc)) from exc


# ── finEdge Scanner access: daily backtest credits + investor switch (scanner/credits.py) ──

class ScannerAccessSettingsRequest(BaseModel):
    daily_credits: Optional[int] = None
    investor_scanner_enabled: Optional[bool] = None
    credit_mode: Optional[str] = None               # "daily" | "one_time"
    portfolio_limit_enabled: Optional[bool] = None  # False = unlimited portfolios
    portfolio_limit: Optional[int] = None
    eod_score_enabled: Optional[bool] = None
    portfolio_menu_enabled: Optional[bool] = None


class ScannerUserAccessRequest(BaseModel):
    scanner_enabled: Optional[bool] = None
    daily_credits: Optional[int] = None      # None = leave as is
    clear_daily_credits: bool = False        # True = remove the user's own figure (global applies)
    credit_mode: Optional[str] = None        # user's own mode ("daily" | "one_time")
    portfolio_limit_enabled: Optional[bool] = None
    portfolio_limit: Optional[int] = None
    eod_score_enabled: Optional[bool] = None
    portfolio_menu_enabled: Optional[bool] = None
    clear_menus: bool = False                # True = remove the user's own menu switches (global applies)
    clear_portfolio: bool = False            # True = remove the user's own portfolio cap (global applies)


@router.get("/access/me")
def scanner_access_me(user: dict = Depends(require_current_user)) -> dict[str, Any]:
    """The caller's credits today and whether the scanner menu is on for them."""
    return scanner_credits.status(user)


@router.get("/trial/me")
def scanner_trial_me(user: dict = Depends(require_current_user)) -> dict[str, Any]:
    return scanner_credits.trial_info(str(user.get("_id") or ""))


@router.get("/access/settings")
def scanner_access_settings(user: dict = Depends(require_current_user)) -> dict[str, Any]:
    scanner_credits.require_manager(user)
    return scanner_credits.get_settings()


@router.put("/access/settings")
def scanner_access_settings_update(body: ScannerAccessSettingsRequest, user: dict = Depends(require_current_user)) -> dict[str, Any]:
    return scanner_credits.update_settings(
        user, body.daily_credits, body.investor_scanner_enabled,
        body.credit_mode, body.portfolio_limit_enabled, body.portfolio_limit,
        body.eod_score_enabled, body.portfolio_menu_enabled,
    )


@router.get("/access/users")
def scanner_access_users(user: dict = Depends(require_current_user)) -> dict[str, Any]:
    """Investors the caller manages (a sub-admin: the ones they created; an admin: all)."""
    return scanner_credits.list_managed(user)


@router.put("/access/users/{user_id}")
def scanner_access_user_update(user_id: str, body: ScannerUserAccessRequest, user: dict = Depends(require_current_user)) -> dict[str, Any]:
    return scanner_credits.update_user(
        user, user_id, body.scanner_enabled,
        body.daily_credits if body.daily_credits is not None else ...,
        clear_credits=body.clear_daily_credits,
        credit_mode=body.credit_mode,
        portfolio_limit_enabled=body.portfolio_limit_enabled,
        portfolio_limit=body.portfolio_limit,
        clear_portfolio=body.clear_portfolio,
        eod_score_enabled=body.eod_score_enabled,
        portfolio_menu_enabled=body.portfolio_menu_enabled,
        clear_menus=body.clear_menus,
    )

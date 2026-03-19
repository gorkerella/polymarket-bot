"""
Polymarket BTC + SOL 5-Minute Oracle Arbitrage Bot
===================================================

Usage:
  python main.py --demo      # Overnight test — live UI, simulated P&L, no money
  python main.py --dry-run   # Silent dry run — logs signals only
  python main.py             # Live trading

Strategy:
  Reads the Chainlink BTC/USD and SOL/USD oracles on Polygon — the same
  sources Polymarket uses to settle markets. When an oracle locks in a
  direction in the final seconds (making a flip near-impossible), we bet
  at near-certainty before the token price reflects it.

  Cross-asset correlation between BTC and SOL is tracked and used to
  boost confidence when both agree on direction.

Learning:
  All bet results are persisted to data/history.jsonl. The learner
  continuously computes patterns (win rate by hour, signal source,
  confidence bucket, cross-asset correlation) and feeds confidence
  adjustments back into the strategy.
"""

import argparse
import asyncio
import sys
import time
from datetime import datetime, timezone
from typing import Optional

from loguru import logger

from src.arbitrage import ArbitrageMonitor
from src.config import Config
from src.data_streams import DataStreamsReader
from src.demo_tracker import DemoTracker
from src.learner import Learner
from src.market_manager import MarketManager
from src.oracle_reader import ChainlinkOracle
from src.price_feed import BinancePriceFeed
from src.risk_manager import RiskManager
from src.sol_market_manager import SolMarketManager
from src.sol_oracle_reader import ChainlinkSolOracle
from src.sol_price_feed import BinanceSolPriceFeed
from src.sol_strategy import SolStrategy
from src.strategy import Strategy
from src.trader import Trader
from src.web_ui import WebUI
from src.orderbook_feed import OrderBookFeed
from src.pyth_feed import PythFeed
from src.outcome_cache import OutcomeCache
from src.multi_exchange_feed import MultiExchangeFeed
from src.strategy_agent import StrategyAgent
from src.market_regime import MarketRegimeDetector


def parse_args():
    parser = argparse.ArgumentParser(description="Polymarket BTC+SOL 5-min oracle arb bot")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--demo",    action="store_true", help="Demo: live UI + simulated P&L, no real trades")
    mode.add_argument("--dry-run", action="store_true", help="Dry run: log signals only, no real trades")
    return parser.parse_args()


async def run(demo: bool = False, dry_run: bool = False):
    config = Config()
    fake   = demo or dry_run

    if not fake and (not config.POLYMARKET_PRIVATE_KEY or not config.POLYMARKET_FUNDER):
        logger.error("POLYMARKET_PRIVATE_KEY and POLYMARKET_FUNDER must be set in .env")
        sys.exit(1)

    # --- Learning engine (persistent across sessions) ---
    learner = Learner()
    insights = learner.get_insights()
    if insights.get("total_bets", 0) > 0:
        logger.info(
            f"Learner loaded: {insights['total_bets']} historical bets | "
            f"win rate {insights['overall_win_rate']:.0%} | "
            f"P&L ${insights['total_pnl']:+.2f}"
        )
    else:
        logger.info("Learner initialized — no historical data yet, will learn as bets resolve")

    # --- Data Streams (actual settlement source) --- v4: now passed to strategies
    data_streams = DataStreamsReader()

    # --- New data sources (V5PLUS infrastructure upgrades) ---
    orderbook_feed = OrderBookFeed()
    pyth_feed = PythFeed()
    multi_exchange = MultiExchangeFeed()

    # --- Core components: BTC ---
    btc_price_feed     = BinancePriceFeed()
    btc_market_manager = MarketManager()
    btc_strategy       = Strategy(config, learner, data_streams=data_streams)
    btc_oracle         = ChainlinkOracle(config.POLYGON_RPC_URL)

    # --- Core components: SOL ---
    sol_price_feed     = BinanceSolPriceFeed()
    sol_market_manager = SolMarketManager()
    sol_strategy       = SolStrategy(config, learner, data_streams=data_streams)
    sol_oracle         = ChainlinkSolOracle(config.POLYGON_RPC_URL)

    # --- Shared outcome cache (ensures all trackers resolve consistently) ---
    outcome_cache = OutcomeCache()

    # --- Market regime detector ---
    market_regime = MarketRegimeDetector()

    # --- Autonomous Strategy Agent (research lab + live strategy recommender) ---
    strategy_agent = StrategyAgent(data_streams=data_streams, outcome_cache=outcome_cache,
                                    multi_exchange=multi_exchange, pyth=pyth_feed,
                                    regime_detector=market_regime)

    # --- Arbitrage monitor ---
    arb_monitor = ArbitrageMonitor(min_spread=0.03)

    # --- Shared risk manager ---
    risk_manager = RiskManager(
        max_daily_loss=config.MAX_DAILY_LOSS_USDC,
        max_open_positions=config.MAX_OPEN_POSITIONS,
    )

    # --- Tracker + UI ---
    tracker: Optional[DemoTracker] = None
    ui: Optional[WebUI] = None

    if demo:
        tracker = DemoTracker(outcome_cache=outcome_cache)
        logger.remove()
        logger.add("demo_session.log", rotation="50 MB", level="INFO")
        ui = WebUI(tracker, btc_oracle, sol_oracle, learner, arb_monitor,
                   strategy_agent=strategy_agent)
        ui.mode = "DEMO"
    elif not dry_run:
        tracker = DemoTracker(outcome_cache=outcome_cache)
        logger.add("live_session.log", rotation="50 MB", level="INFO")
        ui = WebUI(tracker, btc_oracle, sol_oracle, learner, arb_monitor,
                   strategy_agent=strategy_agent)
        ui.mode = "LIVE"

    # --- Live trader ---
    trader: Optional[Trader] = None
    if not fake:
        trader = Trader(
            config.POLYMARKET_PRIVATE_KEY,
            config.POLYMARKET_FUNDER,
            config.POLYMARKET_HOST,
            config.CHAIN_ID,
        )
        balance = trader.get_balance()
        logger.info(f"Wallet USDC balance: ${balance:.2f}")
        if ui:
            ui.wallet_balance = balance
        if balance < config.MAX_BET_USDC:
            logger.error(
                f"Insufficient balance (${balance:.2f}) — need at least ${config.MAX_BET_USDC:.2f}"
            )
            sys.exit(1)

    # Pre-mark windows that already have bets from previous sessions
    if tracker:
        for _bet in tracker.bets:
            if _bet.slug.startswith("sol-"):
                sol_market_manager._bet_placed_for.add(_bet.slug)
            else:
                btc_market_manager._bet_placed_for.add(_bet.slug)

    # Active position tracking per asset
    _btc_active_slug: Optional[str] = None
    _sol_active_slug: Optional[str] = None

    # Correlated-bet protection: track what was bet this window so the
    # 2nd asset can skip if both would bet the same direction
    _window_bets: dict = {}  # window_ts -> {"direction": str, "asset": str}

    # ------------------------------------------------------------------
    # BTC price callback
    # ------------------------------------------------------------------
    async def on_btc_price(update):
        nonlocal _btc_active_slug
        market = btc_market_manager.current_market

        if _btc_active_slug and (not market or market.slug != _btc_active_slug):
            real_pnl = 0.0
            if tracker:
                resolved = [b for b in tracker.bets if b.slug == _btc_active_slug and b.resolved]
                if resolved:
                    real_pnl = resolved[-1].pnl
            risk_manager.close_position(real_pnl)
            _btc_active_slug = None

        if market:
            btc_oracle.on_new_window(market.slug)

        btc_strategy.on_price_update(update, market)

        # Feed BTC price to regime detector for macro trend
        market_regime.on_btc_price(update.price)

        if market:
            o_close = btc_oracle.current_price if btc_oracle.available else 0
            o_open = btc_oracle.open_price if btc_oracle.available else 0
            ds_close = data_streams.btc_price if data_streams.connected else 0

            # Capture oracle prices into shared cache while window is active
            outcome_cache.capture_window_prices(market.slug, o_open, o_close, ds_close)

            # Feed oracle-binance divergence for regime analysis
            if o_close and update.price:
                market_regime.on_divergence(o_close, update.price)

            s_left = btc_market_manager.seconds_until_close()

            # Strategy Agent — runs all 50 strategies for data collection (research lab)
            strategy_agent.on_price_update(update, market)
            if s_left is not None:
                strategy_agent.check_signals(
                    market, s_left, btc_oracle,
                    oracle_open=o_open, oracle_close=o_close, ds_close=ds_close,
                )

            # Feed regime detector when windows resolve
            for bet in strategy_agent.bets:
                if bet.resolved and bet.actual_outcome and not getattr(bet, '_regime_fed', False):
                    market_regime.on_window_close(
                        bet.slug, bet.actual_outcome,
                        o_open or 0, o_close or 0,
                    )
                    bet._regime_fed = True

        if tracker:
            # v5: Pass oracle prices for fast resolution (no API wait)
            o_close = btc_oracle.current_price if btc_oracle.available else 0
            o_open = btc_oracle.open_price if btc_oracle.available else 0
            # Also try Data Streams price as closer to settlement
            ds_close = data_streams.btc_price if data_streams.connected else 0
            tracker.resolve_pending(
                update.price,
                oracle_close_price=ds_close or o_close or 0,
                oracle_open_price=o_open or 0,
            )
            _feed_learner_btc(tracker, learner, update.price)

        move = btc_strategy.current_move_usd()
        if ui and market:
            ui.tick_btc(update.price, market, btc_strategy._open_price, move, config.MIN_MOVE_USD)
        elif ui:
            ui.tick_btc(update.price, None, None)

        # Arb check on BTC market
        if market:
            secs = max(0.0, market.window_end - time.time())
            opp = arb_monitor.check_opportunity("BTC", market.up_price, market.down_price, market.slug, secs)
            if opp and demo:
                arb_monitor.simulate_execution(opp)
            arb_monitor.resolve_pending()

        if not market:
            return
        if btc_market_manager.already_bet(market.slug):
            return

        seconds_left = btc_market_manager.seconds_until_close()
        if seconds_left is None:
            return

        # Update thinking state
        if ui:
            _update_thinking(ui, "btc", market, seconds_left, btc_oracle, btc_strategy, risk_manager, learner)

        can_trade, reason = risk_manager.can_trade()
        if not can_trade:
            if ui:
                ui.log_activity("risk", reason, "btc")
            return

        # Agent-driven trading: get signal from recommended strategy
        o_close = btc_oracle.current_price if btc_oracle.available else 0
        o_open = btc_oracle.open_price if btc_oracle.available else 0
        ds_close = data_streams.btc_price if data_streams.connected else 0
        signal = strategy_agent.get_live_signal(
            market, seconds_left, btc_oracle,
            oracle_open=o_open, oracle_close=o_close, ds_close=ds_close,
        )

        if not signal:
            return

        btc_market_manager.mark_bet(market.slug)
        risk_manager.open_position(signal.bet_size_usdc, signal.direction, market.slug)
        _btc_active_slug = market.slug

        # v4: Notify SOL strategy that BTC fired — enables paired betting
        sol_strategy.notify_btc_signal(int(market.window_end))

        if ui:
            ui.signal_fired("BTC", signal.direction, signal.confidence, signal.bet_size_usdc)
            ui.log_activity("info", f"Signal fired: {signal.direction} ${signal.bet_size_usdc:.0f} conf={signal.confidence:.0%} [{signal.signal_source}]", "btc")

            # Build reasoning for thinking log
            reasons = []
            reasons.append(f"Binance move: ${move:+.0f} from open" if move else "Binance: no move data")
            if btc_oracle.available and btc_oracle.current_price and btc_oracle.open_price:
                omove = btc_oracle.current_price - btc_oracle.open_price
                reasons.append(f"Oracle move: ${omove:+.0f} ({signal.signal_source})")
            reasons.append(f"Timing: {signal.snipe_timing}s before close, {seconds_left:.0f}s left")
            traj = btc_oracle.get_trajectory() if btc_oracle.available else {}
            if traj.get("trending"):
                reasons.append(f"Oracle trending {traj.get('trend_direction', '?')}")
            if traj.get("rounds", 0) > 0:
                reasons.append(f"Oracle: {traj['rounds']} rounds, avg move ${abs(traj.get('avg_round_move', 0)):.1f}")
            if btc_strategy._consecutive_losses >= 3:
                reasons.append(f"Loss streak active ({btc_strategy._consecutive_losses}) — bet size reduced")
            if learner.is_choppy():
                reasons.append("Market detected as choppy — reduced sizing")
            ui.log_signal_reasoning("BTC", signal.direction, signal.confidence,
                                     signal.bet_size_usdc, signal.signal_source, reasons)

        if demo and tracker:
            tracker.record(signal, market.window_end, btc_strategy._open_price or update.price, market.slug)
        elif dry_run:
            logger.info(
                f"[DRY RUN] BTC {signal.direction} ${signal.bet_size_usdc:.2f} "
                f"@ {signal.token_price:.3f} | conf={signal.confidence:.0%} | "
                f"source={signal.signal_source} | move={signal.move_pct:+.3f}%"
            )
        else:
            result = trader.place_trade(signal)
            if result is None:
                risk_manager.close_position(-signal.bet_size_usdc)
                _btc_active_slug = None
                btc_market_manager._bet_placed_for.discard(market.slug)
                if ui:
                    ui.log_activity("fail", f"Order failed: {signal.direction} ${signal.bet_size_usdc:.0f} — FOK not filled", "btc")
            elif tracker:
                tracker.record(signal, market.window_end, btc_strategy._open_price or update.price, market.slug)

    # ------------------------------------------------------------------
    # SOL price callback
    # ------------------------------------------------------------------
    async def on_sol_price(update):
        nonlocal _sol_active_slug
        market = sol_market_manager.current_market

        if _sol_active_slug and (not market or market.slug != _sol_active_slug):
            real_pnl = 0.0
            if tracker:
                resolved = [b for b in tracker.bets if b.slug == _sol_active_slug and b.resolved]
                if resolved:
                    real_pnl = resolved[-1].pnl
            risk_manager.close_position(real_pnl)
            _sol_active_slug = None

        if market:
            sol_oracle.on_new_window(market.slug)

        sol_strategy.on_price_update(update, market)

        if tracker:
            # v5: Pass oracle prices for fast resolution
            o_close = sol_oracle.current_price if sol_oracle.available else 0
            o_open = sol_oracle.open_price if sol_oracle.available else 0
            ds_close = data_streams.sol_price if data_streams.connected else 0

            # Capture SOL oracle prices into shared cache
            if market:
                outcome_cache.capture_window_prices(market.slug, o_open, o_close, ds_close)

            tracker.resolve_pending(
                update.price,
                oracle_close_price=ds_close or o_close or 0,
                oracle_open_price=o_open or 0,
            )
            _feed_learner_sol(tracker, learner, update.price)

        move = sol_strategy.current_move_usd()
        if ui and market:
            ui.tick_sol(update.price, market, sol_strategy._open_price, move, config.SOL_MIN_MOVE_USD)
        elif ui:
            ui.tick_sol(update.price, None, None)

        # Arb check on SOL market
        if market:
            secs = max(0.0, market.window_end - time.time())
            opp = arb_monitor.check_opportunity("SOL", market.up_price, market.down_price, market.slug, secs)
            if opp and demo:
                arb_monitor.simulate_execution(opp)
            arb_monitor.resolve_pending()

        if not market:
            return
        if sol_market_manager.already_bet(market.slug):
            return

        seconds_left = sol_market_manager.seconds_until_close()
        if seconds_left is None:
            return

        if ui:
            _update_thinking(ui, "sol", market, seconds_left, sol_oracle, sol_strategy, risk_manager, learner)

        can_trade, reason = risk_manager.can_trade()
        if not can_trade:
            if ui:
                ui.log_activity("risk", reason, "sol")
            return

        if demo:
            signal = sol_strategy.get_demo_signal(market, seconds_left, sol_oracle)
        else:
            signal = sol_strategy.get_snipe_signal(market, seconds_left, sol_oracle)

        if not signal:
            if ui and sol_strategy.last_skip_reason:
                ui.log_activity("skip", sol_strategy.last_skip_reason, "sol")
                sol_strategy.last_skip_reason = None
            return

        sol_market_manager.mark_bet(market.slug)
        risk_manager.open_position(signal.bet_size_usdc, signal.direction, market.slug)
        _sol_active_slug = market.slug

        if ui:
            ui.signal_fired("SOL", signal.direction, signal.confidence, signal.bet_size_usdc)
            ui.log_activity("info", f"Signal fired: {signal.direction} ${signal.bet_size_usdc:.0f} conf={signal.confidence:.0%} [{signal.signal_source}]", "sol")

            # Build reasoning for thinking log
            reasons = []
            sol_move = sol_strategy.current_move_usd()
            reasons.append(f"Binance move: ${sol_move:+.2f} from open" if sol_move else "Binance: no move data")
            if sol_oracle.available and sol_oracle.current_price and sol_oracle.open_price:
                omove = sol_oracle.current_price - sol_oracle.open_price
                reasons.append(f"Oracle move: ${omove:+.2f} ({signal.signal_source})")
            reasons.append(f"Timing: {signal.snipe_timing}s before close, {seconds_left:.0f}s left")
            reasons.append("Paired with BTC signal this window")
            traj = sol_oracle.get_trajectory() if sol_oracle.available else {}
            if traj.get("trending"):
                reasons.append(f"Oracle trending {traj.get('trend_direction', '?')}")
            ui.log_signal_reasoning("SOL", signal.direction, signal.confidence,
                                     signal.bet_size_usdc, signal.signal_source, reasons)

        if demo and tracker:
            tracker.record(signal, market.window_end, sol_strategy._open_price or update.price, market.slug)
        elif dry_run:
            logger.info(
                f"[DRY RUN] SOL {signal.direction} ${signal.bet_size_usdc:.2f} "
                f"@ {signal.token_price:.3f} | conf={signal.confidence:.0%} | "
                f"source={signal.signal_source} | move={signal.move_pct:+.3f}%"
            )
        else:
            result = trader.place_trade(signal)
            if result is None:
                risk_manager.close_position(-signal.bet_size_usdc)
                _sol_active_slug = None
                sol_market_manager._bet_placed_for.discard(market.slug)
                if ui:
                    ui.log_activity("fail", f"Order failed: {signal.direction} ${signal.bet_size_usdc:.0f} — FOK not filled", "sol")
            elif tracker:
                tracker.record(signal, market.window_end, sol_strategy._open_price or update.price, market.slug)

    btc_price_feed.add_callback(on_btc_price)
    sol_price_feed.add_callback(on_sol_price)

    # ------------------------------------------------------------------
    # Thinking state builder
    # ------------------------------------------------------------------
    _last_thinking_update = [0.0]  # mutable ref for throttling

    def _update_thinking(web_ui, asset, market, seconds_left, oracle, strategy, risk_mgr, lrn):
        now = time.time()
        if now - _last_thinking_update[0] < 1.0:
            return  # Throttle to 1 update/sec
        _last_thinking_update[0] = now

        # Determine what bot is currently doing
        secs = int(seconds_left)
        snipe_window = config.SNIPE_SECONDS

        if secs > 60:
            main_msg = f"Monitoring {asset.upper()} window — {secs}s left, watching price action"
        elif secs > snipe_window:
            main_msg = f"Window closing in {secs}s — evaluating {asset.upper()} move direction"
        elif secs > 0:
            main_msg = f"SNIPE ZONE — {secs}s left, scanning for {asset.upper()} signal"
        else:
            main_msg = f"Window expired — waiting for next {asset.upper()} window"

        # Build per-asset state
        oracle_str = ""
        if oracle and oracle.available and oracle.current_price and oracle.open_price:
            omove = oracle.current_price - oracle.open_price
            odir = "Up" if omove > 0 else "Down"
            _, cert = oracle.get_signal(seconds_left)
            oracle_str = f"{asset.upper()} oracle: ${omove:+.2f} ({odir}) certainty={cert:.0%}"

        btc_str = ""
        sol_str = ""
        if asset == "btc":
            move = btc_strategy.current_move_usd()
            lock = btc_strategy._locked_direction
            btc_str = f"BTC move: ${move:+.0f}" if move else "BTC: awaiting data"
            if lock:
                btc_str += f" [locked {lock}]"
        else:
            move = sol_strategy.current_move_usd()
            lock = sol_strategy._locked_direction
            sol_str = f"SOL move: ${move:+.2f}" if move else "SOL: awaiting data"
            if lock:
                sol_str += f" [locked {lock}]"

        risk_str = f"Daily P&L: ${risk_mgr.daily_pnl:+.2f} | Open: {risk_mgr.open_positions}/{risk_mgr.max_open_positions}"

        learner_str = ""
        ins = lrn.get_insights()
        if ins.get("total_bets", 0) > 0:
            learner_str = f"{ins['total_bets']} bets learned, WR={ins['overall_win_rate']:.0%}"

        web_ui.set_thinking(
            main=main_msg,
            btc_state=btc_str or None,
            sol_state=sol_str or None,
            risk_state=risk_str,
            oracle_state=oracle_str or None,
            learner_state=learner_str or None,
        )

    # ------------------------------------------------------------------
    # Learner feed helpers — record resolved bets to persistent storage
    # ------------------------------------------------------------------
    # Seed from existing learner records to avoid re-recording on restart
    _learner_recorded: set[str] = set()
    for _rec in learner.get_records():
        _slug_hint = _rec.get("asset", "") + ":" + _rec.get("direction", "")
        _learner_recorded.add(_slug_hint)
    # Also seed from tracker's already-resolved bets (loaded from disk)
    if tracker:
        for _bet in tracker.bets:
            if _bet.resolved:
                _learner_recorded.add(f"{_bet.slug}:{_bet.direction}")

    def _feed_learner_btc(trk: DemoTracker, lrn: Learner, btc_price: float):
        for bet in trk.bets:
            if not bet.resolved:
                continue
            key = f"{bet.slug}:{bet.direction}"
            if key in _learner_recorded:
                continue
            _learner_recorded.add(key)

            # v4: Feed circuit breaker + Thompson sampling bandit
            btc_strategy.report_result(bet.won, snipe_timing=getattr(bet, 'snipe_timing', 0))

            # Log result reasoning to thinking log
            if ui:
                result_reasons = []
                result_reasons.append(f"Bet {bet.direction} at ${bet.token_price:.3f}, size ${bet.bet_size:.0f}")
                if bet.opening_price:
                    actual_move = bet.opening_price * bet.move_pct / 100
                    result_reasons.append(f"Price moved ${actual_move:+.0f} ({bet.move_pct:+.3f}%) from open")
                outcome = getattr(bet, 'actual_outcome', None)
                if outcome:
                    if bet.won:
                        result_reasons.append(f"Market settled {outcome} — matched our {bet.direction} bet")
                    else:
                        result_reasons.append(f"Market settled {outcome} — went against our {bet.direction} bet")
                result_reasons.append(f"Signal: {bet.signal_source}, conf={bet.confidence:.0%}")
                timing = getattr(bet, 'snipe_timing', 0)
                if timing:
                    result_reasons.append(f"Entry timing: {timing}s before close")
                ui.log_result_reasoning("BTC", bet.direction, bet.won, bet.pnl, result_reasons)

            # Capture new source data for analysis
            traj = btc_oracle.get_trajectory()
            vel = btc_market_manager.get_token_velocity()

            # v5: Get richer intra-window data
            window_data = btc_strategy.get_window_data() if hasattr(btc_strategy, 'get_window_data') else {}

            lrn.record_bet({
                "asset": "btc",
                "direction": bet.direction,
                "signal_source": bet.signal_source,
                "confidence": bet.confidence,
                "bet_size": bet.bet_size,
                "token_price": bet.token_price,
                "move_usd": bet.opening_price * bet.move_pct / 100 if bet.opening_price else 0,
                "move_pct": bet.move_pct,
                "won": bet.won,
                "pnl": bet.pnl,
                "btc_price_at_signal": btc_price,
                "sol_price_at_signal": sol_price_feed.current_price,
                # Oracle state
                "oracle_trending": traj.get("trending", False),
                "oracle_trend_direction": traj.get("trend_direction"),
                "oracle_direction_changes": traj.get("direction_changes", 0),
                "oracle_rounds": traj.get("rounds", 0),
                "oracle_avg_round_move": traj.get("avg_round_move", 0),
                # Token/market state
                "token_moved_from_50": vel.get("moved_from_50", 0),
                "others_acting": vel.get("others_acting", False),
                "token_up_velocity": vel.get("up_velocity", 0),
                "snipe_timing": getattr(bet, 'snipe_timing', 0),
                "seconds_left_at_signal": bet.window_end - bet.placed_at,
                # v5: Richer data for learning
                "binance_window_range": window_data.get("binance_window_range", 0),
                "binance_direction_flips": window_data.get("binance_direction_flips", 0),
                "binance_tick_count": window_data.get("binance_tick_count", 0),
                "adaptive_min_move": window_data.get("adaptive_min_move"),
                "token_spread": abs(market.up_price - market.down_price) if market and market.up_price and market.down_price else None,
                "ds_btc_price": data_streams.btc_price if data_streams.connected else None,
                "ds_sol_price": data_streams.sol_price if data_streams.connected else None,
            })

    def _feed_learner_sol(trk: DemoTracker, lrn: Learner, sol_price: float):
        for bet in trk.bets:
            if not bet.resolved:
                continue
            if not bet.slug.startswith("sol-"):
                continue
            key = f"{bet.slug}:{bet.direction}"
            if key in _learner_recorded:
                continue
            _learner_recorded.add(key)

            # v4: Feed circuit breaker + Thompson sampling bandit
            sol_strategy.report_result(bet.won, snipe_timing=getattr(bet, 'snipe_timing', 0))

            # Log result reasoning to thinking log
            if ui:
                result_reasons = []
                result_reasons.append(f"Bet {bet.direction} at ${bet.token_price:.3f}, size ${bet.bet_size:.0f}")
                if bet.opening_price:
                    actual_move = bet.opening_price * bet.move_pct / 100
                    result_reasons.append(f"Price moved ${actual_move:+.2f} ({bet.move_pct:+.3f}%) from open")
                outcome = getattr(bet, 'actual_outcome', None)
                if outcome:
                    if bet.won:
                        result_reasons.append(f"Market settled {outcome} — matched our {bet.direction} bet")
                    else:
                        result_reasons.append(f"Market settled {outcome} — went against our {bet.direction} bet")
                result_reasons.append(f"Signal: {bet.signal_source}, conf={bet.confidence:.0%}")
                ui.log_result_reasoning("SOL", bet.direction, bet.won, bet.pnl, result_reasons)

            traj = sol_oracle.get_trajectory()
            vel = sol_market_manager.get_token_velocity()

            lrn.record_bet({
                "asset": "sol",
                "direction": bet.direction,
                "signal_source": bet.signal_source,
                "confidence": bet.confidence,
                "bet_size": bet.bet_size,
                "token_price": bet.token_price,
                "move_usd": bet.opening_price * bet.move_pct / 100 if bet.opening_price else 0,
                "move_pct": bet.move_pct,
                "won": bet.won,
                "pnl": bet.pnl,
                "btc_price_at_signal": btc_price_feed.current_price,
                "sol_price_at_signal": sol_price,
                # Oracle state
                "oracle_trending": traj.get("trending", False),
                "oracle_trend_direction": traj.get("trend_direction"),
                "oracle_direction_changes": traj.get("direction_changes", 0),
                "oracle_rounds": traj.get("rounds", 0),
                "oracle_avg_round_move": traj.get("avg_round_move", 0),
                # Token/market state
                "token_moved_from_50": vel.get("moved_from_50", 0),
                "others_acting": vel.get("others_acting", False),
                "token_up_velocity": vel.get("up_velocity", 0),
                "snipe_timing": getattr(bet, 'snipe_timing', 0),
                "seconds_left_at_signal": bet.window_end - bet.placed_at,
                # v5: Richer data
                "token_spread": abs(market.up_price - market.down_price) if market and market.up_price and market.down_price else None,
                "ds_btc_price": data_streams.btc_price if data_streams.connected else None,
                "ds_sol_price": data_streams.sol_price if data_streams.connected else None,
            })

    # ------------------------------------------------------------------
    # Status logger
    # ------------------------------------------------------------------
    _hourly_counter = [0]  # mutable counter for hourly tasks
    async def status_logger():
        while True:
            await asyncio.sleep(60)
            _hourly_counter[0] += 1
            # Cleanup stale outcome cache entries (older than 1 hour)
            outcome_cache.cleanup_old(3600)

            # Hourly agent analysis
            if _hourly_counter[0] % 60 == 0:
                strategy_agent.run_hourly_analysis()

            if not demo:
                logger.info(risk_manager.summary())
                # Refresh wallet balance in live mode
                if trader and ui:
                    try:
                        ui.wallet_balance = trader.get_balance()
                    except Exception:
                        pass

            # Log oracle status
            for name, orc in [("BTC", btc_oracle), ("SOL", sol_oracle)]:
                if orc.available:
                    move_str = ""
                    if orc.open_price and orc.current_price:
                        m = orc.current_price - orc.open_price
                        move_str = f"  oracle_move=${m:+.2f}"
                    logger.info(f"{name} Oracle: ${orc.current_price:,.2f}{move_str}")

            # Log learner insights periodically
            ins = learner.get_insights()
            if ins.get("total_bets", 0) > 0:
                corr = ins.get("correlation", {})
                corr_str = f"BTC-SOL corr={corr.get('correlation_same_direction_pct', 0):.0f}%" if corr.get("pair_count", 0) >= 3 else ""
                logger.info(
                    f"Learner: {ins['total_bets']} bets | "
                    f"WR={ins['overall_win_rate']:.0%} | "
                    f"P&L=${ins['total_pnl']:+.2f} | "
                    f"{corr_str}"
                )

    mode_str = "Demo" if demo else ("Dry run" if dry_run else "Live trading")
    logger.info(f"{mode_str} started — BTC + SOL | oracle: {config.POLYGON_RPC_URL}")

    tasks = [
        btc_price_feed.run(),
        sol_price_feed.run(),
        btc_market_manager.run(),
        sol_market_manager.run(),
        btc_oracle.run(),
        sol_oracle.run(),
        data_streams.run(),
        orderbook_feed.run(),
        pyth_feed.run(),
        multi_exchange.run(),
        status_logger(),
    ]
    if ui:
        tasks.append(ui.run())

    try:
        await asyncio.gather(*tasks)
    finally:
        await btc_oracle.stop()
        await sol_oracle.stop()


if __name__ == "__main__":
    args = parse_args()
    try:
        asyncio.run(run(demo=args.demo, dry_run=args.dry_run))
    except KeyboardInterrupt:
        logger.info("Bot stopped.")

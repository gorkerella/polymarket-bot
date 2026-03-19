"""
Strategy V4 (Shadow) — runs alongside v5 for A/B comparison.

This is the v4 strategy frozen in time: Thompson sampling timings,
no token price gate, old learner floor at 0.90. Used to compare
against v5's stricter filters on the same market data.
"""

import random
from typing import Optional, TYPE_CHECKING

from loguru import logger

from .market_manager import BtcMarket
from .price_feed import PriceUpdate
from .strategy import TradeSignal

if TYPE_CHECKING:
    from .oracle_reader import ChainlinkOracle
    from .data_streams import DataStreamsReader
    from .learner import Learner


class TimingBanditV4:
    """Thompson sampling from v4."""

    def __init__(self, timings):
        self.timings = timings
        self._alpha = {t: 1.0 for t in timings}
        self._beta = {t: 1.0 for t in timings}

    def select(self):
        samples = {t: random.betavariate(self._alpha[t], self._beta[t]) for t in self.timings}
        return max(samples, key=samples.get)

    def update(self, timing, won):
        if timing not in self._alpha:
            return
        if won:
            self._alpha[timing] += 1.0
        else:
            self._beta[timing] += 1.0


class StrategyV4:
    """V4 strategy — shadow mode, no real trades, just signals + tracking."""

    TIMINGS = [5, 15, 25]

    def __init__(self, config, learner: Optional["Learner"] = None,
                 data_streams: Optional["DataStreamsReader"] = None):
        self.config = config
        self.learner = learner
        self.data_streams = data_streams

        self._window_slug: Optional[str] = None
        self._open_price: Optional[float] = None
        self._ticks: list[tuple[float, float]] = []
        self._locked_direction: Optional[str] = None
        self._fired: bool = False
        self.last_skip_reason: Optional[str] = None
        self._window_count: int = 0
        self._timing_bandit = TimingBanditV4(self.TIMINGS)

        self._consecutive_losses: int = 0
        self._cooldown_windows: int = 0

    def on_price_update(self, update: PriceUpdate, market: Optional[BtcMarket]):
        if not market:
            return
        if market.slug != self._window_slug:
            self._window_slug = market.slug
            self._open_price = None
            self._ticks.clear()
            self._locked_direction = None
            self._fired = False
            self._window_count += 1
            if self._cooldown_windows > 0:
                self._cooldown_windows -= 1

        if self._open_price is None:
            self._open_price = update.price

        self._ticks.append((update.timestamp, update.price))

    def get_signal(
        self,
        market: "BtcMarket",
        seconds_until_close: float,
        oracle: Optional["ChainlinkOracle"] = None,
    ) -> Optional[TradeSignal]:

        if self._fired:
            return None

        if self._cooldown_windows > 0:
            return None

        # v4 kept hours 16-17 skip
        from datetime import datetime, timezone as tz
        current_hour = datetime.now(tz.utc).hour
        if current_hour in (16, 17):
            return None

        if not self._open_price or not self._ticks:
            return None

        current_price = self._ticks[-1][1]
        move_usd = current_price - self._open_price
        move_pct = move_usd / self._open_price * 100

        if abs(move_usd) >= self.config.MIN_MOVE_USD and self._locked_direction is None:
            self._locked_direction = "Up" if move_usd > 0 else "Down"

        oracle_direction: Optional[str] = None
        oracle_certainty: float = 0.0

        if oracle and oracle.available:
            ds_price = None
            if self.data_streams:
                ds_price = self.data_streams.get_settlement_price("btc/usd")
            oracle_direction, oracle_certainty = oracle.get_signal(
                seconds_until_close, binance_price=ds_price or current_price
            )

        # v4 anti-trend filter
        if oracle and oracle.available and oracle_direction and hasattr(oracle, 'get_trajectory'):
            traj = oracle.get_trajectory()
            if traj.get("trending") and traj.get("trend_direction"):
                if oracle_direction != traj["trend_direction"]:
                    return None
            # v4 had 6-7 rounds filter
            rounds = traj.get("rounds", 0)
            if 6 <= rounds <= 7:
                return None
            # v4 had avg move filter
            avg_move = abs(traj.get("avg_round_move", 0))
            if rounds >= 2 and avg_move < 5.0:
                return None

        market_choppy = self.learner.is_choppy() if self.learner else False

        # CASE 1: Oracle lock with Thompson sampling timing
        if oracle_direction and oracle_certainty >= self.config.ORACLE_CERTAINTY_THRESHOLD:
            snipe_timing = self._timing_bandit.select()
            if seconds_until_close > snipe_timing or seconds_until_close < 1:
                return None

            direction = oracle_direction
            confidence = oracle_certainty
            conf_scale = min((confidence - 0.80) / 0.15, 1.0)
            if market_choppy:
                bet_size = round(max(10, self.config.MAX_BET_USDC * 0.3 * conf_scale), 2)
            else:
                bet_size = round(max(self.config.MAX_BET_USDC * 0.5, self.config.MAX_BET_USDC * conf_scale), 2)
            source = "oracle_lock"

        # CASE 2: Oracle + Binance agree
        elif (oracle_direction and oracle_certainty >= 0.75
              and self._locked_direction
              and oracle_direction == self._locked_direction):
            if seconds_until_close > self.config.SNIPE_SECONDS or seconds_until_close < 1:
                return None
            if self._locked_direction == "Up" and move_usd < self.config.MIN_MOVE_USD:
                return None
            if self._locked_direction == "Down" and move_usd > -self.config.MIN_MOVE_USD:
                return None

            direction = oracle_direction
            confidence = max(0.85, oracle_certainty)
            bet_scale = min(abs(move_usd) / (self.config.MIN_MOVE_USD * 2), 1.0)
            bet_size = round(max(self.config.MAX_BET_USDC * 0.7, self.config.MAX_BET_USDC * bet_scale), 2)
            source = "oracle+binance"
        else:
            return None

        # v4 learner with OLD floor at 0.90
        if self.learner:
            hour = datetime.now(tz.utc).hour
            confidence = self.learner.adjust_confidence(
                confidence, "btc", source, hour, move_usd,
                move_pct=move_pct, direction=direction,
            )
            if source == "oracle+binance":
                confidence = max(confidence, 0.75)
            else:
                confidence = max(confidence, self.config.ORACLE_CERTAINTY_THRESHOLD)

        token_id = market.up_token_id if direction == "Up" else market.down_token_id
        token_price = market.up_price if direction == "Up" else market.down_price

        if self._consecutive_losses >= 3:
            bet_size = round(bet_size * 0.5, 2)

        bet_size = min(round(bet_size, 2), self.config.MAX_BET_USDC)

        if not token_id:
            return None

        # v4 Binance recheck
        latest_move = self._ticks[-1][1] - self._open_price
        binance_dir_now = "Up" if latest_move > 0 else "Down"
        if direction != binance_dir_now and abs(latest_move) > 5:
            return None

        self._fired = True

        # For CASE 1 (oracle lock), snipe_timing was set by the bandit.
        # For CASE 2 (oracle+binance), use actual seconds left.
        if source == "oracle_lock":
            active_timing = snipe_timing
        else:
            active_timing = int(seconds_until_close)

        return TradeSignal(
            direction=direction,
            confidence=confidence,
            token_id=token_id,
            token_price=token_price,
            bet_size_usdc=bet_size,
            move_usd=move_usd,
            move_pct=move_pct,
            signal_source=source,
            snipe_timing=active_timing,
        )

    def report_result(self, won: bool, snipe_timing: int = 0):
        if snipe_timing > 0:
            self._timing_bandit.update(snipe_timing, won)
        if won:
            self._consecutive_losses = 0
        else:
            self._consecutive_losses += 1
            if self._consecutive_losses >= 5:
                self._cooldown_windows = 2

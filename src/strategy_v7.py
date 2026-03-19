"""
Strategy V7: "Proven Edge" — Only bets when data-proven conditions align.

Built from 259 API-confirmed bets. Hard binary filters, no scoring.

Key findings:
  - Token price: ONLY 0.47-0.495 (76.9% WR, +$457)
  - Bet size: fixed $18-20 range (60.6% WR, +$667)
  - Entry timing: 21-25s preferred (57.4% WR), also 11-15s (55.7% WR)
  - Skip 6-10s (50% coin flip)
  - Require oracle direction with certainty >= 0.75
  - Require Binance agreement (move >= $15 same direction as oracle)
  - Data Streams disagreement = hard veto
  - Never bet against oracle trend
  - Oracle 6-7 rounds = skip (proven danger zone)
  - Oracle avg round move < $5 = skip
  - Loss streak circuit breaker: 5+ = pause 2 windows, 3+ = reduce to $15

Philosophy: Only fire when ALL proven conditions are met simultaneously.
V7 is maximally selective — fewer bets, higher accuracy.
"""

import time
from datetime import datetime, timezone
from typing import Optional, TYPE_CHECKING
from loguru import logger

from .market_manager import BtcMarket
from .price_feed import PriceUpdate
from .strategy import TradeSignal

if TYPE_CHECKING:
    from .oracle_reader import ChainlinkOracle
    from .data_streams import DataStreamsReader


class StrategyV7:

    # Entry timing: 21-25s (best) and 11-15s (good). Skip everything else.
    GOOD_TIMING_BANDS = [(21, 25), (11, 15)]

    # Token price gate: ONLY 0.47-0.495 (76.9% WR)
    MIN_TOKEN_PRICE = 0.47
    MAX_TOKEN_PRICE = 0.495

    # Bet sizing: fixed $18-20 (60.6% WR, +$667)
    BASE_BET = 18.0
    MAX_BET = 20.0
    REDUCED_BET = 15.0  # Used during loss streaks

    # Oracle requirements
    MIN_ORACLE_CERTAINTY = 0.75
    MIN_BINANCE_MOVE = 15.0  # $15 minimum in same direction

    # Circuit breaker
    PAUSE_THRESHOLD = 5       # 5+ consecutive losses = pause
    REDUCE_THRESHOLD = 3      # 3+ consecutive losses = reduce size
    PAUSE_WINDOWS = 2         # Skip this many windows after pause trigger

    def __init__(self, config, data_streams: Optional["DataStreamsReader"] = None):
        self.config = config
        self.data_streams = data_streams

        self._window_slug: Optional[str] = None
        self._open_price: Optional[float] = None
        self._ticks: list[tuple[float, float]] = []
        self._fired: bool = False
        self._window_data: dict = {}

        # Circuit breaker state
        self._consecutive_losses: int = 0
        self._pause_remaining: int = 0

    def on_price_update(self, update: PriceUpdate, market: Optional[BtcMarket]):
        if not market:
            return
        if market.slug != self._window_slug:
            self._window_slug = market.slug
            self._open_price = None
            self._ticks.clear()
            self._fired = False
            self._window_data = {
                "slug": market.slug,
                "window_start": time.time(),
            }

            # Decrement pause counter on new window
            if self._pause_remaining > 0:
                self._pause_remaining -= 1

        if self._open_price is None:
            self._open_price = update.price
            self._window_data["binance_open"] = update.price

        self._ticks.append((update.timestamp, update.price))

    def get_signal(
        self,
        market: "BtcMarket",
        seconds_until_close: float,
        oracle: Optional["ChainlinkOracle"] = None,
    ) -> Optional[TradeSignal]:

        if self._fired:
            return None

        if not self._open_price or len(self._ticks) < 20:
            return None

        # --- Circuit breaker: paused after heavy losses ---
        if self._pause_remaining > 0:
            return None

        # --- Entry timing: ONLY proven bands (21-25s, 11-15s) ---
        secs = int(seconds_until_close)
        in_good_band = False
        for lo, hi in self.GOOD_TIMING_BANDS:
            if lo <= secs <= hi:
                in_good_band = True
                break
        if not in_good_band:
            return None

        current_price = self._ticks[-1][1]
        move_usd = current_price - self._open_price
        move_pct = move_usd / self._open_price * 100

        # --- HARD FILTER 1: Oracle must have direction with high certainty ---
        oracle_dir = None
        oracle_cert = 0.0
        if not (oracle and oracle.available):
            return None  # No oracle = no bet

        ds_price = None
        if self.data_streams and self.data_streams.connected:
            ds_price = self.data_streams.get_settlement_price("btc/usd")

        oracle_dir, oracle_cert = oracle.get_signal(
            seconds_until_close, binance_price=ds_price or current_price
        )
        if not oracle_dir or oracle_cert < self.MIN_ORACLE_CERTAINTY:
            return None  # Oracle not confident enough

        # --- HARD FILTER 2: Oracle trajectory checks ---
        traj = {}
        if hasattr(oracle, 'get_trajectory'):
            traj = oracle.get_trajectory()

            # Oracle 6-7 rounds = proven danger zone
            if traj.get("rounds", 0) in (6, 7):
                return None

            # Oracle avg round move < $5 = skip (low conviction environment)
            if traj.get("rounds", 0) >= 2 and abs(traj.get("avg_round_move", 0)) < 5:
                return None

        # --- HARD FILTER 3: Binance must agree with oracle ---
        binance_dir = "Up" if move_usd > 0 else "Down"
        if abs(move_usd) < self.MIN_BINANCE_MOVE:
            return None  # Binance move too small
        if binance_dir != oracle_dir:
            return None  # Binance disagrees with oracle

        # --- HARD FILTER 4: Data Streams disagreement = hard veto ---
        ds_dir = None
        ds_price_val = None
        if self.data_streams and self.data_streams.connected:
            ds_price_val = self.data_streams.get_settlement_price("btc/usd")
            if ds_price_val and oracle and oracle.open_price:
                ds_move = ds_price_val - oracle.open_price
                if abs(ds_move) > 3:
                    ds_dir = "Up" if ds_move > 0 else "Down"
                    if ds_dir != oracle_dir:
                        return None  # DS disagrees = hard veto

        # --- HARD FILTER 5: Never bet against oracle trend ---
        if traj.get("trending") and traj.get("trend_direction"):
            if traj["trend_direction"] != oracle_dir:
                return None

        # Direction is oracle direction (all sources must agree)
        direction = oracle_dir

        # --- HARD FILTER 6: Token price gate (0.47-0.495 = 76.9% WR) ---
        up_price = market.up_price or 0.50
        down_price = market.down_price or 0.50
        token_price = up_price if direction == "Up" else down_price

        if token_price < self.MIN_TOKEN_PRICE or token_price > self.MAX_TOKEN_PRICE:
            return None  # Outside proven profitable range

        token_id = market.up_token_id if direction == "Up" else market.down_token_id
        if not token_id:
            return None

        # --- BET SIZING: $18-20 fixed (proven best range) ---
        if self._consecutive_losses >= self.REDUCE_THRESHOLD:
            bet_size = self.REDUCED_BET
        else:
            # Scale slightly within $18-20 based on oracle certainty
            cert_scale = min((oracle_cert - self.MIN_ORACLE_CERTAINTY) / 0.20, 1.0)
            bet_size = round(self.BASE_BET + cert_scale * (self.MAX_BET - self.BASE_BET), 2)

        # Confidence: map oracle certainty to 0.80-0.90 range
        confidence = min(0.90, 0.78 + oracle_cert * 0.12)

        self._fired = True

        # Store rich window data for learning
        self._window_data.update({
            "direction": direction,
            "oracle_dir": oracle_dir,
            "oracle_cert": round(oracle_cert, 4),
            "binance_move_usd": round(move_usd, 2),
            "binance_dir": binance_dir,
            "ds_price": ds_price_val,
            "ds_dir": ds_dir,
            "traj_trending": traj.get("trending", False),
            "traj_direction": traj.get("trend_direction"),
            "traj_rounds": traj.get("rounds", 0),
            "traj_avg_move": traj.get("avg_round_move", 0),
            "traj_dir_changes": traj.get("direction_changes", 0),
            "token_price": token_price,
            "up_price": up_price,
            "down_price": down_price,
            "bet_size": bet_size,
            "seconds_left": round(seconds_until_close, 1),
            "tick_count": len(self._ticks),
            "binance_high": max(t[1] for t in self._ticks),
            "binance_low": min(t[1] for t in self._ticks),
            "binance_range": max(t[1] for t in self._ticks) - min(t[1] for t in self._ticks),
            "consecutive_losses": self._consecutive_losses,
        })

        logger.info(
            f"[V7] {direction} oracle={oracle_cert:.0%} "
            f"binance=${move_usd:+.0f} token={token_price:.3f} "
            f"bet=${bet_size:.0f} conf={confidence:.0%} "
            f"timing={secs}s losses={self._consecutive_losses}"
        )

        return TradeSignal(
            direction=direction,
            confidence=confidence,
            token_id=token_id,
            token_price=token_price or 0.50,
            bet_size_usdc=bet_size,
            move_usd=move_usd,
            move_pct=move_pct,
            signal_source="v7_proven_edge",
            snipe_timing=secs,
        )

    def report_result(self, won: bool, snipe_timing: int = 0):
        """Update circuit breaker state based on result."""
        if won:
            self._consecutive_losses = 0
        else:
            self._consecutive_losses += 1
            if self._consecutive_losses >= self.PAUSE_THRESHOLD:
                self._pause_remaining = self.PAUSE_WINDOWS
                logger.warning(
                    f"[V7] Circuit breaker: {self._consecutive_losses} consecutive losses, "
                    f"pausing {self.PAUSE_WINDOWS} windows"
                )

    def current_move_usd(self) -> Optional[float]:
        """Current Binance move from window open."""
        if self._open_price and self._ticks:
            return self._ticks[-1][1] - self._open_price
        return None

    def get_window_data(self) -> dict:
        """Return the full data snapshot for this window."""
        return dict(self._window_data)

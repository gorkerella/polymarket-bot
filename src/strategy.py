"""
Strategy: Oracle-Primary, Binance-Confirmation

Signal hierarchy (highest to lowest confidence):

  1. ORACLE LOCK (≥ certainty threshold, last 20 seconds)
     Oracle direction is locked — next heartbeat/deviation can't flip it.
     → Bet scaled by confidence (higher certainty = bigger bet).

  2. ORACLE + BINANCE AGREE (oracle ≥75%, last 20 seconds)
     Oracle has a meaningful move AND Binance confirms direction.
     Binance move must be ≥ MIN_MOVE_USD — filters weak signals.
     → Bet at scaled size. This signal has 100% historical win rate.

  NEVER bet when oracle and Binance disagree, or when oracle is weak.
"""

import random
from dataclasses import dataclass
from typing import Optional, TYPE_CHECKING

from loguru import logger

from .market_manager import BtcMarket
from .price_feed import PriceUpdate

if TYPE_CHECKING:
    from .oracle_reader import ChainlinkOracle
    from .data_streams import DataStreamsReader
    from .learner import Learner


@dataclass
class TradeSignal:
    direction:     str
    confidence:    float
    token_id:      str
    token_price:   float
    bet_size_usdc: float
    move_usd:      float   # Binance move from window open ($)
    move_pct:      float
    signal_source: str     # "oracle_lock" | "oracle+binance" | "binance_only"
    snipe_timing:  int = 0  # seconds before close when this signal was allowed to fire


# v4: Thompson sampling for snipe timing selection
class TimingBandit:
    """Multi-armed bandit (Beta-Bernoulli) for snipe timing selection."""

    def __init__(self, timings: list[int]):
        self.timings = timings
        # Beta distribution params: (wins+1, losses+1) — start with uniform prior
        self._alpha = {t: 1.0 for t in timings}  # successes + 1
        self._beta  = {t: 1.0 for t in timings}  # failures + 1

    def select(self) -> int:
        """Thompson sampling: draw from each arm's Beta distribution, pick the highest."""
        samples = {t: random.betavariate(self._alpha[t], self._beta[t]) for t in self.timings}
        return max(samples, key=samples.get)

    def update(self, timing: int, won: bool):
        """Update the posterior for a timing after observing a result."""
        if timing not in self._alpha:
            return
        if won:
            self._alpha[timing] += 1.0
        else:
            self._beta[timing] += 1.0

    def stats(self) -> dict:
        return {t: {"wins": self._alpha[t]-1, "losses": self._beta[t]-1,
                     "wr": (self._alpha[t]-1) / max(1, self._alpha[t]+self._beta[t]-2)}
                for t in self.timings}


class Strategy:

    # v5: No more fixed timings. Bet when oracle locks + token price favorable + 3-25s left.
    MAX_ENTRY_SECONDS = 25  # Don't enter earlier than 25s before close
    MIN_ENTRY_SECONDS = 3   # Don't enter later than 3s before close (order needs time to fill)
    MAX_TOKEN_PRICE = 0.505 # Don't buy when token price > 0.505 (bad odds)

    def __init__(self, config, learner: Optional["Learner"] = None,
                 data_streams: Optional["DataStreamsReader"] = None):
        self.config = config
        self.learner = learner
        self.data_streams = data_streams

        # Window state
        self._window_slug:      Optional[str]   = None
        self._open_price:       Optional[float] = None   # Binance open
        self._ticks:            list[tuple[float, float]] = []
        self._locked_direction: Optional[str]   = None   # locked once threshold crossed

        # Track whether we already fired a bet this window
        self._fired: bool = False
        self.last_skip_reason: Optional[str] = None
        self._window_count: int = 0

        # v4: Adaptive volatility tracking for MIN_MOVE_USD
        self._recent_moves: list[float] = []  # abs(move_usd) per window
        self._adaptive_min_move: Optional[float] = None

        # v5: Track Binance volatility within window for richer learning data
        self._window_high: Optional[float] = None
        self._window_low: Optional[float] = None
        self._direction_flips: int = 0  # how many times Binance flipped direction
        self._last_binance_dir: Optional[str] = None

        # CHANGE #4: Loss streak circuit breaker (2026-03-17)
        self._consecutive_losses: int = 0
        self._cooldown_windows: int = 0

    # ------------------------------------------------------------------

    def on_price_update(self, update: PriceUpdate, market: Optional[BtcMarket]):
        if not market:
            return

        if market.slug != self._window_slug:
            # v4: Record previous window's move for adaptive volatility
            if self._open_price and self._ticks:
                final_move = abs(self._ticks[-1][1] - self._open_price)
                self._recent_moves.append(final_move)
                if len(self._recent_moves) > 20:
                    self._recent_moves.pop(0)
                if len(self._recent_moves) >= 5:
                    from statistics import stdev
                    vol = stdev(self._recent_moves)
                    self._adaptive_min_move = max(75.0, vol * 2.0)

            self._window_slug      = market.slug
            self._open_price       = None
            self._ticks.clear()
            self._locked_direction = None
            self._fired            = False
            self._window_count    += 1
            self._window_high      = None
            self._window_low       = None
            self._direction_flips  = 0
            self._last_binance_dir = None
            if self._cooldown_windows > 0:
                self._cooldown_windows -= 1
                logger.info(f"Circuit breaker: {self._cooldown_windows} cooldown windows remaining")
            logger.info(f"New window: {market.slug} [BTC v5: flexible timing 3-25s]")

        if self._open_price is None:
            self._open_price = update.price
            logger.info(f"Binance open: ${update.price:,.2f}")

        self._ticks.append((update.timestamp, update.price))

        # v5: Track intra-window volatility data
        if self._window_high is None or update.price > self._window_high:
            self._window_high = update.price
        if self._window_low is None or update.price < self._window_low:
            self._window_low = update.price
        # Track direction flips
        if self._open_price:
            cur_dir = "Up" if update.price > self._open_price else "Down"
            if self._last_binance_dir and cur_dir != self._last_binance_dir:
                self._direction_flips += 1
            self._last_binance_dir = cur_dir

    # ------------------------------------------------------------------

    def get_snipe_signal(
        self,
        market: "BtcMarket",
        seconds_until_close: float,
        oracle: Optional["ChainlinkOracle"] = None,
    ) -> Optional[TradeSignal]:

        if self._fired:
            return None  # Already bet this window

        # CHANGE #4: Circuit breaker — pause after 5 consecutive losses
        if self._cooldown_windows > 0:
            self.last_skip_reason = f"Circuit breaker: cooling down ({self._cooldown_windows} windows left)"
            return None


        if not self._open_price or not self._ticks:
            return None

        # Current Binance state
        current_price = self._ticks[-1][1]
        move_usd      = current_price - self._open_price
        move_pct      = move_usd / self._open_price * 100

        # v4: Use adaptive MIN_MOVE_USD based on recent volatility
        effective_min_move = self._adaptive_min_move or self.config.MIN_MOVE_USD

        # Lock Binance direction once threshold is crossed
        if abs(move_usd) >= effective_min_move and self._locked_direction is None:
            self._locked_direction = "Up" if move_usd > 0 else "Down"
            logger.info(
                f"Binance lock: {self._locked_direction} (move=${move_usd:+.0f})"
            )

        # ---------------------------------------------------------------
        # ORACLE SIGNAL (primary)
        # v4: Use Data Streams price as primary if available
        # ---------------------------------------------------------------
        oracle_direction: Optional[str]   = None
        oracle_certainty: float           = 0.0

        # v4: If Data Streams is connected, use its price for oracle comparison
        ds_price = None
        if self.data_streams:
            ds_price = self.data_streams.get_settlement_price("btc/usd")
            if ds_price and oracle and oracle.open_price:
                # Data Streams gives us the ACTUAL settlement price
                ds_move = ds_price - oracle.open_price
                if abs(ds_move) > 0:
                    ds_direction = "Up" if ds_move > 0 else "Down"
                    logger.debug(f"DataStreams BTC: ${ds_price:,.2f} move=${ds_move:+.0f} ({ds_direction})")

        if oracle and oracle.available:
            oracle_direction, oracle_certainty = oracle.get_signal(
                seconds_until_close,
                binance_price=ds_price or current_price  # prefer Data Streams
            )

        # ---------------------------------------------------------------
        # CHANGE #1: Never bet against oracle trend (12% WR, -$103)
        # Implemented 2026-03-17
        # ---------------------------------------------------------------
        if oracle and oracle.available and oracle_direction and hasattr(oracle, 'get_trajectory'):
            traj = oracle.get_trajectory()
            if traj.get("trending") and traj.get("trend_direction"):
                oracle_trend = traj["trend_direction"]
                if oracle_direction != oracle_trend:
                    self.last_skip_reason = f"Skipping — betting {oracle_direction} against oracle trend {oracle_trend}"
                    logger.info(f"SKIP — {self.last_skip_reason}")
                    return None

            # v3 CHANGE #3: Skip when oracle has 6-7 rounds (18% WR, -$120)
            rounds = traj.get("rounds", 0)
            if 6 <= rounds <= 7:
                self.last_skip_reason = f"Skipping — oracle has {rounds} rounds (18% WR danger zone)"
                logger.info(f"SKIP — {self.last_skip_reason}")
                return None

            # v3 CHANGE #4: Skip when avg oracle round move < $5 (36% WR, -$129)
            avg_move = abs(traj.get("avg_round_move", 0))
            if rounds >= 2 and avg_move < 5.0:
                self.last_skip_reason = f"Skipping — avg oracle move ${avg_move:.1f} too small (need >$5)"
                logger.info(f"SKIP — {self.last_skip_reason}")
                return None

        # ---------------------------------------------------------------
        # REGIME CHECK: track choppy state for logging/learning
        # ---------------------------------------------------------------
        market_choppy = self.learner.is_choppy() if self.learner else False

        # ---------------------------------------------------------------
        # CASE 1: Oracle lock — data collection mode.
        #         Fire to gather data. Scale bet by confidence + regime.
        #         Smaller bets during chop, bigger during trend.
        # ---------------------------------------------------------------
        if oracle_direction and oracle_certainty >= self.config.ORACLE_CERTAINTY_THRESHOLD:
            # v5: Flexible timing — bet anytime oracle locks within 3-25s window
            if seconds_until_close > self.MAX_ENTRY_SECONDS or seconds_until_close < self.MIN_ENTRY_SECONDS:
                return None

            # v5: Token price gate — only bet at favorable odds
            check_token_price = market.up_price if oracle_direction == "Up" else market.down_price
            if check_token_price and check_token_price > self.MAX_TOKEN_PRICE:
                self.last_skip_reason = f"Token price {check_token_price:.3f} > {self.MAX_TOKEN_PRICE} — bad odds"
                return None

            direction  = oracle_direction
            confidence = oracle_certainty

            # Scale bet by confidence AND market regime
            conf_scale = min((confidence - 0.80) / 0.15, 1.0)
            if market_choppy:
                bet_size = round(max(10, self.config.MAX_BET_USDC * 0.3 * conf_scale), 2)
            else:
                bet_size = round(max(self.config.MAX_BET_USDC * 0.5, self.config.MAX_BET_USDC * conf_scale), 2)
            source     = "oracle_lock"

            logger.info(
                f"ORACLE LOCK {direction} | certainty={confidence:.0%} | "
                f"oracle_move=${_oracle_move_str(oracle)} | bet=${bet_size:.2f} | "
                f"{seconds_until_close:.1f}s left | token={check_token_price:.3f}"
            )

        # ---------------------------------------------------------------
        # CASE 2: Oracle + Binance agree (best signal — 100% historical WR)
        #         Lower oracle threshold to 0.75 to trigger more often.
        # ---------------------------------------------------------------
        elif (
            oracle_direction
            and oracle_certainty >= 0.75
            and self._locked_direction
            and oracle_direction == self._locked_direction
        ):
            if seconds_until_close > self.config.SNIPE_SECONDS or seconds_until_close < 1:
                return None

            # Binance move must still be valid at snipe time (v4: adaptive threshold)
            if self._locked_direction == "Up"   and move_usd < effective_min_move:
                return None
            if self._locked_direction == "Down" and move_usd > -effective_min_move:
                return None

            direction  = oracle_direction
            confidence = max(0.85, oracle_certainty)
            bet_scale  = min(abs(move_usd) / (effective_min_move * 2), 1.0)
            bet_size   = round(
                max(self.config.MAX_BET_USDC * 0.7, self.config.MAX_BET_USDC * bet_scale), 2
            )
            source = "oracle+binance"

            logger.info(
                f"ORACLE+BINANCE {direction} | move=${move_usd:+.0f} ({move_pct:+.3f}%) | "
                f"confidence={confidence:.0%} | bet=${bet_size:.2f} | {seconds_until_close:.1f}s left"
            )

        # ---------------------------------------------------------------
        # CASE 3: Oracle and Binance DISAGREE — never bet
        # ---------------------------------------------------------------
        elif oracle_direction and self._locked_direction and oracle_direction != self._locked_direction:
            self.last_skip_reason = f"Oracle({oracle_direction}) vs Binance({self._locked_direction}) disagree"
            logger.info(f"SKIP — {self.last_skip_reason}")
            return None

        else:
            return None

        # ---------------------------------------------------------------
        # Learner confidence adjustment
        # ---------------------------------------------------------------
        # ---------------------------------------------------------------
        # Build signal — entry price check
        # ---------------------------------------------------------------
        token_id    = market.up_token_id    if direction == "Up" else market.down_token_id
        token_price = market.up_price       if direction == "Up" else market.down_price

        # ---------------------------------------------------------------
        # Learner confidence adjustment (v5: simplified, stronger)
        # ---------------------------------------------------------------
        if self.learner:
            from datetime import datetime, timezone
            hour = datetime.now(timezone.utc).hour
            o_rounds = 0
            if oracle and hasattr(oracle, 'get_trajectory'):
                traj = oracle.get_trajectory()
                o_rounds = traj.get("rounds", 0)

            confidence = self.learner.adjust_confidence(
                confidence, "btc", source, hour, move_usd,
                move_pct=move_pct, direction=direction,
                token_price=token_price or 0.50,
                oracle_rounds=o_rounds,
            )
            if source == "oracle+binance":
                confidence = max(confidence, 0.75)
            else:
                confidence = max(confidence, 0.68)

        # CHANGE #4: Reduce bet size by 50% during loss streak (3+ consecutive losses)
        if self._consecutive_losses >= 3:
            bet_size = round(bet_size * 0.5, 2)
            logger.info(f"Circuit breaker: {self._consecutive_losses} consecutive losses — bet reduced to ${bet_size:.2f}")

        bet_size    = min(round(bet_size, 2), self.config.MAX_BET_USDC)

        if not token_id:
            logger.warning("Token ID missing — skipping")
            return None

        # v4: Last-second Binance direction recheck — cancel if price flipped
        latest_price = self._ticks[-1][1]
        latest_move = latest_price - self._open_price
        binance_dir_now = "Up" if latest_move > 0 else "Down"
        if direction != binance_dir_now and abs(latest_move) > 5:
            self.last_skip_reason = f"Binance flipped to {binance_dir_now} (move=${latest_move:+.0f}) — cancelling {direction} bet"
            logger.info(f"CANCEL — {self.last_skip_reason}")
            return None

        self._fired = True  # Only one bet per window

        # v5: Record actual seconds left (no more fixed timing)
        actual_seconds = int(seconds_until_close)

        return TradeSignal(
            direction=direction,
            confidence=confidence,
            token_id=token_id,
            token_price=token_price,
            bet_size_usdc=bet_size,
            move_usd=move_usd,
            move_pct=move_pct,
            signal_source=source,
            snipe_timing=actual_seconds,
        )

    # Demo uses the exact same signal
    get_demo_signal = get_snipe_signal

    # ------------------------------------------------------------------
    # CHANGE #4: Loss streak tracking (2026-03-17)
    # ------------------------------------------------------------------

    def get_window_data(self) -> dict:
        """v5: Return extra intra-window data for richer learning."""
        window_range = 0.0
        if self._window_high is not None and self._window_low is not None:
            window_range = self._window_high - self._window_low
        return {
            "binance_window_high": self._window_high,
            "binance_window_low": self._window_low,
            "binance_window_range": window_range,
            "binance_direction_flips": self._direction_flips,
            "binance_tick_count": len(self._ticks),
            "adaptive_min_move": self._adaptive_min_move,
        }

    def report_result(self, won: bool, snipe_timing: int = 0):
        """Call after a bet resolves to update circuit breaker."""
        if won:
            self._consecutive_losses = 0
        else:
            self._consecutive_losses += 1
            if self._consecutive_losses >= 5:
                self._cooldown_windows = 2
                logger.warning(
                    f"Circuit breaker ACTIVATED: {self._consecutive_losses} consecutive losses — "
                    f"pausing for 2 windows"
                )
            elif self._consecutive_losses >= 3:
                logger.warning(
                    f"Loss streak: {self._consecutive_losses} consecutive losses — "
                    f"bet size reduced 50%"
                )

    # ------------------------------------------------------------------

    def current_move_usd(self) -> Optional[float]:
        """Current Binance $ move from window open — used by UI."""
        if not self._open_price or not self._ticks:
            return None
        return self._ticks[-1][1] - self._open_price


def _oracle_move_str(oracle: "ChainlinkOracle") -> str:
    if oracle.current_price and oracle.open_price:
        m = oracle.current_price - oracle.open_price
        return f"${m:+.0f}"
    return "n/a"

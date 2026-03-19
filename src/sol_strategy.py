"""
SOL Strategy: Oracle-Primary, Binance-Confirmation

Same signal hierarchy as BTC strategy, tuned for SOL's smaller price and
tighter deviation threshold (0.25% vs 0.5%).

v4: SOL only bets when paired with a BTC signal in the same window (standalone
SOL was 5W/12L=-$34, but paired bets are 78% WR).
"""

from typing import Optional, TYPE_CHECKING

from loguru import logger

from .sol_market_manager import SolMarket
from .price_feed import PriceUpdate
from .strategy import TradeSignal

if TYPE_CHECKING:
    from .sol_oracle_reader import ChainlinkSolOracle
    from .data_streams import DataStreamsReader
    from .learner import Learner


class SolStrategy:

    # v5: Same flexible timing as BTC
    MAX_ENTRY_SECONDS = 25
    MIN_ENTRY_SECONDS = 3
    MAX_TOKEN_PRICE = 0.505

    def __init__(self, config, learner: Optional["Learner"] = None,
                 data_streams: Optional["DataStreamsReader"] = None):
        self.config = config
        self.learner = learner
        self.data_streams = data_streams

        self._window_slug:      Optional[str]   = None
        self._open_price:       Optional[float] = None
        self._ticks:            list[tuple[float, float]] = []
        self._locked_direction: Optional[str]   = None
        self._fired: bool = False
        self.last_skip_reason: Optional[str] = None
        self._window_count: int = 0

        # v4: Track whether BTC signaled this window (for paired-only mode)
        self._btc_signaled_this_window: bool = False
        self._current_window_ts: int = 0

        # CHANGE #4: Loss streak circuit breaker (2026-03-17)
        self._consecutive_losses: int = 0
        self._cooldown_windows: int = 0

    def on_price_update(self, update: PriceUpdate, market: Optional[SolMarket]):
        if not market:
            return

        if market.slug != self._window_slug:
            self._window_slug      = market.slug
            self._open_price       = None
            self._ticks.clear()
            self._locked_direction = None
            self._fired            = False
            self._window_count    += 1
            self._btc_signaled_this_window = False  # v4: reset paired flag
            self._current_window_ts = int(market.window_end)
            if self._cooldown_windows > 0:
                self._cooldown_windows -= 1
                logger.info(f"[SOL] Circuit breaker: {self._cooldown_windows} cooldown windows remaining")
            logger.info(f"[SOL] New window: {market.slug} [SOL v5: flexible timing 3-25s]")

        if self._open_price is None:
            self._open_price = update.price
            logger.info(f"[SOL] Binance open: ${update.price:,.2f}")

        self._ticks.append((update.timestamp, update.price))

    def get_snipe_signal(
        self,
        market: "SolMarket",
        seconds_until_close: float,
        oracle: Optional["ChainlinkSolOracle"] = None,
    ) -> Optional[TradeSignal]:

        if self._fired:
            return None

        # CHANGE #4: Circuit breaker
        if self._cooldown_windows > 0:
            self.last_skip_reason = f"Circuit breaker: cooling down ({self._cooldown_windows} windows left)"
            return None

        # v3 CHANGE #2: Skip hours 16-17 UTC (2W/12L, -$79)
        from datetime import datetime, timezone as tz
        current_hour = datetime.now(tz.utc).hour
        if current_hour in (16, 17):
            self.last_skip_reason = f"Dead zone: hour {current_hour} UTC (2W/12L historically)"
            return None

        # v4: SOL only bets when paired with BTC signal (standalone SOL was -$34)
        if not self._btc_signaled_this_window:
            self.last_skip_reason = "SOL paired-only: no BTC signal this window"
            return None

        if not self._open_price or not self._ticks:
            return None

        current_price = self._ticks[-1][1]
        move_usd      = current_price - self._open_price
        move_pct      = move_usd / self._open_price * 100

        # SOL min move is smaller than BTC — use SOL-specific threshold
        sol_min_move = self.config.SOL_MIN_MOVE_USD

        if abs(move_usd) >= sol_min_move and self._locked_direction is None:
            self._locked_direction = "Up" if move_usd > 0 else "Down"
            logger.info(
                f"[SOL] Binance lock: {self._locked_direction} (move=${move_usd:+.2f})"
            )

        oracle_direction: Optional[str]   = None
        oracle_certainty: float           = 0.0

        # v4: Use Data Streams price as primary if available
        ds_price = None
        if self.data_streams:
            ds_price = self.data_streams.get_settlement_price("sol/usd")

        if oracle and oracle.available:
            oracle_direction, oracle_certainty = oracle.get_signal(
                seconds_until_close,
                binance_price=ds_price or current_price  # prefer Data Streams
            )

        # CHANGE #1: Never bet against oracle trend (2026-03-17)
        if oracle and oracle.available and oracle_direction and hasattr(oracle, 'get_trajectory'):
            traj = oracle.get_trajectory()
            if traj.get("trending") and traj.get("trend_direction"):
                oracle_trend = traj["trend_direction"]
                if oracle_direction != oracle_trend:
                    self.last_skip_reason = f"Skipping — betting {oracle_direction} against oracle trend {oracle_trend}"
                    logger.info(f"[SOL] SKIP — {self.last_skip_reason}")
                    return None

            # v3 CHANGE #3: Skip when oracle has 6-7 rounds (18% WR, -$120)
            rounds = traj.get("rounds", 0)
            if 6 <= rounds <= 7:
                self.last_skip_reason = f"Skipping — oracle has {rounds} rounds (18% WR danger zone)"
                logger.info(f"[SOL] SKIP — {self.last_skip_reason}")
                return None

            # v3 CHANGE #4: Skip when avg oracle round move too small
            # SOL threshold is $0.05 (proportional to BTC's $5)
            avg_move = abs(traj.get("avg_round_move", 0))
            if rounds >= 2 and avg_move < 0.05:
                self.last_skip_reason = f"Skipping — avg oracle move ${avg_move:.3f} too small (need >$0.05)"
                logger.info(f"[SOL] SKIP — {self.last_skip_reason}")
                return None

        # Regime check
        market_choppy = self.learner.is_choppy() if self.learner else False

        # CASE 1: Oracle lock
        sol_cert_threshold = self.config.SOL_ORACLE_CERTAINTY_THRESHOLD
        if oracle_direction and oracle_certainty >= sol_cert_threshold:
            # v5: Flexible timing — bet anytime within 3-25s window
            if seconds_until_close > self.MAX_ENTRY_SECONDS or seconds_until_close < self.MIN_ENTRY_SECONDS:
                return None

            # v5: Token price gate
            check_token_price = market.up_price if oracle_direction == "Up" else market.down_price
            if check_token_price and check_token_price > self.MAX_TOKEN_PRICE:
                self.last_skip_reason = f"Token price {check_token_price:.3f} > {self.MAX_TOKEN_PRICE} — bad odds"
                return None

            direction  = oracle_direction
            confidence = oracle_certainty

            conf_scale = min((confidence - 0.88) / 0.10, 1.0)
            if market_choppy:
                bet_size = round(max(10, self.config.MAX_BET_USDC * 0.3 * conf_scale), 2)
            else:
                bet_size = round(max(self.config.MAX_BET_USDC * 0.4, self.config.MAX_BET_USDC * conf_scale), 2)
            source     = "oracle_lock"

            logger.info(
                f"[SOL] ORACLE LOCK {direction} | certainty={confidence:.0%} | "
                f"oracle_move=${_oracle_move_str(oracle)} | bet=${bet_size:.2f} | "
                f"{seconds_until_close:.1f}s left | token={check_token_price:.3f}"
            )

        # CASE 2: Oracle + Binance agree — best signal, lower threshold
        elif (
            oracle_direction
            and oracle_certainty >= 0.75
            and self._locked_direction
            and oracle_direction == self._locked_direction
        ):
            if seconds_until_close > self.config.SNIPE_SECONDS or seconds_until_close < 1:
                return None

            if self._locked_direction == "Up"   and move_usd < sol_min_move:
                return None
            if self._locked_direction == "Down" and move_usd > -sol_min_move:
                return None

            direction  = oracle_direction
            confidence = max(0.85, oracle_certainty)
            bet_scale  = min(abs(move_usd) / (sol_min_move * 2), 1.0)
            bet_size   = round(
                max(self.config.MAX_BET_USDC * 0.7, self.config.MAX_BET_USDC * bet_scale), 2
            )
            source = "oracle+binance"

            logger.info(
                f"[SOL] ORACLE+BINANCE {direction} | move=${move_usd:+.2f} ({move_pct:+.3f}%) | "
                f"confidence={confidence:.0%} | bet=${bet_size:.2f} | {seconds_until_close:.1f}s left"
            )

        # CASE 3: Disagree
        elif oracle_direction and self._locked_direction and oracle_direction != self._locked_direction:
            self.last_skip_reason = f"Oracle({oracle_direction}) vs Binance({self._locked_direction}) disagree"
            logger.info(f"[SOL] SKIP — {self.last_skip_reason}")
            return None

        else:
            return None

        # Apply learner confidence adjustment (v5: simplified)
        if self.learner:
            from datetime import datetime, timezone
            hour = datetime.now(timezone.utc).hour
            o_rounds = 0
            if oracle and hasattr(oracle, 'get_trajectory'):
                traj = oracle.get_trajectory()
                o_rounds = traj.get("rounds", 0)

            # Get token price before learner adjustment
            tp = market.up_price if direction == "Up" else market.down_price

            confidence = self.learner.adjust_confidence(
                confidence, "sol", source, hour, move_usd,
                move_pct=move_pct, direction=direction,
                token_price=tp or 0.50,
                oracle_rounds=o_rounds,
            )
            if source == "oracle+binance":
                confidence = max(confidence, 0.75)
            else:
                confidence = max(confidence, 0.68)

        # CHANGE #4: Reduce bet size during loss streak
        if self._consecutive_losses >= 3:
            bet_size = round(bet_size * 0.5, 2)
            logger.info(f"[SOL] Circuit breaker: {self._consecutive_losses} consecutive losses — bet reduced to ${bet_size:.2f}")

        token_id    = market.up_token_id    if direction == "Up" else market.down_token_id
        token_price = market.up_price       if direction == "Up" else market.down_price

        bet_size    = min(round(bet_size, 2), self.config.MAX_BET_USDC)

        if not token_id:
            logger.warning("[SOL] Token ID missing — skipping")
            return None

        # v4: Last-second Binance direction recheck
        latest_price = self._ticks[-1][1]
        latest_move = latest_price - self._open_price
        binance_dir_now = "Up" if latest_move > 0 else "Down"
        if direction != binance_dir_now and abs(latest_move) > 0.05:
            self.last_skip_reason = f"Binance flipped to {binance_dir_now} (move=${latest_move:+.2f}) — cancelling {direction} bet"
            logger.info(f"[SOL] CANCEL — {self.last_skip_reason}")
            return None

        self._fired = True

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

    get_demo_signal = get_snipe_signal

    def notify_btc_signal(self, window_end: int):
        """Called by main.py when BTC fires a signal — enables SOL paired betting."""
        if window_end == self._current_window_ts:
            self._btc_signaled_this_window = True
            logger.info("[SOL] BTC signal detected — SOL paired betting enabled this window")

    def report_result(self, won: bool, snipe_timing: int = 0):
        """Call after a bet resolves to update circuit breaker."""
        if won:
            self._consecutive_losses = 0
        else:
            self._consecutive_losses += 1
            if self._consecutive_losses >= 5:
                self._cooldown_windows = 2
                logger.warning(
                    f"[SOL] Circuit breaker ACTIVATED: {self._consecutive_losses} consecutive losses — "
                    f"pausing for 2 windows"
                )
            elif self._consecutive_losses >= 3:
                logger.warning(
                    f"[SOL] Loss streak: {self._consecutive_losses} consecutive losses — "
                    f"bet size reduced 50%"
                )

    def current_move_usd(self) -> Optional[float]:
        if not self._open_price or not self._ticks:
            return None
        return self._ticks[-1][1] - self._open_price


def _oracle_move_str(oracle: "ChainlinkSolOracle") -> str:
    if oracle.current_price and oracle.open_price:
        m = oracle.current_price - oracle.open_price
        return f"${m:+.2f}"
    return "n/a"

"""
Strategy: "Data Collector" — Trades every window, maximum intelligence, maximum data.

Philosophy: This strategy ALWAYS trades. Every 5-minute window gets a bet.
It uses every signal available to make the BEST possible decision, then
records everything about why it chose what it chose.

Signals used (weighted scoring system):
  - Oracle direction + certainty (weight: 3x)
  - Binance move direction + size (weight: 2x)
  - Data Streams price vs oracle open (weight: 3x)
  - Token price favorability (weight: 1x)
  - Binance velocity (accelerating or fading) (weight: 1x)
  - Oracle trajectory (trending vs bouncing) (weight: 2x)
  - Time of day performance (weight: 1x)

Each signal votes Up or Down with a score. Highest total score wins.
If total score is too low (no conviction), bet minimum size.
Higher conviction = bigger bet.

Entry: 15-5s before close (enough data, enough time to fill)
"""

import time
from typing import Optional, TYPE_CHECKING
from loguru import logger

from .market_manager import BtcMarket
from .price_feed import PriceUpdate
from .strategy import TradeSignal

if TYPE_CHECKING:
    from .oracle_reader import ChainlinkOracle
    from .data_streams import DataStreamsReader


class StrategyData:

    ENTRY_START = 15
    ENTRY_END = 5
    MIN_BET = 8.0
    MAX_BET = 20.0

    def __init__(self, config, data_streams: Optional["DataStreamsReader"] = None):
        self.config = config
        self.data_streams = data_streams

        self._window_slug: Optional[str] = None
        self._open_price: Optional[float] = None
        self._ticks: list[tuple[float, float]] = []
        self._fired: bool = False

        # Rich per-window data collection
        self._window_data: dict = {}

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

        # Entry window: 15-5s
        if seconds_until_close > self.ENTRY_START or seconds_until_close < self.ENTRY_END:
            return None

        current_price = self._ticks[-1][1]
        move_usd = current_price - self._open_price
        move_pct = move_usd / self._open_price * 100

        # ============================================================
        # SCORING SYSTEM: Each signal votes Up (+) or Down (-)
        # ============================================================
        score = 0.0
        reasons = []

        # --- 1. Oracle direction + certainty (weight 3x) ---
        oracle_dir = None
        oracle_cert = 0.0
        oracle_score = 0.0
        if oracle and oracle.available:
            ds_price = None
            if self.data_streams:
                ds_price = self.data_streams.get_settlement_price("btc/usd")
            oracle_dir, oracle_cert = oracle.get_signal(
                seconds_until_close, binance_price=ds_price or current_price
            )
            if oracle_dir:
                # Scale by certainty: 70% cert = 0.7 * 3 = 2.1, 90% = 2.7
                oracle_score = oracle_cert * 3.0
                if oracle_dir == "Down":
                    oracle_score = -oracle_score
                score += oracle_score
                reasons.append(f"oracle:{oracle_dir}({oracle_cert:.0%})={oracle_score:+.1f}")

        # --- 2. Binance move (weight 2x) ---
        binance_score = 0.0
        if abs(move_usd) > 10:  # ignore noise
            # Scale: $50 move = 1.0 * 2 = 2.0, $150 = 3.0 * 2 = 6.0
            magnitude = min(abs(move_usd) / 50.0, 3.0) * 2.0
            binance_score = magnitude if move_usd > 0 else -magnitude
            score += binance_score
            binance_dir = "Up" if move_usd > 0 else "Down"
            reasons.append(f"binance:{binance_dir}(${move_usd:+.0f})={binance_score:+.1f}")

        # --- 3. Data Streams (weight 3x) ---
        ds_score = 0.0
        ds_price_val = None
        if self.data_streams and self.data_streams.connected:
            ds_price_val = self.data_streams.get_settlement_price("btc/usd")
            if ds_price_val and oracle and oracle.open_price:
                ds_move = ds_price_val - oracle.open_price
                if abs(ds_move) > 3:
                    magnitude = min(abs(ds_move) / 50.0, 3.0) * 3.0
                    ds_score = magnitude if ds_move > 0 else -magnitude
                    score += ds_score
                    ds_dir = "Up" if ds_move > 0 else "Down"
                    reasons.append(f"DS:{ds_dir}(${ds_move:+.0f})={ds_score:+.1f}")

        # --- 4. Binance velocity (weight 1x) ---
        vel_score = 0.0
        if len(self._ticks) >= 30:
            # Compare last 15 ticks vs previous 15
            recent = [t[1] for t in self._ticks[-15:]]
            older = [t[1] for t in self._ticks[-30:-15]]
            recent_move = recent[-1] - recent[0]
            older_move = older[-1] - older[0]
            # Accelerating = stronger signal
            if abs(recent_move) > abs(older_move) and recent_move * older_move > 0:
                vel_score = 1.0 if recent_move > 0 else -1.0
                reasons.append(f"vel:accel={vel_score:+.1f}")
            elif recent_move * older_move < 0:
                # Reversing — penalize
                vel_score = 0.5 if recent_move > 0 else -0.5
                reasons.append(f"vel:reversing={vel_score:+.1f}")
            score += vel_score

        # --- 5. Oracle trajectory (weight 2x) ---
        traj_score = 0.0
        traj = {}
        if oracle and oracle.available and hasattr(oracle, 'get_trajectory'):
            traj = oracle.get_trajectory()
            if traj.get("trending") and traj.get("trend_direction"):
                trend_dir = traj["trend_direction"]
                traj_score = 2.0 if trend_dir == "Up" else -2.0
                score += traj_score
                reasons.append(f"trend:{trend_dir}={traj_score:+.1f}")
            elif traj.get("direction_changes", 0) >= 3:
                reasons.append("trend:choppy=0")

        # --- 6. Token price favorability (weight 1x) ---
        # If Up token is <0.50, market thinks Down is more likely = contrarian signal
        tp_score = 0.0
        up_price = market.up_price or 0.50
        down_price = market.down_price or 0.50
        if up_price < 0.48:
            tp_score = -0.5  # Market heavily favors Down, join them
            reasons.append(f"token:Down_favored={tp_score:+.1f}")
        elif down_price < 0.48:
            tp_score = 0.5
            reasons.append(f"token:Up_favored={tp_score:+.1f}")
        score += tp_score

        # ============================================================
        # DECISION: Which direction? How much conviction?
        # ============================================================
        direction = "Up" if score > 0 else "Down"
        conviction = abs(score)

        # Scale bet size by conviction: low = $8, high = $20
        bet_size = round(min(self.MAX_BET, self.MIN_BET + (conviction / 10.0) * (self.MAX_BET - self.MIN_BET)), 2)

        token_id = market.up_token_id if direction == "Up" else market.down_token_id
        token_price = market.up_price if direction == "Up" else market.down_price
        if not token_id:
            return None

        # If score is essentially zero (< 0.5), still bet but minimum size
        if conviction < 0.5:
            bet_size = self.MIN_BET
            reasons.append("LOW_CONVICTION")

        self._fired = True

        # Store rich data for learning
        self._window_data.update({
            "score": round(score, 2),
            "conviction": round(conviction, 2),
            "direction": direction,
            "oracle_dir": oracle_dir,
            "oracle_cert": round(oracle_cert, 4) if oracle_cert else 0,
            "oracle_score": round(oracle_score, 2),
            "binance_move_usd": round(move_usd, 2),
            "binance_score": round(binance_score, 2),
            "ds_price": ds_price_val,
            "ds_score": round(ds_score, 2),
            "vel_score": round(vel_score, 2),
            "traj_score": round(traj_score, 2),
            "traj_trending": traj.get("trending", False),
            "traj_direction": traj.get("trend_direction"),
            "traj_rounds": traj.get("rounds", 0),
            "traj_avg_move": traj.get("avg_round_move", 0),
            "traj_dir_changes": traj.get("direction_changes", 0),
            "tp_score": round(tp_score, 2),
            "token_price": token_price,
            "up_price": up_price,
            "down_price": down_price,
            "bet_size": bet_size,
            "seconds_left": round(seconds_until_close, 1),
            "tick_count": len(self._ticks),
            "binance_high": max(t[1] for t in self._ticks),
            "binance_low": min(t[1] for t in self._ticks),
            "binance_range": max(t[1] for t in self._ticks) - min(t[1] for t in self._ticks),
            "reasons": " | ".join(reasons),
        })

        confidence = min(0.90, 0.50 + conviction / 20.0)

        logger.info(
            f"[DATA] {direction} score={score:+.1f} conv={conviction:.1f} "
            f"bet=${bet_size:.0f} | {' | '.join(reasons)}"
        )

        return TradeSignal(
            direction=direction,
            confidence=confidence,
            token_id=token_id,
            token_price=token_price or 0.50,
            bet_size_usdc=bet_size,
            move_usd=move_usd,
            move_pct=move_pct,
            signal_source="data_collector",
            snipe_timing=int(seconds_until_close),
        )

    def get_window_data(self) -> dict:
        """Return the full data snapshot for this window (for rich logging)."""
        return dict(self._window_data)

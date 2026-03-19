"""
Strategy V6: "Data-Driven" — Built from 107 bets of historical data analysis.

Key findings from data:
  - oracle+binance = 75% WR (vs oracle_lock 50.5%) → require multi-source
  - Token price >0.505 = 42.5% WR → hard gate at ≤0.505
  - $20-24 bet range = 64.2% WR → target this sizing
  - Confidence 0.80-0.90 sweet spot → calibrate to this range
  - Snipe timing 25s/15s/5s good, 10s/20s bad → avoid whipsaw zones
  - Smaller moves win more → don't require huge momentum
  - Data Streams disagreement = death → hard veto
  - Oracle trending boosts WR, choppy (3+ flips) kills it
  - Oracle 6-7 rounds = danger zone (18% WR)

Philosophy: Only bet when multiple independent sources agree. Size bets
aggressively in the $20-24 sweet spot. Use a weighted scoring system
(like data collector) but with data-calibrated weights and hard filters
derived from actual results. Goal: bet often with high accuracy.

Entry: 25-5s (avoid whipsaw at 10s/20s — uses discrete timing bands)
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


class StrategyV6:

    # Entry timing: 25-5s but skip whipsaw zones (10s, 20s)
    MAX_ENTRY = 25
    MIN_ENTRY = 5
    WHIPSAW_ZONES = {10, 20}  # ±1s buffer applied in code

    # Bet sizing: data shows $20-24 = 64.2% WR
    MIN_BET = 18.0
    MAX_BET = 24.0

    # Token price: >0.505 = 42.5% WR trap zone
    MAX_TOKEN_PRICE = 0.505

    # Oracle thresholds (data-calibrated)
    ORACLE_AGREE_MIN = 0.70     # Multi-source needs 70%+ oracle
    ORACLE_LOCK_MIN = 0.80      # Single-source needs higher bar

    # Binance: smaller moves actually win more — lower threshold
    MIN_BINANCE_MOVE = 15.0     # $15 minimum (data shows small moves win)

    # Scoring weights (calibrated from data collector results + win analysis)
    W_ORACLE = 4.0       # Oracle is strongest predictor
    W_BINANCE = 2.0      # Binance confirmation matters
    W_DATA_STREAMS = 3.5  # DS is near-settlement source, very reliable
    W_VELOCITY = 1.0     # Momentum helps but low weight
    W_TRAJECTORY = 2.5   # Trending oracle = strong edge
    W_TOKEN = 0.5        # Market odds — weak but useful

    # Minimum score to bet (filters out pure noise)
    MIN_SCORE = 3.0

    def __init__(self, config, data_streams: Optional["DataStreamsReader"] = None):
        self.config = config
        self.data_streams = data_streams

        self._window_slug: Optional[str] = None
        self._open_price: Optional[float] = None
        self._ticks: list[tuple[float, float]] = []
        self._fired: bool = False
        self._window_data: dict = {}

        # Circuit breaker (was missing — all other strategies have this)
        self._consecutive_losses: int = 0
        self._cooldown_windows: int = 0

    def on_price_update(self, update: PriceUpdate, market: Optional[BtcMarket]):
        if not market:
            return
        if market.slug != self._window_slug:
            if self._cooldown_windows > 0:
                self._cooldown_windows -= 1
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

        if self._cooldown_windows > 0:
            return None

        if not self._open_price or len(self._ticks) < 20:
            return None

        # --- Entry timing: 25-5s, skip whipsaw zones (9-11s, 19-21s) ---
        if seconds_until_close > self.MAX_ENTRY or seconds_until_close < self.MIN_ENTRY:
            return None

        secs_int = int(seconds_until_close)
        for wz in self.WHIPSAW_ZONES:
            if abs(secs_int - wz) <= 1:
                return None  # In whipsaw zone, wait

        current_price = self._ticks[-1][1]
        move_usd = current_price - self._open_price
        move_pct = move_usd / self._open_price * 100

        # --- Hard filter: token price gate (data: >0.505 = 42.5% WR) ---
        up_price = market.up_price or 0.50
        down_price = market.down_price or 0.50

        # ============================================================
        # SCORING SYSTEM: Data-calibrated weighted signals
        # ============================================================
        score = 0.0
        reasons = []
        sources_agreeing = 0  # Count independent sources that agree

        # --- 1. Oracle (weight 4x — strongest predictor) ---
        oracle_dir = None
        oracle_cert = 0.0
        oracle_score = 0.0
        if oracle and oracle.available:
            ds_price = None
            if self.data_streams and self.data_streams.connected:
                ds_price = self.data_streams.get_settlement_price("btc/usd")
            oracle_dir, oracle_cert = oracle.get_signal(
                seconds_until_close, binance_price=ds_price or current_price
            )
            if oracle_dir and oracle_cert >= self.ORACLE_AGREE_MIN:
                oracle_score = oracle_cert * self.W_ORACLE
                if oracle_dir == "Down":
                    oracle_score = -oracle_score
                score += oracle_score
                sources_agreeing += 1
                reasons.append(f"oracle:{oracle_dir}({oracle_cert:.0%})={oracle_score:+.1f}")

        # --- Hard filter: oracle 6-7 rounds = 18% WR danger zone ---
        traj = {}
        if oracle and oracle.available and hasattr(oracle, 'get_trajectory'):
            traj = oracle.get_trajectory()
            if traj.get("rounds", 0) in (6, 7):
                return None  # Danger zone

            # Also skip if avg oracle round move is tiny (36% WR)
            if traj.get("rounds", 0) > 0 and abs(traj.get("avg_round_move", 0)) < 5:
                return None

        # --- 2. Binance move (weight 2x) ---
        binance_score = 0.0
        binance_dir = "Up" if move_usd > 0 else "Down"
        if abs(move_usd) >= self.MIN_BINANCE_MOVE:
            # Data shows smaller moves win more — cap magnitude scaling
            magnitude = min(abs(move_usd) / 75.0, 2.0) * self.W_BINANCE
            binance_score = magnitude if move_usd > 0 else -magnitude
            score += binance_score
            sources_agreeing += 1
            reasons.append(f"binance:{binance_dir}(${move_usd:+.0f})={binance_score:+.1f}")

        # --- 3. Data Streams (weight 3.5x — near-settlement source) ---
        ds_score = 0.0
        ds_dir = None
        ds_price_val = None
        if self.data_streams and self.data_streams.connected:
            ds_price_val = self.data_streams.get_settlement_price("btc/usd")
            if ds_price_val and oracle and oracle.open_price:
                ds_move = ds_price_val - oracle.open_price
                if abs(ds_move) > 3:
                    ds_dir = "Up" if ds_move > 0 else "Down"
                    magnitude = min(abs(ds_move) / 50.0, 2.5) * self.W_DATA_STREAMS
                    ds_score = magnitude if ds_move > 0 else -magnitude
                    score += ds_score
                    sources_agreeing += 1
                    reasons.append(f"DS:{ds_dir}(${ds_move:+.0f})={ds_score:+.1f}")

        # --- Hard filter: DS disagrees with oracle = hard veto ---
        if oracle_dir and ds_dir and ds_dir != oracle_dir:
            return None

        # --- 4. Binance velocity (weight 1x) ---
        vel_score = 0.0
        if len(self._ticks) >= 30:
            recent = [t[1] for t in self._ticks[-15:]]
            older = [t[1] for t in self._ticks[-30:-15]]
            recent_move = recent[-1] - recent[0]
            older_move = older[-1] - older[0]
            if abs(recent_move) > abs(older_move) and recent_move * older_move > 0:
                # Accelerating in same direction
                vel_score = self.W_VELOCITY if recent_move > 0 else -self.W_VELOCITY
                reasons.append(f"vel:accel={vel_score:+.1f}")
            elif recent_move * older_move < 0:
                # Reversing — penalize (halved)
                vel_score = (self.W_VELOCITY * 0.3) if recent_move > 0 else -(self.W_VELOCITY * 0.3)
                reasons.append(f"vel:reverse={vel_score:+.1f}")
            score += vel_score

        # --- 5. Oracle trajectory (weight 2.5x) ---
        traj_score = 0.0
        if traj.get("trending") and traj.get("trend_direction"):
            trend_dir = traj["trend_direction"]
            traj_score = self.W_TRAJECTORY if trend_dir == "Up" else -self.W_TRAJECTORY
            score += traj_score
            reasons.append(f"trend:{trend_dir}={traj_score:+.1f}")
        elif traj.get("direction_changes", 0) >= 3:
            # Choppy market — penalize score
            score *= 0.6
            reasons.append("trend:choppy(score*0.6)")

        # --- 6. Token price (weight 0.5x) ---
        tp_score = 0.0
        if up_price < 0.48:
            tp_score = -self.W_TOKEN
            reasons.append(f"token:Down_fav={tp_score:+.1f}")
        elif down_price < 0.48:
            tp_score = self.W_TOKEN
            reasons.append(f"token:Up_fav={tp_score:+.1f}")
        score += tp_score

        # ============================================================
        # DECISION FILTERS (data-driven gates)
        # ============================================================
        direction = "Up" if score > 0 else "Down"
        conviction = abs(score)

        # Must have minimum conviction
        if conviction < self.MIN_SCORE:
            return None

        # Must have at least 2 independent sources agreeing
        if sources_agreeing < 2:
            return None

        # Token price gate: direction-specific
        token_price = up_price if direction == "Up" else down_price
        if token_price > self.MAX_TOKEN_PRICE:
            return None

        # Never bet against oracle trend
        if traj.get("trending") and traj.get("trend_direction"):
            if traj["trend_direction"] != direction:
                return None

        # Never bet against oracle direction (if oracle has strong opinion)
        if oracle_dir and oracle_cert >= 0.75 and oracle_dir != direction:
            return None

        token_id = market.up_token_id if direction == "Up" else market.down_token_id
        if not token_id:
            return None

        # ============================================================
        # BET SIZING: Target $20-24 range (64.2% WR sweet spot)
        # ============================================================
        # Scale within $18-24 based on conviction
        conviction_scale = min((conviction - self.MIN_SCORE) / 7.0, 1.0)
        bet_size = round(self.MIN_BET + conviction_scale * (self.MAX_BET - self.MIN_BET), 2)

        # Boost to full size when 3+ sources agree (oracle+binance = 75% WR)
        if sources_agreeing >= 3:
            bet_size = self.MAX_BET

        # Circuit breaker: reduce bet on loss streaks
        if self._consecutive_losses >= 3:
            bet_size = round(bet_size * 0.5, 2)

        # Confidence calibrated to 0.80-0.90 sweet spot
        confidence = min(0.90, 0.75 + conviction / 30.0)

        self._fired = True

        # Store rich data for learning
        self._window_data.update({
            "score": round(score, 2),
            "conviction": round(conviction, 2),
            "direction": direction,
            "sources_agreeing": sources_agreeing,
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

        logger.info(
            f"[V6] {direction} score={score:+.1f} conv={conviction:.1f} "
            f"sources={sources_agreeing} bet=${bet_size:.0f} conf={confidence:.0%} | "
            f"{' | '.join(reasons)}"
        )

        return TradeSignal(
            direction=direction,
            confidence=confidence,
            token_id=token_id,
            token_price=token_price or 0.50,
            bet_size_usdc=bet_size,
            move_usd=move_usd,
            move_pct=move_pct,
            signal_source="v6_data_driven",
            snipe_timing=secs_int,
        )

    def get_window_data(self) -> dict:
        """Return the full data snapshot for this window."""
        return dict(self._window_data)

    def report_result(self, won: bool, snipe_timing: int = 0):
        """Update circuit breaker after bet resolves."""
        if won:
            self._consecutive_losses = 0
        else:
            self._consecutive_losses += 1
            if self._consecutive_losses >= 5:
                self._cooldown_windows = 2
                logger.warning(f"[V6] Circuit breaker: {self._consecutive_losses} losses — pausing 2 windows")

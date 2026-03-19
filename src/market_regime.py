"""
Market Regime Detector v2 — Multi-timeframe, persistent, self-learning.

Regime detection uses:
  - Multi-timeframe analysis (short 10w, medium 30w, long 60w)
  - Exponential decay weighting (recent windows matter more)
  - Move magnitude (not just direction)
  - Momentum detection (is the trend accelerating?)
  - Short vs long divergence (reversal signals)
  - BTC macro trend (1h/4h price direction)
  - Oracle-Binance divergence
  - All state persisted to disk — survives restarts
"""

import json
import math
import os
import time
from collections import deque, defaultdict
from dataclasses import dataclass, asdict
from enum import Enum
from typing import Optional

from loguru import logger

DATA_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data")
REGIME_FILE = os.path.join(DATA_DIR, "regime_state.json")


class Regime(str, Enum):
    STRONG_BULL = "strong_bull"
    MILD_BULL = "mild_bull"
    NEUTRAL = "neutral"
    MILD_BEAR = "mild_bear"
    STRONG_BEAR = "strong_bear"
    CHOPPY = "choppy"


@dataclass
class WindowSnapshot:
    timestamp: float
    slug: str
    outcome: str
    oracle_open: float
    oracle_close: float
    move_pct: float
    hour: int
    btc_price: float = 0


class MarketRegimeDetector:
    """Multi-timeframe regime detection with persistence."""

    # Timeframes for analysis
    SHORT = 10   # ~50 min — fast reactions
    MEDIUM = 30  # ~2.5 hours — established trends
    LONG = 60    # ~5 hours — macro context

    # Decay factor for exponential weighting (0.95 = recent windows ~2x weight of 14-window-old ones)
    DECAY = 0.95

    def __init__(self):
        self._windows: deque[WindowSnapshot] = deque(maxlen=200)
        self._hour_stats: dict[int, dict] = {}
        self._regime: Regime = Regime.NEUTRAL
        self._regime_data: dict = {}
        self._last_update: float = 0

        # BTC price tracking for macro trend
        self._btc_prices: deque[tuple[float, float]] = deque(maxlen=1000)

        # Oracle vs Binance divergence tracking
        self._divergence_history: deque[float] = deque(maxlen=100)

        # Strategy-condition matrix — persisted
        self._strategy_matrix: dict[str, dict[str, dict]] = defaultdict(
            lambda: defaultdict(lambda: {"wins": 0, "losses": 0, "pnl": 0.0})
        )

        # Initialize hour stats
        for h in range(24):
            self._hour_stats[h] = {"up": 0, "down": 0, "total": 0}

        # Load persisted state
        self._load_state()

    # ------------------------------------------------------------------
    # Persistence
    # ------------------------------------------------------------------

    def save_state(self):
        """Save all regime state to disk."""
        state = {
            "hour_stats": self._hour_stats,
            "strategy_matrix": {
                sname: dict(conds) for sname, conds in self._strategy_matrix.items()
            },
            "windows": [
                {"timestamp": w.timestamp, "slug": w.slug, "outcome": w.outcome,
                 "oracle_open": w.oracle_open, "oracle_close": w.oracle_close,
                 "move_pct": w.move_pct, "hour": w.hour, "btc_price": w.btc_price}
                for w in self._windows
            ],
            "saved_at": time.time(),
        }
        try:
            with open(REGIME_FILE, "w", encoding="utf-8") as f:
                json.dump(state, f, indent=2, default=str)
        except OSError as e:
            logger.error(f"[REGIME] Save failed: {e}")

    def _load_state(self):
        """Load regime state from disk."""
        if not os.path.isfile(REGIME_FILE):
            return
        try:
            with open(REGIME_FILE, "r", encoding="utf-8") as f:
                state = json.load(f)

            # Restore hour stats
            for h_str, stats in state.get("hour_stats", {}).items():
                h = int(h_str)
                self._hour_stats[h] = stats

            # Restore strategy matrix
            for sname, conds in state.get("strategy_matrix", {}).items():
                for ckey, stats in conds.items():
                    self._strategy_matrix[sname][ckey] = stats

            # Restore window snapshots
            for w in state.get("windows", []):
                self._windows.append(WindowSnapshot(**w))

            self._recalculate()

            n_windows = len(self._windows)
            n_matrix = len(self._strategy_matrix)
            total_hours = sum(s["total"] for s in self._hour_stats.values())
            logger.info(
                f"[REGIME] Loaded: {n_windows} windows | {n_matrix} strategies in matrix | "
                f"{total_hours} hour records | regime={self._regime.value}"
            )
        except Exception as e:
            logger.warning(f"[REGIME] Load failed: {e}")

    # ------------------------------------------------------------------
    # Data ingestion
    # ------------------------------------------------------------------

    def on_window_close(self, slug: str, outcome: str,
                        oracle_open: float, oracle_close: float,
                        btc_price: float = 0):
        """Call when a window resolves."""
        if not outcome or not oracle_open or not oracle_close:
            return

        from datetime import datetime, timezone
        hour = datetime.now(timezone.utc).hour
        move_pct = (oracle_close - oracle_open) / oracle_open * 100 if oracle_open else 0

        snap = WindowSnapshot(
            timestamp=time.time(), slug=slug, outcome=outcome,
            oracle_open=oracle_open, oracle_close=oracle_close,
            move_pct=move_pct, hour=hour, btc_price=btc_price,
        )
        self._windows.append(snap)

        self._hour_stats[hour]["total"] += 1
        if outcome == "Up":
            self._hour_stats[hour]["up"] += 1
        else:
            self._hour_stats[hour]["down"] += 1

        self._recalculate()

        # Auto-save every 10 windows
        if len(self._windows) % 10 == 0:
            self.save_state()

    def on_btc_price(self, price: float):
        now = time.time()
        if self._btc_prices and now - self._btc_prices[-1][0] < 10:
            return
        self._btc_prices.append((now, price))

    def on_divergence(self, oracle_price: float, binance_price: float):
        if oracle_price and binance_price:
            div_pct = abs(oracle_price - binance_price) / binance_price * 100
            self._divergence_history.append(div_pct)

    def record_strategy_result(self, strategy_name: str, won: bool, pnl: float,
                                regime: str, hour: int, volatility: str):
        for condition_key in [
            f"regime:{regime}",
            f"hour:{hour}",
            f"vol:{volatility}",
            f"regime:{regime}+hour:{hour}",
            f"regime:{regime}+vol:{volatility}",
        ]:
            entry = self._strategy_matrix[strategy_name][condition_key]
            if won:
                entry["wins"] += 1
            else:
                entry["losses"] += 1
            entry["pnl"] = round(entry["pnl"] + pnl, 2)

    # ------------------------------------------------------------------
    # Multi-timeframe regime detection
    # ------------------------------------------------------------------

    def _weighted_up_pct(self, windows: list) -> float:
        """Exponentially-weighted Up percentage — recent windows count more."""
        if not windows:
            return 0.5
        total_weight = 0.0
        up_weight = 0.0
        for i, w in enumerate(windows):
            weight = self.DECAY ** (len(windows) - 1 - i)  # Most recent = highest weight
            total_weight += weight
            if w.outcome == "Up":
                up_weight += weight
        return up_weight / total_weight if total_weight > 0 else 0.5

    def _momentum(self, windows: list) -> float:
        """Is the trend accelerating? Compare first-half vs second-half Up%."""
        if len(windows) < 6:
            return 0.0
        mid = len(windows) // 2
        first_half = sum(1 for w in windows[:mid] if w.outcome == "Up") / mid
        second_half = sum(1 for w in windows[mid:] if w.outcome == "Up") / (len(windows) - mid)
        return second_half - first_half  # Positive = accelerating upward

    def _recalculate(self):
        all_windows = list(self._windows)
        if len(all_windows) < 5:
            self._regime = Regime.NEUTRAL
            self._regime_data = {"reason": "insufficient_data", "windows": len(all_windows)}
            return

        # Multi-timeframe slices
        short = all_windows[-self.SHORT:]
        medium = all_windows[-self.MEDIUM:]
        long_w = all_windows[-self.LONG:]

        # Weighted Up% at each timeframe
        short_up = self._weighted_up_pct(short)
        medium_up = self._weighted_up_pct(medium)
        long_up = self._weighted_up_pct(long_w) if len(long_w) >= 20 else medium_up

        # Momentum: is the short-term diverging from long-term?
        momentum = self._momentum(medium)

        # Volatility across medium timeframe
        moves = [abs(w.move_pct) for w in medium]
        avg_move = sum(moves) / len(moves)

        # Large move ratio
        large_moves = sum(1 for m in moves if m > 0.15)
        large_pct = large_moves / len(moves)

        # Choppiness: direction flip rate in short timeframe
        flips = sum(1 for i in range(1, len(short)) if short[i].outcome != short[i - 1].outcome)
        flip_rate = flips / max(1, len(short) - 1)

        # Current streak
        streak = 1
        for i in range(len(all_windows) - 1, 0, -1):
            if all_windows[i].outcome == all_windows[i - 1].outcome:
                streak += 1
            else:
                break

        # Short-vs-long divergence (potential reversal signal)
        divergence = short_up - long_up  # Positive = short-term more bullish than long

        # BTC macro trend
        btc_trend_pct = 0.0
        btc_trend_dir = "flat"
        if len(self._btc_prices) >= 10:
            now_price = self._btc_prices[-1][1]
            for hours_back, label in [(1, "1h"), (4, "4h")]:
                cutoff = time.time() - hours_back * 3600
                old = [(t, p) for t, p in self._btc_prices if t <= cutoff]
                if old:
                    change = (now_price - old[-1][1]) / old[-1][1] * 100
                    if hours_back == 1:
                        btc_trend_pct = change
                        btc_trend_dir = "up" if change > 0.2 else "down" if change < -0.2 else "flat"

        # Oracle-Binance divergence
        avg_div = sum(self._divergence_history) / len(self._divergence_history) if self._divergence_history else 0

        # ── REGIME CLASSIFICATION ──
        # Uses a scoring system instead of hardcoded thresholds
        bull_score = 0.0
        bear_score = 0.0
        chop_score = 0.0

        # Directional scores from multiple timeframes (weighted by reliability)
        bull_score += (short_up - 0.5) * 30    # Short-term direction (fast, noisy)
        bull_score += (medium_up - 0.5) * 50   # Medium-term direction (main signal)
        bull_score += (long_up - 0.5) * 20     # Long-term context

        bear_score = -bull_score  # Symmetric

        # Momentum amplifies direction
        if momentum > 0.1:
            bull_score += 10  # Trend accelerating up
        elif momentum < -0.1:
            bear_score += 10  # Trend accelerating down

        # BTC macro trend as confirmation
        if btc_trend_dir == "up":
            bull_score += 5
        elif btc_trend_dir == "down":
            bear_score += 5

        # Choppiness score
        chop_score += flip_rate * 40  # High flip rate = choppy
        if abs(momentum) < 0.05 and abs(medium_up - 0.5) < 0.08:
            chop_score += 10  # No trend + no momentum = chop
        if avg_div > 0.01:
            chop_score += 5  # High oracle-binance divergence = uncertain

        # Streak dampening: long streaks suggest regime is ending
        if streak >= 6:
            # Reduce confidence in current direction
            if bull_score > 0:
                bull_score *= 0.8
            if bear_score > 0:
                bear_score *= 0.8
            chop_score += 5

        # Classify based on scores
        if chop_score > 25 and chop_score > max(bull_score, bear_score) * 0.7:
            regime = Regime.CHOPPY
        elif bull_score >= 20:
            regime = Regime.STRONG_BULL
        elif bull_score >= 8:
            regime = Regime.MILD_BULL
        elif bear_score >= 20:
            regime = Regime.STRONG_BEAR
        elif bear_score >= 8:
            regime = Regime.MILD_BEAR
        else:
            regime = Regime.NEUTRAL

        vol_class = "high" if avg_move > 0.15 else "low" if avg_move < 0.05 else "normal"

        old_regime = self._regime
        self._regime = regime

        self._regime_data = {
            "regime": regime.value,
            "windows_analyzed": len(medium),
            # Direction
            "up_pct": round(medium_up * 100, 1),
            "down_pct": round((1 - medium_up) * 100, 1),
            "short_up_pct": round(short_up * 100, 1),
            "long_up_pct": round(long_up * 100, 1),
            # Momentum & divergence
            "momentum": round(momentum, 3),
            "short_long_divergence": round(divergence, 3),
            # Volatility
            "avg_move_pct": round(avg_move, 4),
            "large_move_pct": round(large_pct * 100, 1),
            "volatility": vol_class,
            # Choppiness
            "flip_rate": round(flip_rate * 100, 1),
            "current_streak": streak,
            "streak_direction": all_windows[-1].outcome if all_windows else None,
            # Scores (for transparency)
            "bull_score": round(bull_score, 1),
            "bear_score": round(bear_score, 1),
            "chop_score": round(chop_score, 1),
            # BTC macro
            "btc_trend_pct": round(btc_trend_pct, 3),
            "btc_trend_dir": btc_trend_dir,
            # Divergence
            "avg_divergence_pct": round(avg_div, 4),
        }

        if old_regime != regime:
            logger.info(
                f"[REGIME] {old_regime.value} -> {regime.value} | "
                f"short={short_up*100:.0f}% med={medium_up*100:.0f}% long={long_up*100:.0f}% | "
                f"momentum={momentum:+.2f} | vol={vol_class} | "
                f"scores: bull={bull_score:.0f} bear={bear_score:.0f} chop={chop_score:.0f} | "
                f"BTC={btc_trend_dir}"
            )

        self._last_update = time.time()

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def get_regime(self) -> Regime:
        return self._regime

    def get_regime_data(self) -> dict:
        from datetime import datetime, timezone
        hour = datetime.now(timezone.utc).hour
        data = dict(self._regime_data)
        data["current_hour"] = hour
        data["volatility_class"] = data.get("volatility", "normal")

        # Hour-specific analysis — crucial for 5-minute window trading
        h_stats = self._hour_stats.get(hour, {"up": 0, "down": 0, "total": 0})
        data["hour_stats"] = h_stats
        h_total = h_stats.get("total", 0)
        if h_total >= 5:
            h_up_pct = h_stats["up"] / h_total
            data["hour_bias"] = "up" if h_up_pct > 0.6 else "down" if h_up_pct < 0.4 else "neutral"
            data["hour_up_pct"] = round(h_up_pct * 100, 1)
            data["hour_confidence"] = "high" if h_total >= 20 else "medium" if h_total >= 10 else "low"
        else:
            data["hour_bias"] = "unknown"
            data["hour_up_pct"] = 50.0
            data["hour_confidence"] = "none"

        # Recent windows THIS hour only (micro-regime within the hour)
        hour_windows = [w for w in self._windows if w.hour == hour]
        recent_hour = hour_windows[-6:] if len(hour_windows) >= 3 else []
        if recent_hour:
            h_recent_up = sum(1 for w in recent_hour if w.outcome == "Up") / len(recent_hour)
            data["hour_recent_up_pct"] = round(h_recent_up * 100, 1)
            data["hour_recent_windows"] = len(recent_hour)
        else:
            data["hour_recent_up_pct"] = 50.0
            data["hour_recent_windows"] = 0

        return data

    def get_trend_direction(self) -> Optional[str]:
        if self._regime in (Regime.STRONG_BULL, Regime.MILD_BULL):
            return "Up"
        elif self._regime in (Regime.STRONG_BEAR, Regime.MILD_BEAR):
            return "Down"
        return None

    def get_hour_analysis(self) -> dict:
        result = {}
        for h in range(24):
            stats = self._hour_stats[h]
            total = stats["total"]
            if total > 0:
                up_pct = stats["up"] / total * 100
                result[h] = {
                    "total": total, "up": stats["up"], "down": stats["down"],
                    "up_pct": round(up_pct, 1),
                    "favorable": up_pct > 60 or up_pct < 40,
                }
            else:
                result[h] = {"total": 0, "up": 0, "down": 0, "up_pct": 50, "favorable": False}
        return result

    def get_best_strategies_for_conditions(self, regime: str, hour: int,
                                            volatility: str, min_bets: int = 3) -> list:
        scores = []
        condition_keys = [
            f"regime:{regime}+hour:{hour}",
            f"regime:{regime}+vol:{volatility}",
            f"regime:{regime}",
            f"hour:{hour}",
            f"vol:{volatility}",
        ]
        weight_map = [4.0, 3.0, 2.0, 1.5, 1.0]

        for strat_name, conditions in self._strategy_matrix.items():
            total_score = 0
            total_bets = 0

            for i, key in enumerate(condition_keys):
                entry = conditions.get(key)
                if entry and (entry["wins"] + entry["losses"]) >= 1:
                    n = entry["wins"] + entry["losses"]
                    wr = entry["wins"] / n
                    total_score += (wr - 0.5) * n * weight_map[i]
                    total_bets += n

            if total_bets >= min_bets:
                scores.append({
                    "name": strat_name,
                    "score": round(total_score, 2),
                    "bets_in_conditions": total_bets,
                    "conditions_matched": sum(1 for k in condition_keys if k in conditions),
                })

        scores.sort(key=lambda x: x["score"], reverse=True)
        return scores[:10]

    def get_strategy_matrix(self) -> dict:
        result = {}
        for strat_name, conditions in self._strategy_matrix.items():
            strat_data = {}
            for cond_key, stats in conditions.items():
                total = stats["wins"] + stats["losses"]
                if total > 0:
                    strat_data[cond_key] = {
                        "wins": stats["wins"], "losses": stats["losses"],
                        "pnl": stats["pnl"], "total": total,
                        "wr": round(stats["wins"] / total * 100, 1),
                    }
            if strat_data:
                result[strat_name] = strat_data
        return result

    def to_dict(self) -> dict:
        from datetime import datetime, timezone
        hour = datetime.now(timezone.utc).hour
        return {
            "regime": self._regime.value,
            **self._regime_data,
            "current_hour": hour,
            "total_windows": len(self._windows),
            "btc_prices_tracked": len(self._btc_prices),
            "divergence_samples": len(self._divergence_history),
            "matrix_strategies": len(self._strategy_matrix),
        }

    def feed_historical(self, bets: list):
        """Feed historical bet data to bootstrap hour stats."""
        for b in bets:
            outcome = b.get("actual_outcome")
            if not outcome:
                continue
            placed = b.get("placed_at", 0)
            if placed:
                from datetime import datetime, timezone
                hour = datetime.fromtimestamp(placed, tz=timezone.utc).hour
                self._hour_stats[hour]["total"] += 1
                if outcome == "Up":
                    self._hour_stats[hour]["up"] += 1
                else:
                    self._hour_stats[hour]["down"] += 1

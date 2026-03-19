"""
Adaptive Strategy v3 — Maximum data, maximum freedom, maximum intelligence.

Every possible signal is available as a configurable parameter:
  - Price direction (Binance, oracle, consensus, any combination)
  - Price velocity & acceleration
  - Volatility within window
  - Direction consistency (how many ticks in a row)
  - Token price / market odds
  - Move size from open
  - Cross-exchange spread
  - Time of day
  - Previous window outcome (momentum vs mean reversion)
  - Oracle trajectory, rounds, certainty
  - Everything is a tunable parameter the agent can evolve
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
    from .multi_exchange_feed import MultiExchangeFeed
    from .pyth_feed import PythFeed


DEFAULT_PARAMS = {
    "name": "default",
    # Token price gate
    "token_price_min": 0.0,
    "token_price_max": 1.0,
    # Move filter (% from open)
    "move_pct_min": 0.0,
    "move_pct_max": 999.0,
    # Timing (seconds before close) — NO LIMITS
    "timing_start": 120,
    "timing_end": 1,
    # Direction source: "oracle", "binance", "either", "both_agree", "consensus"
    "direction_source": "oracle",
    # Oracle settings
    "use_oracle": True,
    "oracle_min_cert": 0.70,
    "require_oracle_trend_agree": True,
    "skip_oracle_rounds_6_7": True,
    "skip_oracle_avg_move_lt": 5.0,
    # Binance settings
    "binance_min_move_usd": 0.0,
    "require_binance_agree": False,
    "binance_disagree_threshold": 10.0,
    # Velocity / momentum
    "use_velocity": False,
    "velocity_lookback": 15,
    "require_acceleration": False,
    # Volatility
    "use_volatility_filter": False,
    "max_volatility_pct": 0.50,    # Skip if intra-window range > this %
    "min_volatility_pct": 0.0,
    # Direction consistency
    "use_consistency": False,
    "min_consistent_ticks": 5,      # N ticks in a row same direction
    # Cross-exchange
    "use_spread_filter": False,
    "max_spread_usd": 100.0,
    "min_exchanges_agree": 0,
    # Time of day
    "use_hour_filter": False,
    "good_hours": [],               # Empty = all hours ok
    "bad_hours": [],                 # Skip these hours
    # Previous window
    "use_prev_window": False,
    "prev_window_mode": "none",     # "momentum" = bet same as prev, "reversal" = bet opposite
    # Bet sizing
    "bet_size": 20.0,
    "reduced_bet": 15.0,
    # Circuit breaker
    "loss_streak_reduce": 3,
    "loss_streak_pause": 5,
    "cooldown_windows": 2,
}


class AdaptiveStrategy:

    def __init__(self, params: dict, data_streams=None,
                 multi_exchange=None, pyth=None):
        self.params = {**DEFAULT_PARAMS, **params}
        self.data_streams = data_streams
        self.multi_exchange = multi_exchange
        self.pyth = pyth
        self.name = self.params["name"]

        # Window state
        self._window_slug: Optional[str] = None
        self._open_price: Optional[float] = None
        self._ticks: list[tuple[float, float]] = []
        self._fired: bool = False
        self._window_high: Optional[float] = None
        self._window_low: Optional[float] = None
        self._prev_outcome: Optional[str] = None  # Previous window result

        # Results
        self.wins: int = 0
        self.losses: int = 0
        self.total_pnl: float = 0.0
        self.bets: list[dict] = []

        # Circuit breaker
        self._consecutive_losses: int = 0
        self._cooldown_windows: int = 0

    @property
    def total_bets(self) -> int:
        return self.wins + self.losses

    @property
    def win_rate(self) -> float:
        if self.total_bets == 0:
            return 0.0
        return self.wins / self.total_bets * 100

    @property
    def roi(self) -> float:
        risked = sum(b.get("bet_size", 0) for b in self.bets)
        return (self.total_pnl / risked * 100) if risked > 0 else 0.0

    @property
    def per_bet(self) -> float:
        return self.total_pnl / self.total_bets if self.total_bets > 0 else 0.0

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
            self._window_high = None
            self._window_low = None

        if self._open_price is None:
            self._open_price = update.price

        self._ticks.append((update.timestamp, update.price))

        # Track high/low
        if self._window_high is None or update.price > self._window_high:
            self._window_high = update.price
        if self._window_low is None or update.price < self._window_low:
            self._window_low = update.price

    def get_signal(
        self,
        market: "BtcMarket",
        seconds_until_close: float,
        oracle=None,
    ) -> Optional[TradeSignal]:

        if self._fired or self._cooldown_windows > 0:
            return None

        if not self._open_price or len(self._ticks) < 3:
            return None

        p = self.params
        secs = int(seconds_until_close)

        # --- TIMING ---
        if secs > p["timing_start"] or secs < p["timing_end"]:
            return None

        current_price = self._ticks[-1][1]
        move_usd = current_price - self._open_price
        move_pct = abs(move_usd / self._open_price * 100)

        # --- MOVE FILTER ---
        if move_pct < p["move_pct_min"] or move_pct >= p["move_pct_max"]:
            return None

        # --- BINANCE MIN MOVE ---
        if abs(move_usd) < p.get("binance_min_move_usd", 0):
            return None

        # --- TIME OF DAY ---
        if p.get("use_hour_filter", False):
            from datetime import datetime, timezone
            hour = datetime.now(timezone.utc).hour
            bad = p.get("bad_hours", [])
            good = p.get("good_hours", [])
            if bad and hour in bad:
                return None
            if good and hour not in good:
                return None

        # --- VOLATILITY FILTER ---
        if p.get("use_volatility_filter", False) and self._window_high and self._window_low:
            vol_pct = (self._window_high - self._window_low) / self._open_price * 100
            if vol_pct > p.get("max_volatility_pct", 0.50):
                return None
            if vol_pct < p.get("min_volatility_pct", 0.0):
                return None

        # --- GET ALL DIRECTION SIGNALS ---
        oracle_dir = None
        oracle_cert = 0.0
        binance_dir = "Up" if move_usd > 0 else "Down"
        ds_price = None

        if self.data_streams and self.data_streams.connected:
            ds_price = self.data_streams.get_settlement_price("btc/usd")

        if p.get("use_oracle", True) and oracle and oracle.available:
            oracle_dir, oracle_cert = oracle.get_signal(
                seconds_until_close,
                binance_price=ds_price or current_price,
            )

        # Consensus direction from multi-exchange
        consensus_dir = None
        if self.multi_exchange:
            up_c, down_c, total_c = self.multi_exchange.get_direction_count(self._open_price)
            if total_c >= 2:
                consensus_dir = "Up" if up_c > down_c else "Down" if down_c > up_c else None

        # Pyth direction
        pyth_dir = None
        if self.pyth and self.pyth.btc_price and self._open_price:
            pyth_diff = self.pyth.btc_price - self._open_price
            if abs(pyth_diff) >= 3:
                pyth_dir = "Up" if pyth_diff > 0 else "Down"

        # --- DETERMINE DIRECTION ---
        direction_source = p.get("direction_source", "oracle")
        direction = None

        if direction_source == "oracle":
            if not oracle_dir or oracle_cert < p.get("oracle_min_cert", 0.70):
                return None
            direction = oracle_dir
        elif direction_source == "binance":
            if abs(move_usd) < 5:
                return None
            direction = binance_dir
        elif direction_source == "either":
            if oracle_dir and oracle_cert >= p.get("oracle_min_cert", 0.70):
                direction = oracle_dir
            elif abs(move_usd) >= 10:
                direction = binance_dir
            else:
                return None
        elif direction_source == "both_agree":
            if not oracle_dir or oracle_cert < p.get("oracle_min_cert", 0.70):
                return None
            if oracle_dir != binance_dir and abs(move_usd) > 5:
                return None
            direction = oracle_dir
        elif direction_source == "consensus":
            if not consensus_dir:
                return None
            direction = consensus_dir
        else:
            if not oracle_dir:
                return None
            direction = oracle_dir

        if not direction:
            return None

        # --- ORACLE TRAJECTORY (optional) ---
        if p.get("use_oracle", True) and oracle and oracle.available and hasattr(oracle, 'get_trajectory'):
            traj = oracle.get_trajectory()
            if p.get("skip_oracle_rounds_6_7", True) and traj.get("rounds", 0) in (6, 7):
                return None
            avg_thresh = p.get("skip_oracle_avg_move_lt", 5.0)
            if avg_thresh > 0 and traj.get("rounds", 0) >= 2 and abs(traj.get("avg_round_move", 0)) < avg_thresh:
                return None
            if p.get("require_oracle_trend_agree", True) and traj.get("trending") and traj.get("trend_direction"):
                if direction != traj["trend_direction"]:
                    return None

        # --- VELOCITY CHECK ---
        if p.get("use_velocity", False) and len(self._ticks) >= p.get("velocity_lookback", 15) * 2:
            lb = p.get("velocity_lookback", 15)
            recent = [t[1] for t in self._ticks[-lb:]]
            older = [t[1] for t in self._ticks[-lb*2:-lb]]
            recent_move = recent[-1] - recent[0]
            older_move = older[-1] - older[0]

            # Must be moving in our direction
            if direction == "Up" and recent_move <= 0:
                return None
            if direction == "Down" and recent_move >= 0:
                return None

            # Acceleration check: recent move must be bigger than older
            if p.get("require_acceleration", False):
                if abs(recent_move) <= abs(older_move):
                    return None

        # --- DIRECTION CONSISTENCY ---
        if p.get("use_consistency", False):
            min_ticks = p.get("min_consistent_ticks", 5)
            if len(self._ticks) >= min_ticks:
                last_prices = [t[1] for t in self._ticks[-min_ticks:]]
                if direction == "Up":
                    if not all(last_prices[i] >= last_prices[i-1] for i in range(1, len(last_prices))):
                        return None
                else:
                    if not all(last_prices[i] <= last_prices[i-1] for i in range(1, len(last_prices))):
                        return None

        # --- CROSS-EXCHANGE SPREAD ---
        if p.get("use_spread_filter", False) and self.multi_exchange:
            spread = self.multi_exchange.get_spread()
            if spread is not None and spread > p.get("max_spread_usd", 100):
                return None
            min_agree = p.get("min_exchanges_agree", 0)
            if min_agree > 0:
                up_c, down_c, _ = self.multi_exchange.get_direction_count(self._open_price)
                needed = up_c if direction == "Up" else down_c
                if needed < min_agree:
                    return None

        # --- PREVIOUS WINDOW ---
        if p.get("use_prev_window", False) and self._prev_outcome:
            mode = p.get("prev_window_mode", "none")
            if mode == "momentum" and direction != self._prev_outcome:
                return None  # Only bet same direction as prev window
            elif mode == "reversal" and direction == self._prev_outcome:
                return None  # Only bet opposite of prev window

        # --- BINANCE AGREEMENT VETO ---
        if p.get("require_binance_agree", False):
            if binance_dir != direction and abs(move_usd) > p.get("binance_disagree_threshold", 10):
                return None

        # --- TOKEN PRICE ---
        token_price = market.up_price if direction == "Up" else market.down_price
        if not token_price:
            return None
        if token_price < p.get("token_price_min", 0) or token_price > p.get("token_price_max", 1):
            return None

        token_id = market.up_token_id if direction == "Up" else market.down_token_id
        if not token_id:
            return None

        # --- BET SIZE ---
        bet_size = p.get("bet_size", 20.0)
        if self._consecutive_losses >= p.get("loss_streak_reduce", 3):
            bet_size = p.get("reduced_bet", 15.0)

        confidence = min(0.90, oracle_cert if oracle_cert > 0 else 0.60)
        self._fired = True

        return TradeSignal(
            direction=direction,
            confidence=confidence,
            token_id=token_id,
            token_price=token_price,
            bet_size_usdc=bet_size,
            move_usd=move_usd,
            move_pct=move_pct * (1 if move_usd >= 0 else -1),
            signal_source=f"adaptive_{self.name}",
            snipe_timing=secs,
        )

    def record_result(self, won: bool, pnl: float, bet_data: dict):
        self.bets.append(bet_data)
        # Track prev window outcome for momentum/reversal strategies
        self._prev_outcome = bet_data.get("direction") if won else ("Down" if bet_data.get("direction") == "Up" else "Up")
        if won:
            self.wins += 1
            self._consecutive_losses = 0
        else:
            self.losses += 1
            self._consecutive_losses += 1
            if self._consecutive_losses >= self.params.get("loss_streak_pause", 5):
                self._cooldown_windows = self.params.get("cooldown_windows", 2)
        self.total_pnl = round(self.total_pnl + pnl, 2)

    def to_dict(self) -> dict:
        return {
            "name": self.name,
            "params": self.params,
            "wins": self.wins,
            "losses": self.losses,
            "total_pnl": self.total_pnl,
            "win_rate": self.win_rate,
            "roi": self.roi,
            "per_bet": self.per_bet,
            "total_bets": self.total_bets,
        }

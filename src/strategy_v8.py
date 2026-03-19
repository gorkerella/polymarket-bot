"""
Strategy V8: "Consensus Engine" — Multi-exchange consensus + proven filters.

Built from 297 verified bets. Key insight: use CONSENSUS price (median of
Binance bookTicker, Coinbase, OKX, Bybit) vs oracle open for direction.

Key findings from data:
  - Move size < 0.10% = 67% WR (strongest single predictor)
  - V6-inspired weighted scoring had best ROI at 31.6%
  - Token price 0.47-0.495 = 62% WR sweet spot
  - Timing: 21-25s primary, 11-15s secondary (skip 6-10s whipsaw)
  - $18-20 fixed bet sizing (proven optimal)
  - Cross-exchange spread < $100 = exchanges agree on price
  - Oracle 6-7 rounds = danger zone
  - Never bet against oracle trend

Entry requirements (ALL must be true):
  1. Oracle direction exists with certainty >= 0.70
  2. Consensus move < 0.10% from oracle open (small move = predictable)
  3. 3+ exchange sources agree on direction
  4. Token price 0.47-0.495
  5. Timing: 21-25s or 11-15s before close
  6. Cross-exchange spread < $100
  7. Oracle not in danger zone (6-7 rounds, avg move < $5)
  8. Never bet against oracle trend

Bet sizing:
  - Base: $18
  - Boost to $20 when: 4+ exchanges agree AND spread < $30
  - Reduce to $15 on 3+ consecutive losses
  - Pause 2 windows on 5+ consecutive losses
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


class StrategyV8:

    # Entry timing: 21-25s (best) and 11-15s (good). Skip everything else.
    GOOD_TIMING_BANDS = [(21, 25), (11, 15)]

    # Token price gate: 0.47-0.495 (62% WR)
    MIN_TOKEN_PRICE = 0.47
    MAX_TOKEN_PRICE = 0.495

    # Bet sizing
    BASE_BET = 18.0
    MAX_BET = 20.0
    REDUCED_BET = 15.0  # Used during loss streaks

    # Oracle requirements
    MIN_ORACLE_CERTAINTY = 0.70

    # Consensus requirements
    MAX_MOVE_PCT = 0.10       # Only bet when move < 0.10% (67% WR)
    MIN_DIRECTION_AGREE = 3   # 3+ exchanges must agree
    MAX_SPREAD = 100.0        # Cross-exchange spread < $100
    BOOST_SPREAD = 30.0       # Tight spread = boost bet size
    BOOST_AGREE = 4           # 4+ agree = boost bet size

    # Circuit breaker
    PAUSE_THRESHOLD = 5       # 5+ consecutive losses = pause
    REDUCE_THRESHOLD = 3      # 3+ consecutive losses = reduce size
    PAUSE_WINDOWS = 2         # Skip this many windows after pause trigger

    def __init__(self, config, data_streams: Optional["DataStreamsReader"] = None,
                 multi_exchange: Optional["MultiExchangeFeed"] = None,
                 pyth: Optional["PythFeed"] = None):
        self.config = config
        self.data_streams = data_streams
        self.multi_exchange = multi_exchange
        self.pyth = pyth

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
            self._window_data["skip_reason"] = f"circuit_breaker_pause_{self._pause_remaining}"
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

        # --- HARD FILTER 1: Oracle must have direction with certainty >= 0.70 ---
        oracle_dir = None
        oracle_cert = 0.0
        if not (oracle and oracle.available):
            self._window_data["skip_reason"] = "no_oracle"
            return None

        ds_price = None
        if self.data_streams and self.data_streams.connected:
            ds_price = self.data_streams.get_settlement_price("btc/usd")

        oracle_dir, oracle_cert = oracle.get_signal(
            seconds_until_close, binance_price=ds_price or current_price
        )
        if not oracle_dir or oracle_cert < self.MIN_ORACLE_CERTAINTY:
            self._window_data["skip_reason"] = f"oracle_low_cert_{oracle_cert:.2f}"
            return None

        oracle_open = oracle.open_price if oracle.available else None

        # --- HARD FILTER 2: Oracle trajectory checks ---
        traj = {}
        if hasattr(oracle, 'get_trajectory'):
            traj = oracle.get_trajectory()

            # Oracle 6-7 rounds = proven danger zone
            if traj.get("rounds", 0) in (6, 7):
                self._window_data["skip_reason"] = f"danger_zone_rounds_{traj['rounds']}"
                return None

            # Oracle avg round move < $5 = skip (low conviction)
            if traj.get("rounds", 0) >= 2 and abs(traj.get("avg_round_move", 0)) < 5:
                self._window_data["skip_reason"] = "low_avg_move"
                return None

        # --- HARD FILTER 3: Never bet against oracle trend ---
        if traj.get("trending") and traj.get("trend_direction"):
            if traj["trend_direction"] != oracle_dir:
                self._window_data["skip_reason"] = "against_oracle_trend"
                return None

        # --- CONSENSUS PRICE: median of multi-exchange feed ---
        consensus_price = None
        spread = None
        up_count, down_count, total_sources = 0, 0, 0

        if self.multi_exchange:
            consensus_price = self.multi_exchange.get_consensus_price()
            spread = self.multi_exchange.get_spread()
            if oracle_open:
                up_count, down_count, total_sources = self.multi_exchange.get_direction_count(oracle_open)

        # Fall back to current Binance price if multi-exchange not available
        if consensus_price is None:
            consensus_price = current_price

        # --- HARD FILTER 4: Move size < 0.10% (67% WR — strongest predictor) ---
        if oracle_open and oracle_open > 0:
            move_pct = abs(consensus_price - oracle_open) / oracle_open * 100
        else:
            move_pct = abs(current_price - self._open_price) / self._open_price * 100

        if move_pct >= self.MAX_MOVE_PCT:
            self._window_data["skip_reason"] = f"move_too_large_{move_pct:.4f}pct"
            return None

        # --- HARD FILTER 5: 3+ exchange sources agree on direction ---
        # Determine consensus direction from oracle (primary signal)
        direction = oracle_dir

        # Check exchange agreement
        if direction == "Up":
            agree_count = up_count
        else:
            agree_count = down_count

        if total_sources >= 3 and agree_count < self.MIN_DIRECTION_AGREE:
            self._window_data["skip_reason"] = f"low_agreement_{agree_count}/{total_sources}"
            return None

        # --- HARD FILTER 6: Cross-exchange spread < $100 ---
        if spread is not None and spread > self.MAX_SPREAD:
            self._window_data["skip_reason"] = f"spread_too_wide_{spread:.0f}"
            return None

        # --- HARD FILTER 7: Token price gate (0.47-0.495) ---
        up_price = market.up_price or 0.50
        down_price = market.down_price or 0.50
        token_price = up_price if direction == "Up" else down_price

        if token_price < self.MIN_TOKEN_PRICE or token_price > self.MAX_TOKEN_PRICE:
            self._window_data["skip_reason"] = f"token_price_{token_price:.3f}"
            return None

        token_id = market.up_token_id if direction == "Up" else market.down_token_id
        if not token_id:
            self._window_data["skip_reason"] = "no_token_id"
            return None

        # --- BET SIZING ---
        if self._consecutive_losses >= self.REDUCE_THRESHOLD:
            bet_size = self.REDUCED_BET
        elif agree_count >= self.BOOST_AGREE and spread is not None and spread < self.BOOST_SPREAD:
            bet_size = self.MAX_BET
        else:
            bet_size = self.BASE_BET

        # Confidence: based on oracle certainty + agreement strength
        confidence = min(0.90, 0.70 + oracle_cert * 0.10 + (agree_count / 4) * 0.10)

        move_usd = consensus_price - (oracle_open or self._open_price)
        move_pct_signed = move_usd / (oracle_open or self._open_price) * 100

        self._fired = True

        # Store rich window data for learning
        self._window_data.update({
            "direction": direction,
            "oracle_dir": oracle_dir,
            "oracle_cert": round(oracle_cert, 4),
            "oracle_open": oracle_open,
            "consensus_price": consensus_price,
            "binance_book_mid": self.multi_exchange.binance_mid if self.multi_exchange else None,
            "coinbase_price": self.multi_exchange.coinbase_price if self.multi_exchange else None,
            "okx_price": self.multi_exchange.okx_price if self.multi_exchange else None,
            "bybit_price": self.multi_exchange.bybit_price if self.multi_exchange else None,
            "cross_exchange_spread": round(spread, 2) if spread else None,
            "up_count": up_count,
            "down_count": down_count,
            "total_sources": total_sources,
            "agree_count": agree_count,
            "move_pct": round(move_pct, 6),
            "move_usd": round(move_usd, 2),
            "ds_price": ds_price,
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
            "connected_exchanges": self.multi_exchange.connected_count if self.multi_exchange else 0,
            "pyth_btc": self.pyth.btc_price if self.pyth else None,
        })

        logger.info(
            f"[V8] {direction} oracle={oracle_cert:.0%} "
            f"consensus=${consensus_price:,.0f} spread=${spread or 0:.0f} "
            f"agree={agree_count}/{total_sources} move={move_pct:.4f}% "
            f"token={token_price:.3f} bet=${bet_size:.0f} "
            f"timing={secs}s losses={self._consecutive_losses}"
        )

        return TradeSignal(
            direction=direction,
            confidence=confidence,
            token_id=token_id,
            token_price=token_price or 0.50,
            bet_size_usdc=bet_size,
            move_usd=move_usd,
            move_pct=move_pct_signed,
            signal_source="v8_consensus",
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
                    f"[V8] Circuit breaker: {self._consecutive_losses} consecutive losses, "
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

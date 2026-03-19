"""
Strategy B: "Sniper" — Maximum confirmation, last-second entry, big bets.

Philosophy: Wait until the absolute last moment (8-3s) when outcome is
nearly certain. Require oracle certainty >85% AND Binance agrees AND
Data Streams agrees. When all three line up, bet big ($25).

Key difference from v5: only enters in final 8s, requires triple source
agreement, bigger bet size, no token price gate (willing to pay premium
for near-certainty).
"""

from typing import Optional, TYPE_CHECKING
from loguru import logger

from .market_manager import BtcMarket
from .price_feed import PriceUpdate
from .strategy import TradeSignal

if TYPE_CHECKING:
    from .oracle_reader import ChainlinkOracle
    from .data_streams import DataStreamsReader


class StrategySniper:

    ENTRY_WINDOW = 8        # Start looking at 8s
    MIN_ENTRY = 3           # Need 3s for fill
    BET_SIZE = 25.0         # Big bets — high conviction
    ORACLE_THRESHOLD = 0.85 # High but achievable
    MIN_BINANCE_MOVE = 15   # Even small Binance move counts if oracle is strong

    def __init__(self, config, data_streams: Optional["DataStreamsReader"] = None):
        self.config = config
        self.data_streams = data_streams

        self._window_slug: Optional[str] = None
        self._open_price: Optional[float] = None
        self._ticks: list[tuple[float, float]] = []
        self._fired: bool = False

    def on_price_update(self, update: PriceUpdate, market: Optional[BtcMarket]):
        if not market:
            return
        if market.slug != self._window_slug:
            self._window_slug = market.slug
            self._open_price = None
            self._ticks.clear()
            self._fired = False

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

        if not self._open_price or not self._ticks:
            return None

        # Ultra-late only: 8-3s
        if seconds_until_close > self.ENTRY_WINDOW or seconds_until_close < self.MIN_ENTRY:
            return None

        current_price = self._ticks[-1][1]
        move_usd = current_price - self._open_price

        # === SOURCE 1: Oracle — must be confident ===
        oracle_direction = None
        oracle_certainty = 0.0
        if oracle and oracle.available:
            ds_price = None
            if self.data_streams:
                ds_price = self.data_streams.get_settlement_price("btc/usd")
            oracle_direction, oracle_certainty = oracle.get_signal(
                seconds_until_close, binance_price=ds_price or current_price
            )

        if not oracle_direction or oracle_certainty < self.ORACLE_THRESHOLD:
            return None

        # === SOURCE 2: Binance must agree ===
        binance_direction = "Up" if move_usd > 0 else "Down"
        if abs(move_usd) < self.MIN_BINANCE_MOVE:
            return None  # Flat market
        if binance_direction != oracle_direction:
            return None  # Disagree

        # === SOURCE 3: Data Streams must agree (if available) ===
        ds_agrees = False
        if self.data_streams and self.data_streams.connected:
            ds_price = self.data_streams.get_settlement_price("btc/usd")
            if ds_price and oracle and oracle.open_price:
                ds_move = ds_price - oracle.open_price
                ds_direction = "Up" if ds_move > 0 else "Down"
                if ds_direction == oracle_direction and abs(ds_move) > 3:
                    ds_agrees = True
                elif ds_direction != oracle_direction:
                    return None  # DS disagrees — hard no
                # If DS move is tiny (<$3), neutral — don't require agreement
        else:
            # No DS available — allow without it but reduce bet size
            ds_agrees = False

        direction = oracle_direction

        token_id = market.up_token_id if direction == "Up" else market.down_token_id
        token_price = market.up_price if direction == "Up" else market.down_price
        if not token_id:
            return None

        self._fired = True

        # Scale bet: full size if DS confirms, 60% without
        bet_size = self.BET_SIZE if ds_agrees else round(self.BET_SIZE * 0.6, 2)
        move_pct = move_usd / self._open_price * 100
        confidence = min(0.95, oracle_certainty + (0.05 if ds_agrees else 0.0))

        logger.info(
            f"[SNIPER] {'TRIPLE' if ds_agrees else 'DOUBLE'} CONFIRMED {direction} | "
            f"oracle={oracle_certainty:.0%} binance=${move_usd:+.0f} "
            f"DS={'yes' if ds_agrees else 'no'} | "
            f"token={token_price:.3f} | {seconds_until_close:.1f}s left | "
            f"bet=${bet_size:.0f}"
        )

        return TradeSignal(
            direction=direction,
            confidence=confidence,
            token_id=token_id,
            token_price=token_price or 0.50,
            bet_size_usdc=bet_size,
            move_usd=move_usd,
            move_pct=move_pct,
            signal_source="sniper",
            snipe_timing=int(seconds_until_close),
        )

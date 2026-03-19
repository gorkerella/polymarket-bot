"""
Strategy A: "Early Bird" — Get in early before other bots.

Philosophy: At 45-30s before close, the oracle has enough data to show
direction but other bots haven't acted yet. Token price is still ~0.50.
Use oracle direction (not certainty lock) + Binance confirmation at a
LOWER threshold. Accept more risk for better entry price.

Key difference from v5: enters 45-30s (not 25-3s), lower Binance move
threshold ($40 not $75), uses oracle direction even below lock certainty.
"""

from typing import Optional, TYPE_CHECKING
from loguru import logger

from .market_manager import BtcMarket
from .price_feed import PriceUpdate
from .strategy import TradeSignal

if TYPE_CHECKING:
    from .oracle_reader import ChainlinkOracle
    from .data_streams import DataStreamsReader


class StrategyEarlyBird:

    ENTRY_EARLY = 45        # Enter at 45s before close
    ENTRY_LATE = 25         # Stop at 25s (after that, v5 takes over territory)
    MIN_MOVE_USD = 40       # Lower threshold — earlier = less move needed
    ORACLE_MIN_CERT = 0.70  # Lower than v5's 0.90 — we accept direction hints
    BET_SIZE = 12.0
    MAX_TOKEN_PRICE = 0.505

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
        oracle=None,
    ) -> Optional[TradeSignal]:

        if self._fired:
            return None

        if not self._open_price or len(self._ticks) < 10:
            return None

        # Early window: 45-25s before close
        if seconds_until_close > self.ENTRY_EARLY or seconds_until_close < self.ENTRY_LATE:
            return None

        current_price = self._ticks[-1][1]
        move_usd = current_price - self._open_price

        # Need some Binance move
        if abs(move_usd) < self.MIN_MOVE_USD:
            return None

        binance_dir = "Up" if move_usd > 0 else "Down"

        # Check oracle if available — must at least hint at same direction
        if oracle and oracle.available:
            ds_price = None
            if self.data_streams:
                ds_price = self.data_streams.get_settlement_price("btc/usd")
            oracle_dir, oracle_cert = oracle.get_signal(
                seconds_until_close, binance_price=ds_price or current_price
            )
            # Oracle must exist and agree with Binance
            if not oracle_dir:
                return None
            if oracle_dir != binance_dir:
                return None
            # Need at least basic oracle certainty
            if oracle_cert < self.ORACLE_MIN_CERT:
                return None

        direction = binance_dir

        # Token price check
        token_price = market.up_price if direction == "Up" else market.down_price
        if token_price and token_price > self.MAX_TOKEN_PRICE:
            return None

        token_id = market.up_token_id if direction == "Up" else market.down_token_id
        if not token_id:
            return None

        # Velocity check: is price still moving in our direction?
        if len(self._ticks) >= 20:
            recent_move = self._ticks[-1][1] - self._ticks[-10][1]
            if direction == "Up" and recent_move < 0:
                return None  # Price reversing
            if direction == "Down" and recent_move > 0:
                return None

        self._fired = True
        move_pct = move_usd / self._open_price * 100
        confidence = min(0.75, 0.60 + abs(move_usd) / 300)

        logger.info(
            f"[EARLY BIRD] {direction} | move=${move_usd:+.0f} | "
            f"token={token_price:.3f} | {seconds_until_close:.0f}s left"
        )

        return TradeSignal(
            direction=direction,
            confidence=confidence,
            token_id=token_id,
            token_price=token_price or 0.50,
            bet_size_usdc=self.BET_SIZE,
            move_usd=move_usd,
            move_pct=move_pct,
            signal_source="early_bird",
            snipe_timing=int(seconds_until_close),
        )

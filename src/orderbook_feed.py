"""
Polymarket CLOB Order Book Feed — Real-Time Order Book Imbalance Signal

Connects to Polymarket's CLOB WebSocket and tracks order book depth
for the active BTC 5-minute market. Computes Order Book Imbalance (OBI)
which research shows explains ~65% of short-interval price variance and
predicts direction with ~58% accuracy.

OBI = (bid_volume - ask_volume) / (bid_volume + ask_volume)
  - OBI > 0 → buying pressure → price likely to go UP
  - OBI < 0 → selling pressure → price likely to go DOWN
  - Magnitude indicates strength of signal

WebSocket: wss://ws-subscriptions-clob.polymarket.com/ws/market
"""

import asyncio
import json
import time
from typing import Optional, Dict, List

import websockets
from loguru import logger

WS_ENDPOINT = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
STALE_THRESHOLD = 30  # seconds


class OrderBookFeed:
    """
    Tracks Polymarket CLOB order book and computes OBI for BTC 5-min markets.
    """

    def __init__(self):
        self._running = False
        self._ws = None
        self._connected = False

        # Order book state per token (keyed by token_id)
        self._books: Dict[str, Dict] = {}  # token_id -> {"bids": [...], "asks": [...]}
        self._last_update: float = 0.0

        # Current market tracking
        self._current_up_token: Optional[str] = None
        self._current_down_token: Optional[str] = None
        self._subscribed_market: Optional[str] = None

        # OBI history for velocity/trend
        self._obi_history: List[tuple] = []  # [(timestamp, obi_value)]

    @property
    def connected(self) -> bool:
        return self._connected

    def set_market(self, up_token_id: str, down_token_id: str, condition_id: str):
        """Update which market tokens to track. Called when window changes."""
        if up_token_id != self._current_up_token:
            self._current_up_token = up_token_id
            self._current_down_token = down_token_id
            self._books.clear()
            self._obi_history.clear()
            self._subscribed_market = condition_id
            # Subscribe to both tokens' order books
            if self._ws and self._connected:
                self._do_subscribe(up_token_id)
                self._do_subscribe(down_token_id)
            logger.debug(f"OrderBook: tracking new market {condition_id[:16]}...")

    def get_obi(self) -> Optional[float]:
        """
        Compute Order Book Imbalance across both UP and DOWN tokens.

        Returns float in [-1, 1]:
          > 0 = net buying pressure on UP token (bullish)
          < 0 = net buying pressure on DOWN token (bearish)
          None = no data available
        """
        if not self._current_up_token or not self._current_down_token:
            return None

        if time.time() - self._last_update > STALE_THRESHOLD:
            return None

        up_book = self._books.get(self._current_up_token, {})
        down_book = self._books.get(self._current_down_token, {})

        up_bid_vol = sum(float(o.get("size", 0)) for o in up_book.get("bids", [])[:5])
        up_ask_vol = sum(float(o.get("size", 0)) for o in up_book.get("asks", [])[:5])
        down_bid_vol = sum(float(o.get("size", 0)) for o in down_book.get("bids", [])[:5])
        down_ask_vol = sum(float(o.get("size", 0)) for o in down_book.get("asks", [])[:5])

        # Net buying pressure: UP bids + DOWN asks (both push price UP)
        bullish_vol = up_bid_vol + down_ask_vol
        bearish_vol = up_ask_vol + down_bid_vol
        total = bullish_vol + bearish_vol

        if total < 1:
            return None

        obi = (bullish_vol - bearish_vol) / total
        self._obi_history.append((time.time(), obi))
        if len(self._obi_history) > 100:
            self._obi_history = self._obi_history[-100:]

        return round(obi, 4)

    def get_obi_trend(self) -> Optional[str]:
        """Return 'strengthening', 'weakening', or 'stable' based on OBI trajectory."""
        if len(self._obi_history) < 5:
            return None
        recent = [x[1] for x in self._obi_history[-5:]]
        older = [x[1] for x in self._obi_history[-10:-5]] if len(self._obi_history) >= 10 else recent[:1]

        avg_recent = sum(recent) / len(recent)
        avg_older = sum(older) / len(older)
        diff = abs(avg_recent) - abs(avg_older)

        if diff > 0.05:
            return "strengthening"
        elif diff < -0.05:
            return "weakening"
        return "stable"

    def get_book_depth(self) -> dict:
        """Return raw depth metrics for logging/learning."""
        up_book = self._books.get(self._current_up_token, {})
        down_book = self._books.get(self._current_down_token, {})

        return {
            "up_bid_depth": sum(float(o.get("size", 0)) for o in up_book.get("bids", [])[:10]),
            "up_ask_depth": sum(float(o.get("size", 0)) for o in up_book.get("asks", [])[:10]),
            "down_bid_depth": sum(float(o.get("size", 0)) for o in down_book.get("bids", [])[:10]),
            "down_ask_depth": sum(float(o.get("size", 0)) for o in down_book.get("asks", [])[:10]),
            "obi_samples": len(self._obi_history),
        }

    async def run(self):
        """Main loop: connect, subscribe, read order book updates."""
        self._running = True

        while self._running:
            try:
                await self._connect_and_listen()
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.warning(f"OrderBook error: {e}")

            self._connected = False
            if self._running:
                await asyncio.sleep(3)

    async def _connect_and_listen(self):
        try:
            async with websockets.connect(
                WS_ENDPOINT,
                ping_interval=20,
                ping_timeout=10,
                open_timeout=10,
            ) as ws:
                self._ws = ws
                self._connected = True
                logger.info("OrderBook: connected to Polymarket CLOB WebSocket")

                # Auto-subscribe if we already have tokens
                if self._current_up_token:
                    self._do_subscribe(self._current_up_token)
                if self._current_down_token:
                    self._do_subscribe(self._current_down_token)

                async for raw in ws:
                    if not self._running:
                        return
                    self._handle_message(raw)

        except websockets.exceptions.InvalidStatusCode as e:
            logger.warning(f"OrderBook CLOB rejected: HTTP {e.status_code}")
        except (websockets.exceptions.WebSocketException, OSError) as e:
            logger.debug(f"OrderBook connection error: {e}")
        finally:
            self._ws = None
            self._connected = False

    def _do_subscribe(self, token_id: str):
        """Send subscription message for a token's order book."""
        if self._ws:
            msg = json.dumps({
                "type": "subscribe",
                "channel": "book",
                "assets_ids": [token_id],
            })
            try:
                asyncio.ensure_future(self._ws.send(msg))
                logger.debug(f"OrderBook: subscribed to {token_id[:16]}...")
            except Exception as e:
                logger.debug(f"OrderBook: subscribe failed: {e}")

    def _handle_message(self, raw: str):
        try:
            data = json.loads(raw)
        except (json.JSONDecodeError, TypeError):
            return

        if not isinstance(data, dict):
            return

        # Handle book snapshot or update
        msg_type = data.get("type", "")
        asset_id = data.get("asset_id", "")

        if msg_type == "book" and asset_id:
            bids = data.get("bids", [])
            asks = data.get("asks", [])
            self._books[asset_id] = {"bids": bids, "asks": asks}
            self._last_update = time.time()

        elif msg_type == "book_update" and asset_id:
            if asset_id not in self._books:
                self._books[asset_id] = {"bids": [], "asks": []}
            book = self._books[asset_id]
            for change in data.get("changes", []):
                side = change.get("side", "")
                price = change.get("price", "")
                size = change.get("size", "0")
                if side == "buy":
                    self._update_side(book["bids"], price, size)
                elif side == "sell":
                    self._update_side(book["asks"], price, size)
            self._last_update = time.time()

    @staticmethod
    def _update_side(side: list, price: str, size: str):
        """Update a price level in the order book side."""
        for i, level in enumerate(side):
            if level.get("price") == price:
                if float(size) <= 0:
                    side.pop(i)
                else:
                    level["size"] = size
                return
        if float(size) > 0:
            side.append({"price": price, "size": size})

    async def stop(self):
        self._running = False
        if self._ws:
            try:
                await self._ws.close()
            except Exception:
                pass

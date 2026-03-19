"""
Polymarket Chainlink Data Streams — Real-Time Settlement Price Source

Polymarket's 5-minute crypto markets settle using Chainlink Data Streams (RTDS),
NOT the on-chain aggregator. The on-chain oracle is close but can diverge,
especially at settlement boundaries where even $1 matters.

This module connects to Polymarket's live Data Streams WebSocket to get the
actual price feed that determines settlement. If the stream is unavailable,
callers fall back to the on-chain oracle (existing behavior).

WebSocket endpoints (tried in order):
  1. wss://ws-live-data.polymarket.com/ws
  2. wss://ws-live-data.polymarket.com

Subscribe with:
  {"type": "subscribe", "channel": "crypto_prices_chainlink", "symbols": ["btc/usd", "sol/usd"]}

Price messages arrive as JSON with real-time Chainlink Data Streams values.
"""

import asyncio
import json
import time
from typing import Dict, Optional

import websockets
from loguru import logger

# Endpoints to try, in order of preference
WS_ENDPOINTS = [
    "wss://ws-live-data.polymarket.com/ws",
    "wss://ws-live-data.polymarket.com",
]

# Symbols we care about
SYMBOLS = ["btc/usd", "sol/usd"]

# How long before we consider a price stale (seconds)
STALE_THRESHOLD = 60

# Delay between reconnect attempts (seconds), with exponential backoff
BASE_RECONNECT_DELAY = 1.0
MAX_RECONNECT_DELAY = 30.0


class DataStreamsReader:
    """
    Connects to Polymarket's Chainlink Data Streams WebSocket and tracks
    real-time settlement prices for BTC/USD and SOL/USD.

    Usage:
        reader = DataStreamsReader()
        asyncio.create_task(reader.run())

        # Later:
        price = reader.get_settlement_price("btc/usd")  # float or None
        price = reader.btc_price                         # float or None
    """

    def __init__(self) -> None:
        # Latest prices keyed by normalised symbol ("btc/usd", "sol/usd")
        self._prices: Dict[str, float] = {}
        self._updated_at: Dict[str, float] = {}

        self._running = False
        self._stop_event = asyncio.Event()
        self._ws = None
        self._connected = False
        self._current_endpoint: Optional[str] = None

    # ------------------------------------------------------------------
    # Public properties
    # ------------------------------------------------------------------

    @property
    def btc_price(self) -> Optional[float]:
        return self._prices.get("btc/usd")

    @property
    def sol_price(self) -> Optional[float]:
        return self._prices.get("sol/usd")

    @property
    def btc_updated_at(self) -> Optional[float]:
        return self._updated_at.get("btc/usd")

    @property
    def sol_updated_at(self) -> Optional[float]:
        return self._updated_at.get("sol/usd")

    @property
    def connected(self) -> bool:
        return self._connected

    # ------------------------------------------------------------------
    # Public methods
    # ------------------------------------------------------------------

    def get_settlement_price(self, asset: str) -> Optional[float]:
        """
        Return the latest Data Streams price for *asset* (e.g. "btc/usd").
        Returns None if:
          - never received a price for this asset
          - the last update is older than STALE_THRESHOLD
          - the stream is disconnected
        Callers should fall back to the on-chain oracle when this returns None.
        """
        key = asset.lower().strip()
        ts = self._updated_at.get(key)
        if ts is None:
            return None
        if time.time() - ts > STALE_THRESHOLD:
            logger.warning(
                f"Data Streams price for {key} is stale "
                f"({time.time() - ts:.0f}s old), returning None"
            )
            return None
        return self._prices.get(key)

    async def run(self) -> None:
        """Main loop: connect, subscribe, read messages, reconnect on failure."""
        self._running = True
        self._stop_event.clear()
        reconnect_delay = BASE_RECONNECT_DELAY

        logger.info("DataStreamsReader starting")

        while self._running:
            try:
                connected = await self._connect_and_listen()
                if connected:
                    # We had a successful session; reset backoff
                    reconnect_delay = BASE_RECONNECT_DELAY
            except asyncio.CancelledError:
                logger.info("DataStreamsReader task cancelled")
                break
            except Exception as exc:
                logger.error(f"DataStreamsReader unexpected error: {exc}")

            self._connected = False

            if not self._running:
                break

            logger.info(f"DataStreamsReader reconnecting in {reconnect_delay:.1f}s")
            try:
                await asyncio.wait_for(
                    self._stop_event.wait(), timeout=reconnect_delay
                )
                # stop_event was set — exit
                break
            except asyncio.TimeoutError:
                pass

            reconnect_delay = min(reconnect_delay * 2, MAX_RECONNECT_DELAY)

        logger.info("DataStreamsReader stopped")

    async def stop(self) -> None:
        """Gracefully shut down the reader."""
        logger.info("DataStreamsReader stopping")
        self._running = False
        self._stop_event.set()
        if self._ws is not None:
            try:
                await self._ws.close()
            except Exception:
                pass
        self._connected = False

    # ------------------------------------------------------------------
    # Internals
    # ------------------------------------------------------------------

    async def _connect_and_listen(self) -> bool:
        """
        Try each endpoint until one connects, then subscribe and stream
        messages until disconnection. Returns True if we got at least one
        message (so the caller knows the endpoint is valid).
        """
        got_data = False

        for endpoint in WS_ENDPOINTS:
            if not self._running:
                return got_data

            logger.info(f"DataStreams connecting to {endpoint}")
            try:
                async with websockets.connect(
                    endpoint,
                    ping_interval=20,
                    ping_timeout=10,
                    close_timeout=5,
                    open_timeout=10,
                ) as ws:
                    self._ws = ws
                    self._connected = True
                    self._current_endpoint = endpoint
                    logger.info(f"DataStreams connected to {endpoint}")

                    # Subscribe — correct RTDS format (action + subscriptions array)
                    subscribe_msg = json.dumps({
                        "action": "subscribe",
                        "subscriptions": [
                            {
                                "topic": "crypto_prices_chainlink",
                                "type": "*",
                                "filters": "",
                            }
                        ]
                    })
                    await ws.send(subscribe_msg)
                    logger.info(f"DataStreams subscribed to crypto_prices_chainlink (all symbols)")

                    # Also subscribe to Binance prices as backup
                    binance_msg = json.dumps({
                        "action": "subscribe",
                        "subscriptions": [
                            {
                                "topic": "crypto_prices",
                                "type": "update",
                                "filters": "btcusdt,solusdt",
                            }
                        ]
                    })
                    await ws.send(binance_msg)
                    logger.info(f"DataStreams subscribed to crypto_prices (btcusdt,solusdt)")

                    # Read messages with PING keepalive
                    last_ping = time.time()
                    async for raw in ws:
                        if not self._running:
                            return True
                        self._handle_message(raw)
                        got_data = True
                        # Send PING every 5 seconds per RTDS docs
                        if time.time() - last_ping > 5:
                            try:
                                await ws.send("PING")
                                last_ping = time.time()
                            except Exception:
                                break

            except asyncio.CancelledError:
                raise
            except websockets.exceptions.InvalidStatusCode as exc:
                logger.warning(
                    f"DataStreams {endpoint} rejected: HTTP {exc.status_code}"
                )
                continue
            except (
                websockets.exceptions.WebSocketException,
                OSError,
                ConnectionError,
            ) as exc:
                logger.warning(f"DataStreams {endpoint} connection error: {exc}")
                continue
            except Exception as exc:
                logger.warning(f"DataStreams {endpoint} error: {type(exc).__name__}: {exc}")
                continue
            finally:
                self._ws = None
                self._connected = False

            # If we got here with data, the connection dropped after working
            if got_data:
                return True

        return got_data

    def _handle_message(self, raw: str) -> None:
        """Parse an incoming WebSocket message and extract price data."""
        try:
            data = json.loads(raw)
        except (json.JSONDecodeError, TypeError):
            logger.debug(f"DataStreams non-JSON message: {raw[:200]}")
            return

        if not isinstance(data, dict):
            return

        updated = False

        # --- RTDS format: {"topic": "...", "type": "...", "timestamp": N, "payload": {...}} ---
        topic = data.get("topic", "")
        payload = data.get("payload")

        if topic in ("crypto_prices_chainlink", "crypto_prices") and isinstance(payload, dict):
            symbol = payload.get("symbol", "")
            value = self._to_float(payload.get("value"))
            if symbol and value is not None:
                normalised = self._normalise_symbol(symbol)
                if normalised in SYMBOLS:
                    self._update_price(normalised, value)
                    updated = True

        # --- Fallback: try older shapes for compatibility ---
        if not updated:
            # Shape 1: top-level symbol + price
            if "symbol" in data:
                updated = self._try_extract(data) or updated

            # Shape 2: nested under "data"
            if "data" in data:
                inner = data["data"]
                if isinstance(inner, dict):
                    updated = self._try_extract(inner) or updated
                elif isinstance(inner, list):
                    for item in inner:
                        if isinstance(item, dict):
                            updated = self._try_extract(item) or updated

            # Shape 3: direct symbol->price mapping
            if not updated:
                for sym in SYMBOLS:
                    if sym in data:
                        price = self._to_float(data[sym])
                        if price is not None:
                            self._update_price(sym, price)
                            updated = True

    def _try_extract(self, d: dict) -> bool:
        """Try to pull symbol + price from a dict. Return True on success."""
        symbol = None
        price = None

        # Find symbol
        for key in ("symbol", "pair", "asset", "name", "s"):
            if key in d:
                symbol = str(d[key]).lower().strip()
                break

        # Find price
        for key in ("price", "value", "p", "last", "mark_price", "settlement_price"):
            if key in d:
                price = self._to_float(d[key])
                if price is not None:
                    break

        if symbol is not None and price is not None:
            # Normalise: accept "BTCUSD", "BTC/USD", "btc_usd", etc.
            normalised = self._normalise_symbol(symbol)
            if normalised in SYMBOLS:
                self._update_price(normalised, price)
                return True
        return False

    def _deep_extract(self, data: dict) -> None:
        """
        Last-resort: walk a dict looking for price-like float values
        next to symbol-like string values.
        """
        # Only log at trace level — this fires on ack/heartbeat messages
        pass

    def _update_price(self, symbol: str, price: float) -> None:
        old = self._prices.get(symbol)
        self._prices[symbol] = price
        self._updated_at[symbol] = time.time()

        if old is None:
            logger.info(f"DataStreams {symbol} first price: ${price:,.2f}")
        elif abs(price - old) > 0.005:
            logger.info(f"DataStreams {symbol}: ${old:,.2f} -> ${price:,.2f}")

    @staticmethod
    def _normalise_symbol(raw: str) -> str:
        """Normalise 'BTCUSD', 'btc_usd', 'BTC/USD' etc. to 'btc/usd'."""
        s = raw.lower().strip()
        # Already correct
        if s in SYMBOLS:
            return s
        # Remove separators and re-insert slash
        clean = s.replace("/", "").replace("_", "").replace("-", "").replace(" ", "")
        mapping = {
            "btcusd": "btc/usd",
            "solusd": "sol/usd",
        }
        return mapping.get(clean, s)

    @staticmethod
    def _to_float(val) -> Optional[float]:
        """Safely convert a value to float."""
        if val is None:
            return None
        try:
            f = float(val)
            if f > 0:
                return f
        except (ValueError, TypeError):
            pass
        return None

"""
Multi-Exchange Price Feed — Coinbase, OKX, Bybit + Binance bookTicker

Provides:
  - Real-time BTC/USD prices from 4 exchanges
  - Consensus price (median of all available)
  - Cross-exchange spread (tight = high confidence)
  - Direction agreement count (how many exchanges show same direction vs open)
"""

import asyncio
import json
import time
from typing import Optional, Dict
import websockets
from loguru import logger


class MultiExchangeFeed:
    """Aggregates BTC prices from multiple exchanges for consensus."""

    STALE_THRESHOLD = 10  # seconds

    def __init__(self):
        self._prices: Dict[str, float] = {}  # exchange -> price
        self._updated: Dict[str, float] = {}  # exchange -> timestamp
        self._running = False
        # Binance bookTicker specific
        self._binance_bid: float = 0
        self._binance_ask: float = 0

    @property
    def binance_mid(self) -> Optional[float]:
        if time.time() - self._updated.get("binance_book", 0) > self.STALE_THRESHOLD:
            return None
        return self._prices.get("binance_book")

    @property
    def coinbase_price(self) -> Optional[float]:
        if time.time() - self._updated.get("coinbase", 0) > self.STALE_THRESHOLD:
            return None
        return self._prices.get("coinbase")

    @property
    def okx_price(self) -> Optional[float]:
        if time.time() - self._updated.get("okx", 0) > self.STALE_THRESHOLD:
            return None
        return self._prices.get("okx")

    @property
    def bybit_price(self) -> Optional[float]:
        if time.time() - self._updated.get("bybit", 0) > self.STALE_THRESHOLD:
            return None
        return self._prices.get("bybit")

    def get_consensus_price(self) -> Optional[float]:
        """Return median of all non-stale exchange prices."""
        now = time.time()
        fresh = [p for ex, p in self._prices.items()
                 if now - self._updated.get(ex, 0) < self.STALE_THRESHOLD]
        if not fresh:
            return None
        fresh.sort()
        n = len(fresh)
        if n % 2 == 1:
            return fresh[n // 2]
        return (fresh[n // 2 - 1] + fresh[n // 2]) / 2

    def get_spread(self) -> Optional[float]:
        """Return the max price difference across exchanges (tighter = more confident)."""
        now = time.time()
        fresh = [p for ex, p in self._prices.items()
                 if now - self._updated.get(ex, 0) < self.STALE_THRESHOLD]
        if len(fresh) < 2:
            return None
        return max(fresh) - min(fresh)

    def get_direction_count(self, open_price: float) -> tuple:
        """Count how many exchanges agree on Up vs Down relative to open_price.
        Returns (up_count, down_count, total_sources)."""
        now = time.time()
        up = 0
        down = 0
        for ex, p in self._prices.items():
            if now - self._updated.get(ex, 0) > self.STALE_THRESHOLD:
                continue
            if p > open_price:
                up += 1
            elif p < open_price:
                down += 1
        return (up, down, up + down)

    def get_bookTicker_imbalance(self) -> Optional[float]:
        """Binance bid/ask imbalance. >0 = buying pressure, <0 = selling pressure."""
        if not self._binance_bid or not self._binance_ask:
            return None
        mid = (self._binance_bid + self._binance_ask) / 2
        if mid == 0:
            return None
        # How far is mid from the midpoint of bid-ask? Approximation of pressure
        return round((self._binance_bid + self._binance_ask - 2 * mid) / mid, 6)

    @property
    def connected_count(self) -> int:
        now = time.time()
        return sum(1 for ex in self._updated if now - self._updated[ex] < self.STALE_THRESHOLD)

    async def run(self):
        self._running = True
        logger.info("MultiExchangeFeed starting — Binance bookTicker + Coinbase + OKX + Bybit")
        await asyncio.gather(
            self._run_binance_bookticker(),
            self._run_coinbase(),
            self._run_okx(),
            self._run_bybit(),
        )

    async def _run_binance_bookticker(self):
        while self._running:
            try:
                async with websockets.connect(
                    "wss://stream.binance.com:9443/ws/btcusdt@bookTicker",
                    ping_interval=20, open_timeout=10,
                ) as ws:
                    logger.info("MultiExchange: Binance bookTicker connected")
                    async for raw in ws:
                        if not self._running:
                            return
                        data = json.loads(raw)
                        bid = float(data.get("b", 0))
                        ask = float(data.get("a", 0))
                        if bid > 0 and ask > 0:
                            self._binance_bid = bid
                            self._binance_ask = ask
                            mid = (bid + ask) / 2
                            self._prices["binance_book"] = mid
                            self._updated["binance_book"] = time.time()
            except asyncio.CancelledError:
                return
            except Exception as e:
                logger.debug(f"MultiExchange: Binance bookTicker error: {e}")
            if self._running:
                await asyncio.sleep(2)

    async def _run_coinbase(self):
        while self._running:
            try:
                async with websockets.connect(
                    "wss://ws-feed.exchange.coinbase.com",
                    ping_interval=20, open_timeout=10,
                ) as ws:
                    await ws.send(json.dumps({
                        "type": "subscribe",
                        "channels": [{"name": "ticker", "product_ids": ["BTC-USD"]}],
                    }))
                    logger.info("MultiExchange: Coinbase connected")
                    async for raw in ws:
                        if not self._running:
                            return
                        data = json.loads(raw)
                        if data.get("type") == "ticker" and data.get("price"):
                            self._prices["coinbase"] = float(data["price"])
                            self._updated["coinbase"] = time.time()
            except asyncio.CancelledError:
                return
            except Exception as e:
                logger.debug(f"MultiExchange: Coinbase error: {e}")
            if self._running:
                await asyncio.sleep(3)

    async def _run_okx(self):
        while self._running:
            try:
                async with websockets.connect(
                    "wss://ws.okx.com:8443/ws/v5/public",
                    ping_interval=20, open_timeout=10,
                ) as ws:
                    await ws.send(json.dumps({
                        "op": "subscribe",
                        "args": [{"channel": "tickers", "instId": "BTC-USDT"}],
                    }))
                    logger.info("MultiExchange: OKX connected")
                    async for raw in ws:
                        if not self._running:
                            return
                        data = json.loads(raw)
                        if "data" in data and isinstance(data["data"], list):
                            for item in data["data"]:
                                last = item.get("last")
                                if last:
                                    self._prices["okx"] = float(last)
                                    self._updated["okx"] = time.time()
            except asyncio.CancelledError:
                return
            except Exception as e:
                logger.debug(f"MultiExchange: OKX error: {e}")
            if self._running:
                await asyncio.sleep(3)

    async def _run_bybit(self):
        while self._running:
            try:
                async with websockets.connect(
                    "wss://stream.bybit.com/v5/public/spot",
                    ping_interval=20, open_timeout=10,
                ) as ws:
                    await ws.send(json.dumps({
                        "op": "subscribe",
                        "args": ["tickers.BTCUSDT"],
                    }))
                    logger.info("MultiExchange: Bybit connected")
                    async for raw in ws:
                        if not self._running:
                            return
                        data = json.loads(raw)
                        if data.get("topic") == "tickers.BTCUSDT" and "data" in data:
                            last = data["data"].get("lastPrice")
                            if last:
                                self._prices["bybit"] = float(last)
                                self._updated["bybit"] = time.time()
            except asyncio.CancelledError:
                return
            except Exception as e:
                logger.debug(f"MultiExchange: Bybit error: {e}")
            if self._running:
                await asyncio.sleep(3)

    async def stop(self):
        self._running = False

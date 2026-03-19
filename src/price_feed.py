import asyncio
import json
import time
from dataclasses import dataclass
from typing import Callable, Optional

import websockets
from loguru import logger


@dataclass
class PriceUpdate:
    price: float
    timestamp: float  # Unix seconds


class BinancePriceFeed:
    """
    Real-time BTC/USDT price from Binance aggregate trade stream.
    Updates arrive every ~100ms - far faster than any oracle.
    """

    WS_URI = "wss://stream.binance.com:9443/ws/btcusdt@aggTrade"

    def __init__(self):
        self.current_price: Optional[float] = None
        self._callbacks: list[Callable] = []
        self._running = False

    def add_callback(self, cb: Callable):
        self._callbacks.append(cb)

    async def run(self):
        self._running = True
        while self._running:
            try:
                async with websockets.connect(self.WS_URI, ping_interval=20) as ws:
                    logger.info("Connected to Binance BTC/USDT stream")
                    async for raw in ws:
                        data = json.loads(raw)
                        price = float(data["p"])
                        ts = data["T"] / 1000.0  # ms -> seconds
                        self.current_price = price
                        update = PriceUpdate(price=price, timestamp=ts)
                        if self._callbacks:
                            results = await asyncio.gather(
                                *[cb(update) for cb in self._callbacks],
                                return_exceptions=True,
                            )
                            for i, r in enumerate(results):
                                if isinstance(r, Exception):
                                    logger.error(f"BTC callback error: {r}")
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.warning(f"Binance WS error: {e} — reconnecting in 2s")
                await asyncio.sleep(2)

    def stop(self):
        self._running = False

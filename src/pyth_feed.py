"""
Pyth Network Price Feed — Independent Oracle Source (SSE Streaming)

Pyth gets data directly from market makers (Jane Street, Flow Traders, CBOE)
rather than aggregating on-chain like Chainlink. This gives us an independent
price source for cross-validation.

Uses Pyth's Hermes SSE streaming API for real-time price updates (no auth required).
BTC/USD price feed ID: 0xe62df6c8b4a85fe1a67db44dc12de5db330f7ac66b72dc658afedf0f4a415b43
SOL/USD price feed ID: 0xef0d8b6fda2ceba41da15d4095d1da392a0d2f8ed0c6c7bc0f4cfac8c280b56d
"""

import asyncio
import json
import time
from typing import Optional

import aiohttp
from loguru import logger

# Pyth Hermes endpoints (public, no auth)
HERMES_ENDPOINTS = [
    "https://hermes.pyth.network",
    "https://hermes-beta.pyth.network",
]

# Pyth price feed IDs
BTC_USD_FEED = "0xe62df6c8b4a85fe1a67db44dc12de5db330f7ac66b72dc658afedf0f4a415b43"
SOL_USD_FEED = "0xef0d8b6fda2ceba41da15d4095d1da392a0d2f8ed0c6c7bc0f4cfac8c280b56d"

STALE_THRESHOLD = 15  # seconds before price considered stale


class PythFeed:
    """
    Streams Pyth Network's Hermes SSE API for BTC/USD and SOL/USD prices.
    Provides an independent oracle source for cross-validation.
    """

    def __init__(self):
        self._btc_price: Optional[float] = None
        self._sol_price: Optional[float] = None
        self._btc_updated: float = 0.0
        self._sol_updated: float = 0.0
        self._btc_conf: Optional[float] = None  # confidence interval
        self._sol_conf: Optional[float] = None
        self._running = False
        self._session: Optional[aiohttp.ClientSession] = None
        self._endpoint_idx: int = 0

    @property
    def btc_price(self) -> Optional[float]:
        if time.time() - self._btc_updated > STALE_THRESHOLD:
            return None
        return self._btc_price

    @property
    def sol_price(self) -> Optional[float]:
        if time.time() - self._sol_updated > STALE_THRESHOLD:
            return None
        return self._sol_price

    @property
    def btc_confidence(self) -> Optional[float]:
        """Pyth's confidence interval — tighter = more reliable price."""
        return self._btc_conf

    @property
    def sol_confidence(self) -> Optional[float]:
        return self._sol_conf

    @property
    def connected(self) -> bool:
        return (time.time() - self._btc_updated) < STALE_THRESHOLD

    def get_btc_direction(self, open_price: float) -> Optional[tuple]:
        """
        Compare Pyth BTC price to window open price.
        Returns (direction: str, magnitude: float) or None.
        """
        if not self.btc_price or not open_price:
            return None
        move = self.btc_price - open_price
        if abs(move) < 1:
            return None
        direction = "Up" if move > 0 else "Down"
        return (direction, abs(move))

    def _get_endpoint(self) -> str:
        return HERMES_ENDPOINTS[self._endpoint_idx % len(HERMES_ENDPOINTS)]

    def _switch_endpoint(self):
        self._endpoint_idx += 1

    def _parse_event_data(self, data: dict):
        """Parse a Pyth SSE event and extract price data."""
        parsed = data.get("parsed", [])
        for entry in parsed:
            feed_id = entry.get("id", "")
            price_data = entry.get("price", {})

            price_raw = price_data.get("price")
            expo = price_data.get("expo", 0)
            conf_raw = price_data.get("conf")

            if price_raw is None:
                continue

            price = int(price_raw) * (10 ** int(expo))
            conf = int(conf_raw) * (10 ** int(expo)) if conf_raw else None

            if feed_id == BTC_USD_FEED.replace("0x", ""):
                self._btc_price = price
                self._btc_conf = conf
                self._btc_updated = time.time()
            elif feed_id == SOL_USD_FEED.replace("0x", ""):
                self._sol_price = price
                self._sol_conf = conf
                self._sol_updated = time.time()

    async def run(self):
        self._running = True
        self._session = aiohttp.ClientSession(
            headers={"User-Agent": "polymarket-bot/1.0"},
            timeout=aiohttp.ClientTimeout(total=None, sock_read=30),
        )

        logger.info("PythFeed starting — SSE streaming from Hermes API")

        while self._running:
            try:
                await self._stream_sse()
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.debug(f"PythFeed SSE error: {e}")
                self._switch_endpoint()

            if self._running:
                await asyncio.sleep(2)

        if self._session:
            await self._session.close()
        logger.info("PythFeed stopped")

    async def _stream_sse(self):
        """Connect to Pyth Hermes SSE endpoint and process events."""
        endpoint = self._get_endpoint()
        btc_id = BTC_USD_FEED.replace("0x", "")
        sol_id = SOL_USD_FEED.replace("0x", "")
        url = f"{endpoint}/v2/updates/price/stream?ids[]={btc_id}&ids[]={sol_id}&parsed=true"

        async with self._session.get(url) as resp:
            if resp.status != 200:
                logger.debug(f"PythFeed SSE: HTTP {resp.status} from {endpoint}")
                self._switch_endpoint()
                return

            logger.info(f"PythFeed: SSE connected to {endpoint}")

            buffer = ""
            async for chunk in resp.content:
                if not self._running:
                    return

                buffer += chunk.decode("utf-8", errors="replace")

                # SSE sends events as lines starting with "data: "
                while "\n" in buffer:
                    line, buffer = buffer.split("\n", 1)
                    line = line.strip()

                    if not line:
                        continue

                    if line.startswith("data:"):
                        json_str = line[5:].strip()
                        if not json_str:
                            continue
                        try:
                            data = json.loads(json_str)
                            self._parse_event_data(data)
                        except (json.JSONDecodeError, ValueError):
                            continue

    async def stop(self):
        self._running = False
        if self._session:
            await self._session.close()

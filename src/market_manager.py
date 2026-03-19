import asyncio
import math
import time
from dataclasses import dataclass, field
from typing import Optional

import aiohttp
from loguru import logger

GAMMA_API = "https://gamma-api.polymarket.com"


@dataclass
class BtcMarket:
    market_id: str
    slug: str
    condition_id: str
    up_token_id: str
    down_token_id: str
    window_start: float   # Unix timestamp
    window_end: float     # Unix timestamp
    up_price: float = 0.5
    down_price: float = 0.5
    opening_btc_price: Optional[float] = None  # Set by strategy when window opens


class MarketManager:
    """
    Tracks the currently active BTC 5-minute market window.

    Slug pattern:  btc-updown-5m-{unix_end_timestamp}
    The end timestamp IS the window close time.
    The open time is exactly 5 minutes (300s) before that.
    """

    REFRESH_INTERVAL = 8  # seconds

    def __init__(self):
        self.current_market: Optional[BtcMarket] = None
        self._session: Optional[aiohttp.ClientSession] = None
        self._bet_placed_for: set[str] = set()  # slugs we already bet on

        # Token price velocity tracking
        self._price_history: list[dict] = []  # [{ts, up, down}]

    async def start(self):
        self._session = aiohttp.ClientSession(
            headers={"User-Agent": "Mozilla/5.0"}
        )
        await self._refresh()

    async def stop(self):
        if self._session:
            await self._session.close()

    async def run(self):
        await self.start()
        while True:
            await asyncio.sleep(self.REFRESH_INTERVAL)
            await self._refresh()

    async def _refresh(self):
        """
        BTC 5-min windows always fall on exact 5-minute Unix boundaries
        (multiples of 300s). We compute the slug directly from the clock
        rather than searching — this is instant and never fails.
        """
        try:
            now = time.time()
            # The current window's end time is the next 5-min boundary
            window_end = math.ceil(now / 300) * 300
            window_start = window_end - 300
            slug = f"btc-updown-5m-{int(window_end)}"

            # Already tracking this window — just update prices
            if self.current_market and self.current_market.slug == slug:
                await self._update_prices(slug)
                return

            # Fetch the market by exact slug
            async with self._session.get(
                f"{GAMMA_API}/markets", params={"slug": slug}
            ) as resp:
                resp.raise_for_status()
                data = await resp.json()

            markets = data if isinstance(data, list) else data.get("markets", [data])
            raw = next((m for m in markets if m.get("slug") == slug), None)

            if raw:
                self.current_market = self._parse(raw, window_start, window_end)
                self._price_history.clear()  # new window, reset
                self._record_price()
                logger.info(
                    f"Window: {slug} | closes in {window_end - now:.0f}s | "
                    f"Up={self.current_market.up_price:.3f} Down={self.current_market.down_price:.3f}"
                )
            else:
                logger.warning(f"Market not found yet: {slug} — will retry")

        except Exception as e:
            logger.error(f"Market refresh failed: {e}")

    async def _update_prices(self, slug: str):
        """Refresh just the live Up/Down prices for the current window."""
        try:
            async with self._session.get(
                f"{GAMMA_API}/markets", params={"slug": slug}
            ) as resp:
                resp.raise_for_status()
                data = await resp.json()
            markets = data if isinstance(data, list) else data.get("markets", [data])
            raw = next((m for m in markets if m.get("slug") == slug), None)
            if raw and self.current_market:
                prices_raw = self._parse_field(raw.get("outcomePrices"), ["0.5", "0.5"])
                outcomes   = self._parse_field(raw.get("outcomes"), ["Up", "Down"])
                prices     = [float(p) for p in prices_raw]
                up_idx     = outcomes.index("Up") if "Up" in outcomes else 0
                self.current_market.up_price   = prices[up_idx]
                self.current_market.down_price = prices[1 - up_idx]
                self._record_price()
        except Exception as e:
            logger.debug(f"Price update failed for {slug}: {e}")

    def _record_price(self):
        if self.current_market:
            self._price_history.append({
                "ts": time.time(),
                "up": self.current_market.up_price,
                "down": self.current_market.down_price,
            })
            if len(self._price_history) > 40:
                self._price_history = self._price_history[-40:]

    def get_token_velocity(self) -> dict:
        """How fast are Up/Down token prices moving? Detects if others are already trading.

        Returns:
          - up_velocity: change in Up price per second (last 30s)
          - down_velocity: change in Down price per second
          - moved_from_50: how far Up has moved from 0.50 (starting point)
          - others_acting: True if token prices shifted significantly (>2 cents)
        """
        if len(self._price_history) < 2 or not self.current_market:
            return {"up_velocity": 0.0, "down_velocity": 0.0,
                    "moved_from_50": 0.0, "others_acting": False}

        now = time.time()
        recent = [p for p in self._price_history if now - p["ts"] < 30]
        if len(recent) < 2:
            recent = self._price_history[-2:]

        dt = recent[-1]["ts"] - recent[0]["ts"]
        if dt < 1:
            dt = 1

        up_vel = (recent[-1]["up"] - recent[0]["up"]) / dt
        dn_vel = (recent[-1]["down"] - recent[0]["down"]) / dt
        moved = abs(self.current_market.up_price - 0.50)

        return {
            "up_velocity": round(up_vel, 6),
            "down_velocity": round(dn_vel, 6),
            "moved_from_50": round(moved, 4),
            "others_acting": moved > 0.02,
        }

    @staticmethod
    def _parse_field(value, default):
        """Fields like clobTokenIds come back as JSON strings — parse them."""
        import json as _json
        if isinstance(value, str):
            try:
                return _json.loads(value)
            except Exception:
                pass
        return value if value is not None else default

    def _parse(self, data: dict, start_ts: float, end_ts: float) -> BtcMarket:
        tokens     = self._parse_field(data.get("clobTokenIds"), [])
        outcomes   = self._parse_field(data.get("outcomes"),     ["Up", "Down"])
        prices_raw = self._parse_field(data.get("outcomePrices"),["0.5", "0.5"])
        prices = [float(p) for p in prices_raw]

        up_idx = outcomes.index("Up") if "Up" in outcomes else 0
        dn_idx = 1 - up_idx

        return BtcMarket(
            market_id=str(data["id"]),
            slug=data["slug"],
            condition_id=data.get("conditionId", ""),
            up_token_id=tokens[up_idx] if len(tokens) > up_idx else "",
            down_token_id=tokens[dn_idx] if len(tokens) > dn_idx else "",
            window_start=start_ts,
            window_end=end_ts,
            up_price=prices[up_idx] if len(prices) > up_idx else 0.5,
            down_price=prices[dn_idx] if len(prices) > dn_idx else 0.5,
        )

    def seconds_until_close(self) -> Optional[float]:
        if not self.current_market:
            return None
        return max(0.0, self.current_market.window_end - time.time())

    def already_bet(self, slug: str) -> bool:
        return slug in self._bet_placed_for

    def mark_bet(self, slug: str):
        self._bet_placed_for.add(slug)

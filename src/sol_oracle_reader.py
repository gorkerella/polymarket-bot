"""
Chainlink SOL/USD Oracle Reader — Polygon Mainnet

Same approach as the BTC oracle reader, but for the SOL/USD feed.

Chainlink SOL/USD on Polygon Mainnet:
  Address:   0x10C8264C0935b3B9870013e057f330Ff3e9C56dC
  Heartbeat: 27 seconds
  Deviation: 0.25%
  Decimals:  8
"""

import asyncio
import time
from typing import Optional, Tuple

import aiohttp
from loguru import logger

# Chainlink SOL/USD aggregator on Polygon mainnet
CHAINLINK_SOL_USD = "0x10C8264C0935b3B9870013e057f330Ff3e9C56dC"

# latestRoundData() function selector
LATEST_ROUND_DATA = "0xfeaf968c"

# Feed parameters
HEARTBEAT_SECONDS = 27
DEVIATION_PCT     = 0.0025  # 0.25%


class ChainlinkSolOracle:
    """
    Polls the on-chain Chainlink SOL/USD oracle every few seconds.
    Same interface as ChainlinkOracle (BTC) for consistency.
    """

    POLL_INTERVAL = 1.5  # seconds between oracle polls (fast RPC)

    def __init__(self, rpc_url: str):
        self.rpc_url = rpc_url
        self._session: Optional[aiohttp.ClientSession] = None

        self.current_price: Optional[float] = None
        self.last_updated: float = 0.0
        self.round_id: Optional[int] = None
        self._available: bool = False

        self._window_slug: Optional[str] = None
        self.open_price:    Optional[float] = None
        self.open_round_id: Optional[int]   = None

        # Oracle trajectory
        self._round_history: list[dict] = []
        self.MAX_ROUND_HISTORY = 20

    async def run(self):
        self._session = aiohttp.ClientSession()
        while True:
            await self._poll()
            await asyncio.sleep(self.POLL_INTERVAL)

    async def stop(self):
        if self._session:
            await self._session.close()

    async def _poll(self):
        try:
            price, updated_at, round_id = await self._fetch()

            if round_id != self.round_id:
                age = int(time.time() - updated_at)
                logger.info(
                    f"[SOL ORACLE] Update #{round_id} — "
                    f"SOL=${price:,.2f}  age={age}s"
                )
                self._round_history.append({
                    "price": price,
                    "updated_at": updated_at,
                    "round_id": round_id,
                    "ts": time.time(),
                })
                if len(self._round_history) > self.MAX_ROUND_HISTORY:
                    self._round_history = self._round_history[-self.MAX_ROUND_HISTORY:]

            self.current_price = price
            self.last_updated  = updated_at
            self.round_id      = round_id
            self._available    = True

            if self._window_slug and self.open_price is None:
                self.open_price    = price
                self.open_round_id = round_id
                logger.info(
                    f"[SOL ORACLE] Window open price (deferred): ${self.open_price:,.2f} "
                    f"(round #{self.open_round_id})"
                )

        except Exception as e:
            logger.debug(f"[SOL ORACLE] Poll failed: {e}")

    async def _fetch(self) -> Tuple[float, float, int]:
        payload = {
            "jsonrpc": "2.0",
            "method":  "eth_call",
            "params":  [
                {"to": CHAINLINK_SOL_USD, "data": LATEST_ROUND_DATA},
                "latest",
            ],
            "id": 1,
        }
        async with self._session.post(
            self.rpc_url,
            json=payload,
            timeout=aiohttp.ClientTimeout(total=5),
        ) as resp:
            result = await resp.json()

        if "error" in result:
            raise ValueError(f"RPC error: {result['error']}")

        raw = result["result"][2:]
        parts = [raw[i : i + 64] for i in range(0, 320, 64)]

        answer     = int(parts[1], 16)
        updated_at = int(parts[3], 16)
        round_id   = int(parts[0], 16)

        if answer >= 2**255:
            answer -= 2**256

        price_usd = answer / 1e8
        return price_usd, float(updated_at), round_id

    def on_new_window(self, slug: str):
        if slug == self._window_slug:
            if self.open_price is None and self.current_price is not None:
                self.open_price    = self.current_price
                self.open_round_id = self.round_id
                logger.info(
                    f"[SOL ORACLE] Window open price (retry): ${self.open_price:,.2f} "
                    f"(round #{self.open_round_id})"
                )
            return

        self._window_slug = slug
        self.open_price    = None
        self.open_round_id = None
        self._round_history.clear()

        if self.current_price is not None:
            self.open_price    = self.current_price
            self.open_round_id = self.round_id
            logger.info(
                f"[SOL ORACLE] Window open price: ${self.open_price:,.2f} "
                f"(round #{self.open_round_id})"
            )

    def get_signal(self, seconds_until_close: float, binance_price: float = 0.0) -> Tuple[Optional[str], float]:
        if not self._available or self.open_price is None or self.current_price is None:
            return None, 0.0

        oracle_move = self.current_price - self.open_price

        if abs(oracle_move) < 0.01:
            return None, 0.0

        direction = "Up" if oracle_move > 0 else "Down"

        deviation_amount = self.current_price * DEVIATION_PCT  # ~$0.24 on $94 SOL
        abs_move         = abs(oracle_move)

        multiples_of_deviation = abs_move / deviation_amount if deviation_amount > 0 else 0

        if multiples_of_deviation >= 3.0:
            base_certainty = 0.93
        elif multiples_of_deviation >= 2.0:
            base_certainty = 0.87
        elif multiples_of_deviation >= 1.5:
            base_certainty = 0.82
        elif multiples_of_deviation >= 1.0:
            base_certainty = 0.75
        elif multiples_of_deviation >= 0.3:
            base_certainty = 0.70
        elif abs_move >= 0.03:
            base_certainty = 0.65
        else:
            return None, 0.0

        seconds_since_update = time.time() - self.last_updated
        time_to_heartbeat    = max(0.0, HEARTBEAT_SECONDS - seconds_since_update)

        if seconds_until_close < time_to_heartbeat:
            base_certainty = min(base_certainty + 0.06, 0.97)
        else:
            base_certainty = min(base_certainty, 0.88)

        # Deviation prediction
        if binance_price > 0 and self.current_price > 0:
            binance_vs_oracle = abs(binance_price - self.current_price) / self.current_price
            if binance_vs_oracle >= DEVIATION_PCT * 0.7:
                binance_direction = "Up" if binance_price > self.open_price else "Down"
                if binance_direction != direction:
                    base_certainty -= 0.15
                else:
                    base_certainty += 0.02

        # Choppy market penalty
        traj = self.get_trajectory()
        if traj["direction_changes"] >= 3:
            base_certainty -= 0.08
        elif traj["direction_changes"] >= 2:
            base_certainty -= 0.04
        elif traj["trending"] and traj["trend_direction"] == direction:
            base_certainty += 0.02

        if seconds_until_close < 10 and seconds_until_close < time_to_heartbeat:
            base_certainty = min(base_certainty + 0.04, 0.97)

        certainty = round(max(0.0, min(base_certainty, 0.97)), 4)

        logger.debug(
            f"[SOL ORACLE] Signal: {direction} | oracle_move=${oracle_move:+.2f} | "
            f"deviation=${deviation_amount:.2f} ({multiples_of_deviation:.1f}x) | "
            f"certainty={certainty:.0%} | heartbeat_in={time_to_heartbeat:.0f}s | "
            f"{seconds_until_close:.0f}s left | traj_changes={traj['direction_changes']}"
        )

        return direction, certainty

    def get_trajectory(self) -> dict:
        """Analyze last N oracle rounds — trending vs bouncing."""
        hist = self._round_history
        if len(hist) < 2:
            return {"rounds": len(hist), "direction_changes": 0,
                    "trending": False, "trend_direction": None,
                    "avg_round_move": 0.0, "last_3_moves": []}

        moves = [hist[i]["price"] - hist[i - 1]["price"] for i in range(1, len(hist))]

        direction_changes = 0
        for i in range(1, len(moves)):
            if (moves[i] > 0) != (moves[i - 1] > 0) and moves[i] != 0 and moves[i - 1] != 0:
                direction_changes += 1

        up_moves = sum(1 for m in moves if m > 0)
        dn_moves = sum(1 for m in moves if m < 0)
        total_moves = len(moves)
        dominant = max(up_moves, dn_moves)
        trending = dominant >= total_moves * 0.7 and direction_changes <= 1
        trend_dir = ("Up" if up_moves > dn_moves else "Down") if trending else None

        return {
            "rounds": len(hist),
            "direction_changes": direction_changes,
            "trending": trending,
            "trend_direction": trend_dir,
            "avg_round_move": sum(moves) / len(moves) if moves else 0.0,
            "last_3_moves": [round(m, 4) for m in moves[-3:]],
        }

    @property
    def available(self) -> bool:
        return self._available and self.open_price is not None

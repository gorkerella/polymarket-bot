"""
Chainlink BTC/USD Oracle Reader — Polygon Mainnet

Polymarket's 5-minute BTC markets resolve using Chainlink Data Streams,
which closely tracks the on-chain aggregator feed. By reading this oracle
directly, we get a very close approximation of the settlement price.

How it works:
  - The oracle updates every 27 seconds (heartbeat) OR when BTC moves 0.1%
  - 0.1% of $74k = ~$74 — this is a SMALL move, oracle updates are frequent
  - In the final seconds we must check:
      → Can another heartbeat fire before close?
      → Is Binance price approaching 0.1% deviation from last oracle price?
      → If YES to either: outcome is NOT locked, reduce certainty

Chainlink BTC/USD on Polygon Mainnet:
  Address:   0xc907E116054Ad103354f2D350FD2514433D57F6f
  Heartbeat: 27 seconds
  Deviation: 0.1%
  Decimals:  8
"""

import asyncio
import time
from typing import Optional, Tuple

import aiohttp
from loguru import logger

# Chainlink BTC/USD aggregator on Polygon mainnet
CHAINLINK_BTC_USD = "0xc907E116054Ad103354f2D350FD2514433D57F6f"

# latestRoundData() function selector (keccak256("latestRoundData()")[0:4])
LATEST_ROUND_DATA = "0xfeaf968c"

# Feed parameters
HEARTBEAT_SECONDS = 27     # Max time between automatic oracle updates
DEVIATION_PCT     = 0.001  # 0.1% — actual Chainlink BTC/USD deviation on Polygon


class ChainlinkOracle:
    """
    Polls the on-chain Chainlink BTC/USD oracle every few seconds.

    At window open: records the oracle price (this is the "open" for settlement).
    At snipe time:  calculates certainty that the current oracle price IS the
                    final settlement price.

    Returns a (direction, certainty) signal that drives bet decisions.
    """

    POLL_INTERVAL = 1.5  # seconds between oracle polls (fast RPC)

    def __init__(self, rpc_url: str):
        self.rpc_url = rpc_url
        self._session: Optional[aiohttp.ClientSession] = None

        # Live oracle state
        self.current_price: Optional[float] = None
        self.last_updated: float = 0.0   # Unix timestamp of last oracle update
        self.round_id: Optional[int] = None
        self._available: bool = False

        # Window-level tracking
        self._window_slug: Optional[str] = None
        self.open_price:    Optional[float] = None
        self.open_round_id: Optional[int]   = None

        # Oracle trajectory — last N round prices within this window
        self._round_history: list[dict] = []  # [{price, updated_at, round_id, ts}]
        self.MAX_ROUND_HISTORY = 20

    # ------------------------------------------------------------------

    async def run(self):
        self._session = aiohttp.ClientSession()
        while True:
            await self._poll()
            await asyncio.sleep(self.POLL_INTERVAL)

    async def stop(self):
        if self._session:
            await self._session.close()

    # ------------------------------------------------------------------

    async def _poll(self):
        try:
            price, updated_at, round_id = await self._fetch()

            if round_id != self.round_id:
                age = int(time.time() - updated_at)
                logger.info(
                    f"[ORACLE] Update #{round_id} — "
                    f"BTC=${price:,.2f}  age={age}s"
                )
                # Record round in trajectory history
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

            # Race-condition fix: on_new_window() may have been called before
            # the first poll completed (current_price was None then), so
            # open_price was never recorded. Set it now on first available data.
            if self._window_slug and self.open_price is None:
                self.open_price    = price
                self.open_round_id = round_id
                logger.info(
                    f"[ORACLE] Window open price (deferred): ${self.open_price:,.2f} "
                    f"(round #{self.open_round_id})"
                )

        except Exception as e:
            logger.debug(f"[ORACLE] Poll failed: {e}")

    async def _fetch(self) -> Tuple[float, float, int]:
        """
        Calls latestRoundData() on the Chainlink aggregator via raw JSON-RPC.
        No web3 library needed — aiohttp + manual ABI decoding.

        Returns: (price_usd, updated_at_unix, round_id)
        """
        payload = {
            "jsonrpc": "2.0",
            "method":  "eth_call",
            "params":  [
                {"to": CHAINLINK_BTC_USD, "data": LATEST_ROUND_DATA},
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

        # ABI-decode: 5 × 32-byte values = 320 hex chars (after "0x")
        # Layout: roundId | answer | startedAt | updatedAt | answeredInRound
        raw = result["result"][2:]          # strip "0x"
        parts = [raw[i : i + 64] for i in range(0, 320, 64)]

        answer     = int(parts[1], 16)
        updated_at = int(parts[3], 16)
        round_id   = int(parts[0], 16)

        # answer is int256 — handle two's complement for negative values
        if answer >= 2**255:
            answer -= 2**256

        price_usd = answer / 1e8
        return price_usd, float(updated_at), round_id

    # ------------------------------------------------------------------

    def on_new_window(self, slug: str):
        """
        Call this whenever a new 5-minute window is detected.
        Records the oracle price at window open — this is the settlement baseline.
        """
        if slug == self._window_slug:
            # Same window — but if open_price never got set (race condition on
            # startup), try to set it now if oracle data is available.
            if self.open_price is None and self.current_price is not None:
                self.open_price    = self.current_price
                self.open_round_id = self.round_id
                logger.info(
                    f"[ORACLE] Window open price (retry): ${self.open_price:,.2f} "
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
                f"[ORACLE] Window open price: ${self.open_price:,.2f} "
                f"(round #{self.open_round_id})"
            )

    # ------------------------------------------------------------------

    def get_signal(self, seconds_until_close: float, binance_price: float = 0.0) -> Tuple[Optional[str], float]:
        """
        Returns (direction, certainty) — or (None, 0) if no confident signal.

        Certainty model accounts for:
          a) Heartbeat timing — can another 27s heartbeat fire before close?
          b) Deviation prediction — is Binance approaching 0.1% from oracle price?
          c) Oracle trajectory — is the oracle bouncing or trending?
          d) Move size — how far has oracle moved from window open?
        """
        if not self._available or self.open_price is None or self.current_price is None:
            return None, 0.0

        oracle_move = self.current_price - self.open_price

        if abs(oracle_move) < 1.0:
            return None, 0.0

        direction = "Up" if oracle_move > 0 else "Down"

        deviation_amount = self.current_price * DEVIATION_PCT  # ~$74 on $74k BTC
        abs_move         = abs(oracle_move)

        # --- Base certainty from oracle move size relative to deviation ---
        # With 0.1% deviation (~$74), even moderate moves can be flipped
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
            # Small move — lower confidence but still bet for data
            base_certainty = 0.70
        elif abs_move >= 5:
            base_certainty = 0.65
        else:
            return None, 0.0

        # --- Heartbeat gate (hard check) ---
        seconds_since_update = time.time() - self.last_updated
        time_to_heartbeat    = max(0.0, HEARTBEAT_SECONDS - seconds_since_update)

        if seconds_until_close < time_to_heartbeat:
            # Next heartbeat CANNOT fire before close — strong signal
            base_certainty = min(base_certainty + 0.06, 0.97)
        else:
            # Another heartbeat CAN fire — cap certainty, outcome not locked
            base_certainty = min(base_certainty, 0.88)

        # --- Deviation prediction (is Binance about to trigger an update?) ---
        if binance_price > 0 and self.current_price > 0:
            binance_vs_oracle = abs(binance_price - self.current_price) / self.current_price
            if binance_vs_oracle >= DEVIATION_PCT * 0.7:
                # Binance is within 70% of triggering a deviation update
                # If that update would flip direction, this is very dangerous
                binance_direction = "Up" if binance_price > self.open_price else "Down"
                if binance_direction != direction:
                    # Binance is approaching a flip — abort
                    base_certainty -= 0.15
                else:
                    # Deviation update would reinforce our direction
                    base_certainty += 0.02

        # --- Choppy market penalty ---
        traj = self.get_trajectory()
        if traj["direction_changes"] >= 3:
            # Oracle has been bouncing a lot — unreliable
            base_certainty -= 0.08
        elif traj["direction_changes"] >= 2:
            base_certainty -= 0.04
        elif traj["trending"] and traj["trend_direction"] == direction:
            # Oracle consistently moving our way — slight boost
            base_certainty += 0.02

        # --- Time bonus (only if heartbeat is locked out) ---
        if seconds_until_close < 10 and seconds_until_close < time_to_heartbeat:
            base_certainty = min(base_certainty + 0.04, 0.97)

        certainty = round(max(0.0, min(base_certainty, 0.97)), 4)

        logger.debug(
            f"[ORACLE] Signal: {direction} | oracle_move=${oracle_move:+.0f} | "
            f"deviation=${deviation_amount:.0f} ({multiples_of_deviation:.1f}x) | "
            f"certainty={certainty:.0%} | heartbeat_in={time_to_heartbeat:.0f}s | "
            f"{seconds_until_close:.0f}s left | traj_changes={traj['direction_changes']}"
        )

        return direction, certainty

    def get_trajectory(self) -> dict:
        """Analyze the last N oracle rounds to detect trending vs bouncing.

        Returns dict with:
          - rounds: number of rounds tracked this window
          - direction_changes: how many times price flipped direction
          - trending: True if oracle has been moving consistently one way
          - trend_direction: "Up" / "Down" / None
          - avg_round_move: average $ change between consecutive rounds
          - last_3_moves: list of last 3 round-to-round $ changes
        """
        hist = self._round_history
        if len(hist) < 2:
            return {"rounds": len(hist), "direction_changes": 0,
                    "trending": False, "trend_direction": None,
                    "avg_round_move": 0.0, "last_3_moves": []}

        moves = []
        for i in range(1, len(hist)):
            moves.append(hist[i]["price"] - hist[i - 1]["price"])

        direction_changes = 0
        for i in range(1, len(moves)):
            if (moves[i] > 0) != (moves[i - 1] > 0) and moves[i] != 0 and moves[i - 1] != 0:
                direction_changes += 1

        # Trending = majority of moves in same direction, few changes
        up_moves = sum(1 for m in moves if m > 0)
        dn_moves = sum(1 for m in moves if m < 0)
        total_moves = len(moves)
        dominant = max(up_moves, dn_moves)
        trending = dominant >= total_moves * 0.7 and direction_changes <= 1

        if trending:
            trend_dir = "Up" if up_moves > dn_moves else "Down"
        else:
            trend_dir = None

        return {
            "rounds": len(hist),
            "direction_changes": direction_changes,
            "trending": trending,
            "trend_direction": trend_dir,
            "avg_round_move": sum(moves) / len(moves) if moves else 0.0,
            "last_3_moves": [round(m, 2) for m in moves[-3:]],
        }

    @property
    def available(self) -> bool:
        return self._available and self.open_price is not None

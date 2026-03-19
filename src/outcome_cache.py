"""
Shared Window Outcome Cache — Single source of truth for all trackers.

Problem: Different trackers resolve at different moments, reading different
oracle prices, leading to conflicting outcomes for the same window.

Solution: When a window closes, capture the oracle open/close prices ONCE
and store the definitive outcome. All trackers use this cached outcome.
"""

import time
from typing import Optional, Dict
from loguru import logger


class OutcomeCache:
    """
    Caches the definitive outcome (Up/Down) for each window slug.
    All trackers must use this instead of computing outcomes independently.
    """

    def __init__(self):
        # slug -> {"outcome": "Up"/"Down", "open": float, "close": float, "timestamp": float}
        self._cache: Dict[str, dict] = {}
        # Capture prices at window close for pending resolution
        # slug -> {"open": float, "close": float, "ds_close": float, "captured_at": float}
        self._captured_prices: Dict[str, dict] = {}

    def capture_window_prices(self, slug: str, oracle_open: float, oracle_close: float,
                               ds_close: float = 0):
        """
        Call on every tick while a window is active. Continuously updates
        the captured prices so we always have the latest snapshot.
        Only captures if we have valid prices.
        """
        if not oracle_open or not oracle_close:
            return
        if oracle_open == oracle_close and not ds_close:
            return

        self._captured_prices[slug] = {
            "open": oracle_open,
            "close": ds_close if ds_close else oracle_close,
            "ds_close": ds_close,
            "captured_at": time.time(),
        }

    def get_outcome(self, slug: str, window_end: float,
                    fallback_close: float = 0, fallback_open: float = 0) -> Optional[str]:
        """
        Get the definitive outcome for a window. Returns cached outcome if
        available, otherwise computes from captured or fallback prices.

        All trackers MUST use this method instead of computing outcomes themselves.
        """
        # Strip strategy suffixes to get the base window slug
        base_slug = self._base_slug(slug)

        # Already cached? Return it.
        if base_slug in self._cache:
            return self._cache[base_slug]["outcome"]

        # Not resolved yet — need prices
        now = time.time()
        if now < window_end + 3:
            return None  # Too early

        # Try captured prices first (most reliable — captured during the actual window)
        captured = self._captured_prices.get(base_slug)
        if captured:
            close_price = captured["close"]
            open_price = captured["open"]
            if close_price and open_price and close_price != open_price:
                outcome = "Up" if close_price > open_price else "Down"
                self._cache[base_slug] = {
                    "outcome": outcome,
                    "open": open_price,
                    "close": close_price,
                    "timestamp": now,
                }
                logger.debug(f"OutcomeCache: {base_slug} -> {outcome} (captured prices)")
                return outcome

        # Fallback to live oracle prices (less reliable but better than nothing)
        if fallback_close and fallback_open and fallback_close != fallback_open:
            outcome = "Up" if fallback_close > fallback_open else "Down"
            self._cache[base_slug] = {
                "outcome": outcome,
                "open": fallback_open,
                "close": fallback_close,
                "timestamp": now,
            }
            logger.debug(f"OutcomeCache: {base_slug} -> {outcome} (fallback prices)")
            return outcome

        return None

    def correct_outcome(self, slug: str, api_outcome: str):
        """
        Called when the Polymarket API returns the official result and it
        differs from our oracle-based estimate. Updates the cache so all
        trackers can pick up the correction.
        """
        base_slug = self._base_slug(slug)
        old = self._cache.get(base_slug, {}).get("outcome")
        if old and old != api_outcome:
            logger.warning(
                f"OutcomeCache: CORRECTING {base_slug} from {old} to {api_outcome} (API)"
            )
        self._cache[base_slug] = {
            "outcome": api_outcome,
            "open": 0,
            "close": 0,
            "timestamp": time.time(),
            "confirmed": True,
        }

    def is_confirmed(self, slug: str) -> bool:
        """Check if a cached outcome has been confirmed by the API."""
        base_slug = self._base_slug(slug)
        entry = self._cache.get(base_slug)
        return entry.get("confirmed", False) if entry else False

    def has_outcome(self, slug: str) -> bool:
        return self._base_slug(slug) in self._cache

    def cleanup_old(self, max_age: float = 3600):
        """Remove entries older than max_age seconds."""
        now = time.time()
        stale = [k for k, v in self._cache.items() if now - v["timestamp"] > max_age]
        for k in stale:
            del self._cache[k]
            self._captured_prices.pop(k, None)

    @staticmethod
    def _base_slug(slug: str) -> str:
        """Strip strategy suffixes to get the base window slug.
        Handles both shadow suffixes (btc-updown-5m-123_v4) and
        agent suffixes (btc-updown-5m-123_strategy_name)."""
        import re
        # Try to extract the base market slug pattern first
        match = re.match(r'((?:btc|sol)-updown-5m-\d+)', slug)
        if match:
            return match.group(1)
        # Fallback: strip known suffixes
        suffixes = ["_shadow", "_v4", "_v6", "_v7", "_v8", "_v9", "_data", "_v5plus",
                     "_early", "_sniper", "_early_bird"]
        result = slug
        for suffix in suffixes:
            if result.endswith(suffix):
                result = result[:-len(suffix)]
                break
        return result

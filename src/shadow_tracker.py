"""Shadow tracker for v4 A/B test — identical to DemoTracker but writes to separate file."""

import json
import os
import time
from dataclasses import dataclass, field, asdict
from typing import Optional

import requests
from loguru import logger
from .strategy import TradeSignal

from typing import TYPE_CHECKING
if TYPE_CHECKING:
    from .outcome_cache import OutcomeCache

DATA_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data")
SHADOW_FILE = os.path.join(DATA_DIR, "shadow_v4_bets.jsonl")
GAMMA_API = "https://gamma-api.polymarket.com"
HEADERS = {"User-Agent": "Mozilla/5.0"}


@dataclass
class ShadowBet:
    slug: str
    direction: str
    opening_price: float
    token_price: float
    bet_size: float
    window_end: float
    confidence: float
    move_pct: float
    signal_source: str = "unknown"
    snipe_timing: int = 0
    placed_at: float = field(default_factory=time.time)
    resolved: bool = False
    won: Optional[bool] = None
    pnl: float = 0.0
    actual_outcome: Optional[str] = None
    confirmed: bool = False


class ShadowTracker:
    """Tracks v4 shadow bets separately from the main v5 tracker."""

    RESOLVE_DELAY = 3

    def __init__(self, outcome_cache: Optional["OutcomeCache"] = None):
        self.outcome_cache = outcome_cache
        self.bets: list[ShadowBet] = []
        self.total_pnl: float = 0.0
        self.wins: int = 0
        self.losses: int = 0
        self._last_check: dict[str, float] = {}
        self._known_slugs: set[str] = set()

        os.makedirs(DATA_DIR, exist_ok=True)
        self._load_from_disk()

    def _load_from_disk(self):
        self.bets = []
        if not os.path.isfile(SHADOW_FILE):
            return
        try:
            with open(SHADOW_FILE, "r", encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        d = json.loads(line)
                        bet = ShadowBet(
                            slug=d["slug"], direction=d["direction"],
                            opening_price=d["opening_price"], token_price=d["token_price"],
                            bet_size=d["bet_size"], window_end=d["window_end"],
                            confidence=d["confidence"], move_pct=d["move_pct"],
                            signal_source=d.get("signal_source", "unknown"),
                            snipe_timing=d.get("snipe_timing", 0),
                            placed_at=d.get("placed_at", 0),
                            resolved=d.get("resolved", False),
                            won=d.get("won"), pnl=d.get("pnl", 0.0),
                            actual_outcome=d.get("actual_outcome"),
                            confirmed=d.get("confirmed", False),
                        )
                        self.bets.append(bet)
                        self._known_slugs.add(bet.slug)
                        if bet.resolved:
                            if bet.won:
                                self.wins += 1
                            else:
                                self.losses += 1
                            self.total_pnl += bet.pnl
                    except (KeyError, ValueError, TypeError):
                        continue
        except OSError:
            pass
        self.total_pnl = round(self.total_pnl, 2)

    def _save_all(self):
        try:
            with open(SHADOW_FILE, "w", encoding="utf-8") as f:
                for bet in self.bets:
                    f.write(json.dumps(asdict(bet), default=str) + "\n")
        except OSError as e:
            logger.error(f"[v4] SAVE FAILED: {e} — in-memory and disk state may diverge!")

    def record(self, signal: TradeSignal, window_end: float, opening_price: float, slug: str):
        bet = ShadowBet(
            slug=slug, direction=signal.direction,
            opening_price=opening_price, token_price=signal.token_price,
            bet_size=signal.bet_size_usdc, window_end=window_end,
            confidence=signal.confidence, move_pct=signal.move_pct,
            signal_source=signal.signal_source,
            snipe_timing=getattr(signal, 'snipe_timing', 0),
        )
        self.bets.append(bet)
        self._known_slugs.add(slug)
        # Append to file
        try:
            with open(SHADOW_FILE, "a", encoding="utf-8") as f:
                f.write(json.dumps(asdict(bet), default=str) + "\n")
        except OSError:
            pass
        return bet

    def resolve_pending(self, oracle_close_price: float = 0, oracle_open_price: float = 0):
        now = time.time()
        any_resolved = False
        for bet in self.bets:
            if bet.resolved and bet.confirmed:
                continue

            # Resolved but not confirmed — verify via API
            if bet.resolved and not bet.confirmed:
                if self.outcome_cache and self.outcome_cache.is_confirmed(bet.slug):
                    correct_outcome = self.outcome_cache.get_outcome(bet.slug, bet.window_end)
                    if correct_outcome:
                        if correct_outcome != bet.actual_outcome:
                            self._correct_bet(bet, correct_outcome)
                        bet.confirmed = True
                        any_resolved = True
                    continue

                if now - self._last_check.get(bet.slug, 0) < 15:
                    continue
                self._last_check[bet.slug] = now
                api_outcome = self._fetch_outcome(bet.slug)
                if api_outcome:
                    if api_outcome != bet.actual_outcome:
                        self._correct_bet(bet, api_outcome)
                    bet.confirmed = True
                    any_resolved = True
                    if self.outcome_cache:
                        self.outcome_cache.correct_outcome(bet.slug, api_outcome)
                    logger.info(f"[v4] CONFIRMED | {bet.slug[-25:]} -> {api_outcome}")
                continue

            if bet.resolved:
                continue
            if now < bet.window_end + self.RESOLVE_DELAY:
                continue

            outcome = None
            if self.outcome_cache:
                outcome = self.outcome_cache.get_outcome(
                    bet.slug, bet.window_end,
                    fallback_close=oracle_close_price,
                    fallback_open=oracle_open_price,
                )
            elif oracle_close_price and oracle_open_price and oracle_close_price != oracle_open_price:
                outcome = "Up" if oracle_close_price > oracle_open_price else "Down"

            if outcome is None:
                continue

            bet.actual_outcome = outcome
            won = (outcome == bet.direction)
            pnl = bet.bet_size * (1.0 / bet.token_price - 1.0) if won else -bet.bet_size

            bet.resolved = True
            bet.won = won
            bet.pnl = round(pnl, 2)
            self.total_pnl = round(self.total_pnl + pnl, 2)
            any_resolved = True

            if won:
                self.wins += 1
            else:
                self.losses += 1

        if any_resolved:
            self._save_all()

    def _correct_bet(self, bet: ShadowBet, correct_outcome: str):
        old_won = bet.won
        old_pnl = bet.pnl
        bet.actual_outcome = correct_outcome
        bet.won = (correct_outcome == bet.direction)
        bet.pnl = round(
            bet.bet_size * (1.0 / bet.token_price - 1.0) if bet.won else -bet.bet_size, 2
        )
        self.total_pnl = round(self.total_pnl - old_pnl + bet.pnl, 2)
        if old_won and not bet.won:
            self.wins -= 1
            self.losses += 1
        elif not old_won and bet.won:
            self.losses -= 1
            self.wins += 1
        logger.warning(f"[v4] CORRECTED | {bet.slug[-25:]} | P&L: ${old_pnl:+.2f} -> ${bet.pnl:+.2f}")

    @staticmethod
    def _base_slug(slug: str) -> str:
        for suffix in ["_shadow", "_v4", "_v6", "_v7", "_v8", "_v9", "_data", "_v5plus",
                        "_early", "_sniper", "_early_bird"]:
            if slug.endswith(suffix):
                return slug[:-len(suffix)]
        return slug

    def _fetch_outcome(self, slug: str) -> Optional[str]:
        base = self._base_slug(slug)
        try:
            r = requests.get(
                f"{GAMMA_API}/markets",
                params={"slug": base},
                headers=HEADERS,
                timeout=5,
            )
            data = r.json()
            if not data:
                return None
            m = data[0]
            outcomes = json.loads(m["outcomes"]) if isinstance(m.get("outcomes"), str) else m.get("outcomes", [])
            prices = json.loads(m["outcomePrices"]) if isinstance(m.get("outcomePrices"), str) else m.get("outcomePrices", [])
            for key in ("winner", "winnerOutcome", "resolvedOutcome"):
                val = m.get(key)
                if val and str(val) in ("Up", "Down"):
                    return str(val)
            for outcome, price in zip(outcomes, prices):
                if float(price) >= 0.90:
                    return outcome
            return None
        except Exception:
            return None

    @property
    def win_rate(self) -> float:
        total = self.wins + self.losses
        return (self.wins / total * 100) if total > 0 else 0.0

    def recent(self, n: int = 20) -> list[ShadowBet]:
        return list(reversed(self.bets[-n:]))

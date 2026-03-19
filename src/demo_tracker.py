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

GAMMA_API = "https://gamma-api.polymarket.com"
HEADERS   = {"User-Agent": "Mozilla/5.0"}

DATA_DIR     = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data")
BETS_FILE    = os.path.join(DATA_DIR, "bets.jsonl")


@dataclass
class DemoBet:
    slug: str
    direction: str
    opening_price: float
    token_price: float
    bet_size: float
    window_end: float
    confidence: float
    move_pct: float
    signal_source: str = "unknown"         # oracle_lock | oracle+binance | binance_only
    snipe_timing: int = 0                  # seconds before close (experiment)
    placed_at: float = field(default_factory=time.time)
    resolved: bool = False
    won: Optional[bool] = None
    pnl: float = 0.0
    actual_outcome: Optional[str] = None   # what Polymarket actually resolved to
    confirmed: bool = False                 # True = verified by Polymarket API, False = oracle estimate


class DemoTracker:
    """
    Simulates P&L using the REAL Polymarket outcome fetched from the API.

    All bets are persisted to data/bets.jsonl so they survive restarts.
    On startup, previous bets are reloaded — unresolved ones will continue
    to be checked for outcomes.

    Profit formula (if won):  bet_size * (1 / token_price - 1)
    Loss   formula (if lost): -bet_size
    """

    RESOLVE_DELAY = 3  # seconds (reduced from 10 — we can resolve faster)

    def __init__(self, outcome_cache: Optional["OutcomeCache"] = None,
                 starting_balance: float = 10000.0):
        self.outcome_cache = outcome_cache
        self.bets: list[DemoBet] = []
        self.total_pnl: float = 0.0
        self.wins: int = 0
        self.losses: int = 0
        self.starting_balance: float = starting_balance
        self.balance: float = starting_balance
        self._last_check: dict[str, float] = {}
        self._known_slugs: set[str] = set()  # for dedup on load

        os.makedirs(DATA_DIR, exist_ok=True)
        self._load_from_disk()
        self.balance = round(self.starting_balance + self.total_pnl, 2)

    # ------------------------------------------------------------------
    # Persistence
    # ------------------------------------------------------------------

    def _load_from_disk(self):
        """Reload all previous bets from data/bets.jsonl."""
        if not os.path.isfile(BETS_FILE):
            return

        loaded = 0
        try:
            with open(BETS_FILE, "r", encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        d = json.loads(line)
                        bet = DemoBet(
                            slug=d["slug"],
                            direction=d["direction"],
                            opening_price=d["opening_price"],
                            token_price=d["token_price"],
                            bet_size=d["bet_size"],
                            window_end=d["window_end"],
                            confidence=d["confidence"],
                            move_pct=d["move_pct"],
                            signal_source=d.get("signal_source", "unknown"),
                            snipe_timing=d.get("snipe_timing", 0),
                            placed_at=d.get("placed_at", 0),
                            resolved=d.get("resolved", False),
                            won=d.get("won"),
                            pnl=d.get("pnl", 0.0),
                            actual_outcome=d.get("actual_outcome"),
                            confirmed=d.get("confirmed", d.get("resolved", False)),
                        )
                        self.bets.append(bet)
                        self._known_slugs.add(bet.slug)
                        if bet.resolved:
                            if bet.won:
                                self.wins += 1
                            else:
                                self.losses += 1
                            self.total_pnl += bet.pnl
                        loaded += 1
                    except (KeyError, ValueError, TypeError):
                        continue
        except OSError:
            pass

        self.total_pnl = round(self.total_pnl, 2)
        if loaded:
            pending = sum(1 for b in self.bets if not b.resolved)
            logger.info(
                f"[TRACKER] Loaded {loaded} previous bets | "
                f"{self.wins}W {self.losses}L | P&L ${self.total_pnl:+.2f} | "
                f"{pending} still pending"
            )

    def _save_all(self):
        """Rewrite the full bets file (called after resolution updates)."""
        try:
            with open(BETS_FILE, "w", encoding="utf-8") as f:
                for bet in self.bets:
                    f.write(json.dumps(asdict(bet), default=str) + "\n")
        except OSError as e:
            logger.error(f"[TRACKER] SAVE FAILED: {e} — in-memory and disk state may diverge!")

    def _append_bet(self, bet: DemoBet):
        """Append a single new bet to disk."""
        try:
            with open(BETS_FILE, "a", encoding="utf-8") as f:
                f.write(json.dumps(asdict(bet), default=str) + "\n")
        except OSError as e:
            logger.debug(f"[TRACKER] Append failed: {e}")

    # ------------------------------------------------------------------

    def record(self, signal: TradeSignal, window_end: float, opening_price: float, slug: str) -> DemoBet:
        bet = DemoBet(
            slug=slug,
            direction=signal.direction,
            opening_price=opening_price,
            token_price=signal.token_price,
            bet_size=signal.bet_size_usdc,
            window_end=window_end,
            confidence=signal.confidence,
            move_pct=signal.move_pct,
            signal_source=signal.signal_source,
            snipe_timing=getattr(signal, 'snipe_timing', 0),
        )
        self.bets.append(bet)
        self._known_slugs.add(slug)
        self._append_bet(bet)
        logger.info(
            f"[DEMO] Bet recorded: {signal.direction} ${signal.bet_size_usdc:.2f} "
            f"@ confidence={signal.confidence:.2f} | source={signal.signal_source} | "
            f"move={signal.move_pct:+.3f}%"
        )
        return bet

    def resolve_pending(self, _current_btc_price: float = 0,
                        oracle_close_price: float = 0, oracle_open_price: float = 0):
        """
        Called on every price tick. For each unresolved bet whose window
        has closed, resolve it.

        Fast path: if oracle close/open prices are provided, resolve immediately
        from oracle data (same source Polymarket uses). Falls back to API.
        """
        now = time.time()
        any_resolved = False
        for bet in self.bets:
            if now < bet.window_end + self.RESOLVE_DELAY:
                continue

            # Already resolved AND confirmed — nothing to do
            if bet.resolved and bet.confirmed:
                continue

            # Already resolved but NOT confirmed — try API to confirm
            if bet.resolved and not bet.confirmed:
                if now - self._last_check.get(bet.slug, 0) < 15:
                    continue
                self._last_check[bet.slug] = now
                api_outcome = self._fetch_outcome(bet.slug)
                if api_outcome:
                    if api_outcome == bet.actual_outcome:
                        # Same result — just confirm
                        bet.confirmed = True
                        any_resolved = True
                        if self.outcome_cache:
                            self.outcome_cache.correct_outcome(bet.slug, api_outcome)
                        logger.info(f"[DEMO] CONFIRMED ✅ | {bet.direction} → {api_outcome} | P&L: {bet.pnl:+.2f}")
                    else:
                        # API disagrees with our outcome — correct it
                        old_pnl = bet.pnl
                        won_api = (api_outcome == bet.direction)
                        pnl = bet.bet_size * (1.0 / bet.token_price - 1.0) if won_api else -bet.bet_size
                        self.total_pnl = round(self.total_pnl - old_pnl + pnl, 2)
                        self.balance = round(self.starting_balance + self.total_pnl, 2)
                        if bet.won and not won_api:
                            self.wins -= 1
                            self.losses += 1
                        elif not bet.won and won_api:
                            self.losses -= 1
                            self.wins += 1
                        bet.actual_outcome = api_outcome
                        bet.won = won_api
                        bet.pnl = round(pnl, 2)
                        bet.confirmed = True
                        any_resolved = True
                        if self.outcome_cache:
                            self.outcome_cache.correct_outcome(bet.slug, api_outcome)
                        logger.warning(f"[DEMO] CORRECTED ⚠️ | oracle was wrong, API says {api_outcome} | P&L: {old_pnl:+.2f} → {pnl:+.2f}")
                continue

            # Not yet resolved — try shared outcome cache first (ensures consistency)
            outcome = None
            if self.outcome_cache:
                outcome = self.outcome_cache.get_outcome(
                    bet.slug, bet.window_end,
                    fallback_close=oracle_close_price,
                    fallback_open=oracle_open_price,
                )
            elif oracle_close_price and oracle_open_price and oracle_close_price != oracle_open_price:
                outcome = "Up" if oracle_close_price > oracle_open_price else "Down"

            # If oracle didn't give us anything, try API
            if outcome is None:
                if now - self._last_check.get(bet.slug, 0) < 8:
                    continue
                self._last_check[bet.slug] = now
                outcome = self._fetch_outcome(bet.slug)
                if outcome:
                    # API result = confirmed immediately
                    bet.confirmed = True

            if outcome is None:
                continue

            bet.actual_outcome = outcome
            won = (outcome == bet.direction)
            pnl = bet.bet_size * (1.0 / bet.token_price - 1.0) if won else -bet.bet_size

            bet.resolved = True
            bet.won = won
            bet.pnl = round(pnl, 2)
            self.total_pnl = round(self.total_pnl + pnl, 2)
            self.balance = round(self.starting_balance + self.total_pnl, 2)
            any_resolved = True

            if won:
                self.wins += 1
            else:
                self.losses += 1

            logger.info(
                f"[DEMO] {'WIN' if won else 'LOSS'} | "
                f"Bet={bet.direction}  Actual={outcome} | "
                f"P&L: {pnl:+.2f} USDC | Session: {self.total_pnl:+.2f}"
            )

        # Persist updated resolution state to disk
        if any_resolved:
            self._save_all()

    def _fetch_outcome(self, slug: str) -> Optional[str]:
        """
        Returns 'Up' or 'Down' if the market has resolved, None if still pending.
        """
        try:
            r = requests.get(
                f"{GAMMA_API}/markets",
                params={"slug": slug},
                headers=HEADERS,
                timeout=5,
            )
            data = r.json()
            if not data:
                return None

            m        = data[0]
            outcomes = json.loads(m["outcomes"])     if isinstance(m.get("outcomes"),     str) else m.get("outcomes", [])
            prices   = json.loads(m["outcomePrices"]) if isinstance(m.get("outcomePrices"), str) else m.get("outcomePrices", [])

            # Check explicit winner fields first
            for key in ("winner", "winnerOutcome", "resolvedOutcome"):
                val = m.get(key)
                if val and str(val) in ("Up", "Down"):
                    return str(val)

            # Price-based resolution (0.90 threshold)
            for outcome, price in zip(outcomes, prices):
                if float(price) >= 0.90:
                    return outcome

            return None
        except Exception as e:
            logger.debug(f"Outcome fetch failed for {slug}: {e}")
            return None

    @property
    def win_rate(self) -> float:
        total = self.wins + self.losses
        return (self.wins / total * 100) if total > 0 else 0.0

    @property
    def pending_count(self) -> int:
        return sum(1 for b in self.bets if not b.resolved)

    def reset_stats(self):
        """Reset PnL, wins, losses, balance. Keeps bet history file intact."""
        self.total_pnl = 0.0
        self.wins = 0
        self.losses = 0
        self.balance = self.starting_balance
        self.bets = []
        self._known_slugs.clear()
        # Don't delete bets.jsonl — historical data preserved
        # Write empty file so new bets start fresh
        try:
            with open(BETS_FILE, "w", encoding="utf-8") as f:
                pass  # empty file
        except OSError:
            pass
        logger.info(f"[TRACKER] Stats reset — balance ${self.starting_balance:,.2f}")

    def recent(self, n: int = 10) -> list[DemoBet]:
        return list(reversed(self.bets[-n:]))

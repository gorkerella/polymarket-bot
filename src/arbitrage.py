"""
Complete-set arbitrage for Polymarket 5-minute BTC/SOL markets.

Strategy
--------
Binary markets have two tokens: Up and Down.  Exactly one resolves to $1.00,
the other to $0.00.  If you buy BOTH at a combined price below $1.00 you lock
in a risk-free profit:

    profit_per_dollar = 1.00 - (up_price + down_price) - winner_fee

Polymarket charges ~2 % on the winning side, so the effective profit is:

    profit_per_dollar = 1.00 - combined - 0.02

Risks:
  - Half-fill: one leg fills, the other doesn't → you are directionally exposed.
  - Latency:  prices move between the two order submissions.
  - Slippage: large orders move the book.

This module detects opportunities, optionally simulates executions in demo
mode, persists everything to disk for later analysis, and exposes stats for
the UI.
"""

import json
import os
import time
from typing import Optional

from loguru import logger

# ---------------------------------------------------------------------------
# Paths
# ---------------------------------------------------------------------------
DATA_DIR = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data"
)
ARB_OPP_FILE = os.path.join(DATA_DIR, "arb_opportunities.jsonl")
ARB_EXEC_FILE = os.path.join(DATA_DIR, "arb_executed.jsonl")

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
WINNER_FEE = 0.02          # Polymarket's ~2 % fee on the winning token
MIN_SECONDS_LEFT = 5.0     # need at least this much time to place both legs


class ArbitrageMonitor:
    """Detect and (in demo mode) simulate complete-set arbitrage."""

    def __init__(self, min_spread: float = 0.03):
        """
        Parameters
        ----------
        min_spread : float
            Minimum combined discount from $1.00 required to flag an
            opportunity.  Default is 0.03 ($0.03 / 3 cents).
        """
        self.min_spread = min_spread

        self.opportunities: list[dict] = []
        self.executed: list[dict] = []
        self.total_pnl: float = 0.0

        # Make sure the data directory exists
        os.makedirs(DATA_DIR, exist_ok=True)

        # Reload persisted state
        self._load()

    # ------------------------------------------------------------------
    # Persistence helpers
    # ------------------------------------------------------------------
    def _load(self) -> None:
        """Load previously saved opportunities and executions from disk."""
        self.opportunities = self._load_jsonl(ARB_OPP_FILE)
        self.executed = self._load_jsonl(ARB_EXEC_FILE)

        # Recalculate cumulative P&L from resolved executions
        self.total_pnl = sum(
            e.get("pnl", 0.0) for e in self.executed if e.get("resolved")
        )

        logger.info(
            "Arbitrage monitor loaded: {} opportunities, {} executions, "
            "total P&L ${:.4f}",
            len(self.opportunities),
            len(self.executed),
            self.total_pnl,
        )

    @staticmethod
    def _load_jsonl(path: str) -> list[dict]:
        records: list[dict] = []
        if not os.path.exists(path):
            return records
        try:
            with open(path, "r", encoding="utf-8") as fh:
                for line in fh:
                    line = line.strip()
                    if line:
                        records.append(json.loads(line))
        except Exception as exc:
            logger.warning("Failed to load {}: {}", path, exc)
        return records

    @staticmethod
    def _append_jsonl(path: str, record: dict) -> None:
        try:
            with open(path, "a", encoding="utf-8") as fh:
                fh.write(json.dumps(record) + "\n")
        except Exception as exc:
            logger.warning("Failed to write to {}: {}", path, exc)

    def _rewrite_executed(self) -> None:
        """Overwrite the executed file with the current in-memory list
        (used after resolving entries)."""
        try:
            with open(ARB_EXEC_FILE, "w", encoding="utf-8") as fh:
                for rec in self.executed:
                    fh.write(json.dumps(rec) + "\n")
        except Exception as exc:
            logger.warning("Failed to rewrite {}: {}", ARB_EXEC_FILE, exc)

    # ------------------------------------------------------------------
    # Core logic
    # ------------------------------------------------------------------
    def check_opportunity(
        self,
        asset: str,
        up_price: float,
        down_price: float,
        slug: str,
        seconds_left: float,
    ) -> Optional[dict]:
        """Check whether a complete-set arb opportunity exists.

        Parameters
        ----------
        asset : str
            E.g. ``"BTC"`` or ``"SOL"``.
        up_price : float
            Current best-ask price for the Up token (0-1).
        down_price : float
            Current best-ask price for the Down token (0-1).
        slug : str
            Polymarket market slug / condition-id.
        seconds_left : float
            Seconds until the market window closes.

        Returns
        -------
        dict or None
            Details of the opportunity if one exists, otherwise ``None``.
        """
        combined = up_price + down_price
        spread = 1.0 - combined                       # raw discount
        profit_per_dollar = spread - WINNER_FEE        # after winner fee

        # --- filters ---
        if spread < self.min_spread:
            return None
        if profit_per_dollar <= 0:
            return None
        if seconds_left <= MIN_SECONDS_LEFT:
            return None

        # Heuristic sizing: keep notional small, scale with spread
        # Base $20, up to $100 for very wide spreads
        suggested_size = min(100.0, max(20.0, profit_per_dollar * 1000))

        opp: dict = {
            "asset": asset,
            "slug": slug,
            "up_price": round(up_price, 4),
            "down_price": round(down_price, 4),
            "combined": round(combined, 4),
            "spread": round(spread, 4),
            "profit_per_dollar": round(profit_per_dollar, 4),
            "suggested_size": round(suggested_size, 2),
            "seconds_left": round(seconds_left, 1),
            "timestamp": time.time(),
        }

        self.opportunities.append(opp)
        self._append_jsonl(ARB_OPP_FILE, opp)

        logger.info(
            "ARB opportunity | {} | up={:.3f} down={:.3f} combined={:.3f} "
            "spread={:.3f} profit/$ {:.3f} | {:.0f}s left",
            asset,
            up_price,
            down_price,
            combined,
            spread,
            profit_per_dollar,
            seconds_left,
        )

        return opp

    def simulate_execution(
        self, opportunity: dict, bet_size: float = 20.0
    ) -> dict:
        """Simulate executing the arb (demo mode).

        Assumes both legs fill at the prices recorded in *opportunity*.

        Parameters
        ----------
        opportunity : dict
            An opportunity dict returned by :meth:`check_opportunity`.
        bet_size : float
            Total dollar amount spent buying both tokens.

        Returns
        -------
        dict
            Execution record including expected P&L.
        """
        combined = opportunity["combined"]
        spread = opportunity["spread"]
        profit_per_dollar = opportunity["profit_per_dollar"]

        # How many complete sets can we buy with bet_size?
        # Each complete set costs *combined* dollars and pays $1.00 back.
        num_sets = bet_size / combined
        gross_payout = num_sets * 1.0
        cost = bet_size
        fee = num_sets * WINNER_FEE          # fee applies to the winning $1
        expected_profit = gross_payout - cost - fee

        execution: dict = {
            "asset": opportunity["asset"],
            "slug": opportunity["slug"],
            "up_price": opportunity["up_price"],
            "down_price": opportunity["down_price"],
            "combined": combined,
            "spread": spread,
            "profit_per_dollar": profit_per_dollar,
            "bet_size": round(bet_size, 2),
            "num_sets": round(num_sets, 4),
            "expected_profit": round(expected_profit, 4),
            "cost": round(cost, 4),
            "fee": round(fee, 4),
            "pnl": round(expected_profit, 4),
            "seconds_left": opportunity["seconds_left"],
            "executed_at": time.time(),
            "resolved": False,
            "resolved_at": None,
            "winning_side": None,
        }

        self.executed.append(execution)
        self._append_jsonl(ARB_EXEC_FILE, execution)

        logger.info(
            "ARB simulated | {} | size=${:.2f} sets={:.2f} "
            "expected_profit=${:.4f}",
            opportunity["asset"],
            bet_size,
            num_sets,
            expected_profit,
        )

        return execution

    def resolve_pending(self) -> None:
        """Resolve pending demo executions.

        Since we own both tokens of every set, one side always resolves to
        $1.00.  The actual P&L equals the expected P&L computed at execution
        time (prices are locked in).  We just mark them resolved and
        accumulate total_pnl.

        In a live system this would query the Gamma API for resolution; in
        demo mode we simply resolve anything whose market window has elapsed.
        """
        now = time.time()
        changed = False

        for ex in self.executed:
            if ex.get("resolved"):
                continue

            # Resolve once enough time has passed (window closed + buffer)
            executed_at = ex.get("executed_at", 0)
            seconds_left = ex.get("seconds_left", 0)
            resolve_after = executed_at + seconds_left + 10  # 10s buffer

            if now < resolve_after:
                continue

            ex["resolved"] = True
            ex["resolved_at"] = now
            # Both sides owned → profit is deterministic
            ex["pnl"] = ex.get("expected_profit", 0.0)
            self.total_pnl += ex["pnl"]
            changed = True

            logger.info(
                "ARB resolved | {} | pnl=${:.4f} | cumulative=${:.4f}",
                ex.get("asset", "?"),
                ex["pnl"],
                self.total_pnl,
            )

        if changed:
            self._rewrite_executed()

    # ------------------------------------------------------------------
    # Query helpers
    # ------------------------------------------------------------------
    def recent(self, n: int = 20) -> list[dict]:
        """Return the last *n* detected opportunities (newest first)."""
        return list(reversed(self.opportunities[-n:]))

    @property
    def stats(self) -> dict:
        """Aggregate statistics for the UI."""
        total_opps = len(self.opportunities)
        total_exec = len(self.executed)
        resolved = [e for e in self.executed if e.get("resolved")]

        if self.opportunities:
            avg_spread = sum(o["spread"] for o in self.opportunities) / total_opps
        else:
            avg_spread = 0.0

        return {
            "total_opportunities": total_opps,
            "executed": total_exec,
            "resolved": len(resolved),
            "avg_spread": round(avg_spread, 4),
            "total_pnl": round(self.total_pnl, 4),
        }

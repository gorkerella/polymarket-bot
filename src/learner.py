"""
Persistent learning engine for Polymarket BTC/SOL 5-minute price window bets.

Tracks all bet outcomes, detects patterns, computes cross-asset correlations,
and adjusts confidence scores based on historical performance.
"""

import json
import os
import time
import threading
from datetime import datetime, timezone
from collections import defaultdict
from statistics import mean, stdev


DATA_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data")
HISTORY_FILE = os.path.join(DATA_DIR, "history.jsonl")

CONFIDENCE_BUCKETS = [
    (0.80, 0.85, "80-85%"),
    (0.85, 0.90, "85-90%"),
    (0.90, 0.95, "90-95%"),
    (0.95, 1.01, "95%+"),
]

MOVE_USD_BUCKETS = [
    (0, 25, "$0-25"),
    (25, 50, "$25-50"),
    (50, 100, "$50-100"),
    (100, 250, "$100-250"),
    (250, float("inf"), "$250+"),
]

MOVE_PCT_BUCKETS = [
    (0, 0.05, "<0.05%"),
    (0.05, 0.10, "0.05-0.10%"),
    (0.10, 0.20, "0.10-0.20%"),
    (0.20, 0.30, "0.20-0.30%"),
    (0.30, float("inf"), ">0.30%"),
]

REQUIRED_FIELDS = [
    "timestamp", "asset", "direction", "signal_source", "confidence",
    "bet_size", "token_price", "move_usd", "move_pct", "won", "pnl",
]


class Learner:
    """Persistent learning engine that tracks bet history and derives insights."""

    def __init__(self, history_path: str = HISTORY_FILE):
        self.history_path = history_path
        self._lock = threading.Lock()
        self._records: list[dict] = []

        # Pre-computed stats (rebuilt on every mutation or load)
        self._stats: dict = {}

        self._ensure_data_dir()
        self._load_history()
        self._rebuild_stats()

    # ------------------------------------------------------------------
    # Persistence
    # ------------------------------------------------------------------

    def _ensure_data_dir(self):
        d = os.path.dirname(self.history_path)
        if d:
            os.makedirs(d, exist_ok=True)

    def _load_history(self):
        """Read existing history.jsonl; skip corrupt lines silently."""
        self._records = []
        if not os.path.isfile(self.history_path):
            return
        try:
            with open(self.history_path, "r", encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        rec = json.loads(line)
                        if self._validate_record(rec):
                            self._records.append(rec)
                    except (json.JSONDecodeError, ValueError):
                        continue
        except OSError:
            pass

    @staticmethod
    def _validate_record(rec: dict) -> bool:
        """Return True if record has all required fields."""
        return all(k in rec for k in REQUIRED_FIELDS)

    def record_bet(self, result: dict):
        """Persist a resolved bet result and update stats.

        Parameters
        ----------
        result : dict
            Must contain at minimum the REQUIRED_FIELDS keys. Extra keys
            (oracle_certainty, seconds_left_at_signal, btc_price_at_signal,
            sol_price_at_signal, hour_of_day, day_of_week) are recommended.
        """
        # Fill convenience fields if caller omitted them
        now = datetime.now(timezone.utc)
        defaults = {
            "timestamp": time.time(),
            "oracle_certainty": None,
            "seconds_left_at_signal": None,
            "btc_price_at_signal": None,
            "sol_price_at_signal": None,
            "hour_of_day": now.hour,
            "day_of_week": now.strftime("%A"),
        }
        for k, v in defaults.items():
            result.setdefault(k, v)

        with self._lock:
            self._records.append(result)
            self._append_to_file(result)
            self._rebuild_stats()

    def _append_to_file(self, record: dict):
        try:
            with open(self.history_path, "a", encoding="utf-8") as f:
                f.write(json.dumps(record, default=str) + "\n")
        except OSError:
            pass

    # ------------------------------------------------------------------
    # Stats computation
    # ------------------------------------------------------------------

    def _rebuild_stats(self):
        """Recompute all cached stats from self._records."""
        records = self._records
        stats: dict = {}

        total = len(records)
        stats["total_bets"] = total
        stats["total_wins"] = sum(1 for r in records if r.get("won"))
        stats["overall_win_rate"] = (
            stats["total_wins"] / total if total else 0.0
        )
        stats["total_pnl"] = sum(float(r.get("pnl", 0)) for r in records)

        # --- Win rate by signal_source ---
        stats["by_signal_source"] = self._win_rate_by_key(records, "signal_source")

        # --- Win rate by hour of day ---
        stats["by_hour"] = self._win_rate_by_key(records, "hour_of_day")

        # --- Win rate by asset ---
        stats["by_asset"] = self._win_rate_by_key(records, "asset")

        # --- Win rate by confidence bucket ---
        stats["by_confidence_bucket"] = self._win_rate_by_bucket(
            records, "confidence", CONFIDENCE_BUCKETS
        )

        # --- Average P&L by move_usd bucket ---
        stats["pnl_by_move_usd"] = self._avg_pnl_by_bucket(
            records, "move_usd", MOVE_USD_BUCKETS
        )

        # --- Streaks ---
        stats["streaks"] = self._compute_streaks(records)

        # --- Best / worst hours ---
        stats["best_hour"], stats["worst_hour"] = self._best_worst_hours(
            stats["by_hour"]
        )

        # --- Cross-asset correlation ---
        stats["correlation"] = self._compute_correlation(records)

        # --- Win rate by direction (adapts as market rotates) ---
        stats["by_direction"] = self._win_rate_by_key(records, "direction")

        # --- Win rate by move_pct bucket (volatility signal) ---
        stats["by_move_pct"] = self._win_rate_by_bucket(
            records, "move_pct", MOVE_PCT_BUCKETS, use_abs=True
        )

        # --- Paired window analysis (BTC+SOL same window) ---
        stats["paired_windows"] = self._compute_paired_windows(records)

        # --- Oracle trajectory: trending vs bouncing ---
        stats["by_oracle_trending"] = self._win_rate_by_key(records, "oracle_trending")

        # --- Token velocity: others_acting ---
        stats["by_others_acting"] = self._win_rate_by_key(records, "others_acting")

        self._stats = stats

    # ---- helpers ----

    @staticmethod
    def _win_rate_by_key(records: list, key: str) -> dict:
        groups: dict[str, dict] = {}
        for r in records:
            val = r.get(key)
            if val is None:
                continue
            val = str(val)
            if val not in groups:
                groups[val] = {"wins": 0, "total": 0, "pnl": 0.0}
            groups[val]["total"] += 1
            if r.get("won"):
                groups[val]["wins"] += 1
            groups[val]["pnl"] += float(r.get("pnl", 0))
        for v in groups.values():
            v["win_rate"] = v["wins"] / v["total"] if v["total"] else 0.0
        return groups

    @staticmethod
    def _win_rate_by_bucket(records: list, key: str, buckets: list, use_abs: bool = False) -> dict:
        groups: dict[str, dict] = {}
        for label_tuple in buckets:
            lo, hi, label = label_tuple
            groups[label] = {"wins": 0, "total": 0, "win_rate": 0.0}
        for r in records:
            val = r.get(key)
            if val is None:
                continue
            val = abs(float(val)) if use_abs else float(val)
            for lo, hi, label in buckets:
                if lo <= val < hi:
                    groups[label]["total"] += 1
                    if r.get("won"):
                        groups[label]["wins"] += 1
                    break
        for v in groups.values():
            v["win_rate"] = v["wins"] / v["total"] if v["total"] else 0.0
        return groups

    @staticmethod
    def _avg_pnl_by_bucket(records: list, key: str, buckets: list) -> dict:
        groups: dict[str, list] = {label: [] for _, _, label in buckets}
        for r in records:
            val = r.get(key)
            if val is None:
                continue
            val = abs(float(val))
            for lo, hi, label in buckets:
                if lo <= val < hi:
                    groups[label].append(float(r.get("pnl", 0)))
                    break
        result = {}
        for label, pnls in groups.items():
            result[label] = {
                "avg_pnl": mean(pnls) if pnls else 0.0,
                "count": len(pnls),
                "std_pnl": stdev(pnls) if len(pnls) >= 2 else 0.0,
            }
        return result

    @staticmethod
    def _compute_streaks(records: list) -> dict:
        if not records:
            return {
                "current_win_streak": 0,
                "current_loss_streak": 0,
                "longest_win_streak": 0,
                "longest_loss_streak": 0,
            }
        sorted_recs = sorted(records, key=lambda r: r.get("timestamp", 0))

        cur_win = cur_loss = 0
        max_win = max_loss = 0

        for r in sorted_recs:
            if r.get("won"):
                cur_win += 1
                cur_loss = 0
                max_win = max(max_win, cur_win)
            else:
                cur_loss += 1
                cur_win = 0
                max_loss = max(max_loss, cur_loss)

        return {
            "current_win_streak": cur_win,
            "current_loss_streak": cur_loss,
            "longest_win_streak": max_win,
            "longest_loss_streak": max_loss,
        }

    @staticmethod
    def _best_worst_hours(by_hour: dict) -> tuple:
        """Return (best_hour_info, worst_hour_info). None if no data."""
        candidates = {
            h: info for h, info in by_hour.items() if info["total"] >= 3
        }
        if not candidates:
            return None, None
        best_h = max(candidates, key=lambda h: candidates[h]["win_rate"])
        worst_h = min(candidates, key=lambda h: candidates[h]["win_rate"])
        return (
            {"hour": best_h, **candidates[best_h]},
            {"hour": worst_h, **candidates[worst_h]},
        )

    @staticmethod
    def _compute_correlation(records: list) -> dict:
        """Compute cross-asset BTC/SOL correlation within overlapping windows.

        Two records are considered 'overlapping' if their timestamps are
        within 300 seconds (5 minutes) of each other.
        """
        result = {
            "correlation_same_direction_pct": 0.0,
            "btc_leads_sol_pct": 0.0,
            "sol_leads_btc_pct": 0.0,
            "pair_count": 0,
        }

        btc_recs = sorted(
            [r for r in records if str(r.get("asset", "")).lower() in ("btc", "bitcoin")],
            key=lambda r: r.get("timestamp", 0),
        )
        sol_recs = sorted(
            [r for r in records if str(r.get("asset", "")).lower() in ("sol", "solana")],
            key=lambda r: r.get("timestamp", 0),
        )

        if not btc_recs or not sol_recs:
            return result

        pairs = []
        si = 0
        for br in btc_recs:
            bt = br.get("timestamp", 0)
            for si_start in range(si, len(sol_recs)):
                sr = sol_recs[si_start]
                st = sr.get("timestamp", 0)
                diff = abs(bt - st)
                if diff <= 300:
                    pairs.append((br, sr))
                elif st > bt + 300:
                    break

        if not pairs:
            return result

        same_dir = 0
        btc_leads = 0
        sol_leads = 0

        for br, sr in pairs:
            b_dir = str(br.get("direction", "")).lower()
            s_dir = str(sr.get("direction", "")).lower()
            if b_dir == s_dir:
                same_dir += 1
            bt = br.get("timestamp", 0)
            st = sr.get("timestamp", 0)
            # "Leads" = appeared first AND the follower's bet also won
            if bt < st and sr.get("won"):
                btc_leads += 1
            elif st < bt and br.get("won"):
                sol_leads += 1

        n = len(pairs)
        result["pair_count"] = n
        result["correlation_same_direction_pct"] = (same_dir / n * 100) if n else 0.0
        result["btc_leads_sol_pct"] = (btc_leads / n * 100) if n else 0.0
        result["sol_leads_btc_pct"] = (sol_leads / n * 100) if n else 0.0

        return result

    @staticmethod
    def _compute_paired_windows(records: list) -> dict:
        """Analyze windows where both BTC and SOL had bets."""
        windows: dict[str, list] = defaultdict(list)
        for r in records:
            # Extract the timestamp part of the slug (e.g., "1773756300")
            asset = str(r.get("asset", "")).lower()
            ts = r.get("timestamp", 0)
            # Round timestamp to 300s boundary to group same-window bets
            win_key = str(int(ts // 300 * 300))
            windows[win_key].append(r)

        paired = {k: v for k, v in windows.items() if len(v) >= 2}
        if not paired:
            return {"paired_count": 0, "both_win_pct": 0, "both_lose_pct": 0, "split_pct": 0}

        both_win = both_lose = split = 0
        for k, v in paired.items():
            all_won = all(r.get("won") for r in v)
            all_lost = all(not r.get("won") for r in v)
            if all_won:
                both_win += 1
            elif all_lost:
                both_lose += 1
            else:
                split += 1

        n = len(paired)
        return {
            "paired_count": n,
            "both_win_pct": both_win / n * 100 if n else 0,
            "both_lose_pct": both_lose / n * 100 if n else 0,
            "split_pct": split / n * 100 if n else 0,
        }

    # ------------------------------------------------------------------
    # Confidence adjustment
    # ------------------------------------------------------------------

    def _recent_win_rate(self, key: str, value: str, last_n: int = 10) -> tuple:
        """Get win rate from the LAST N bets matching key=value.
        Returns (win_rate, sample_count)."""
        matching = [r for r in reversed(self._records) if str(r.get(key, "")) == value]
        recent = matching[:last_n]
        if not recent:
            return 0.0, 0
        wins = sum(1 for r in recent if r.get("won"))
        return wins / len(recent), len(recent)

    def _recent_win_rate_by_bucket(self, key: str, value, buckets: list, last_n: int = 30) -> tuple:
        """Get win rate from recent bets falling in the same bucket as value.
        Returns (win_rate, sample_count)."""
        target_bucket = None
        val = abs(float(value)) if value is not None else 0
        for lo, hi, label in buckets:
            if lo <= val < hi:
                target_bucket = label
                break
        if not target_bucket:
            return 0.0, 0

        matching = []
        for r in reversed(self._records):
            rv = r.get(key)
            if rv is None:
                continue
            rv = abs(float(rv))
            for lo, hi, label in buckets:
                if lo <= rv < hi:
                    if label == target_bucket:
                        matching.append(r)
                    break
            if len(matching) >= last_n:
                break

        if not matching:
            return 0.0, 0
        wins = sum(1 for r in matching if r.get("won"))
        return wins / len(matching), len(matching)

    # Token price buckets for learning
    TOKEN_PRICE_BUCKETS = [
        (0.44, 0.48, "0.44-0.48"),
        (0.48, 0.50, "0.48-0.50"),
        (0.50, 0.505, "0.50-0.505"),
        (0.505, 0.52, "0.505-0.52"),
        (0.52, 0.56, "0.52+"),
    ]

    # Oracle rounds buckets
    ORACLE_ROUNDS_BUCKETS = [
        (0, 2, "0-1"),
        (2, 4, "2-3"),
        (4, 6, "4-5"),
        (6, 8, "6-7"),
        (8, 100, "8+"),
    ]

    def adjust_confidence(
        self,
        base_confidence: float,
        asset: str,
        signal_source: str,
        hour: int,
        move_usd: float,
        move_pct: float = 0.0,
        direction: str = "",
        oracle_trending: bool = False,
        others_acting: bool = False,
        token_price: float = 0.50,
        oracle_rounds: int = 0,
    ) -> float:
        """Simplified confidence adjustment — focuses on 4 proven signals.

        v5: Stripped out weak dimensions (correlation boost, others_acting,
        volatility buckets) that had <10 samples and added noise.
        Kept: recent overall WR, direction bias, hour penalty, token price.
        Added: oracle rounds, stronger penalties.

        Returns a float clamped to [0.0, 1.0].
        """
        adj = 0.0
        stats = self._stats
        min_samples = 5

        # --- 1. Recent overall win rate (strongest signal) ---
        # Use last 25 bets regardless of signal source.
        # If we're losing overall, pull everything down.
        recent_all = self._records[-25:] if len(self._records) >= 25 else self._records
        if len(recent_all) >= 10:
            recent_wr = sum(1 for r in recent_all if r.get("won")) / len(recent_all)
            if recent_wr >= 0.65:
                adj += 0.05  # hot streak — trust signals more
            elif recent_wr >= 0.55:
                adj += 0.02
            elif recent_wr < 0.40:
                adj -= 0.15  # cold streak — strong pullback
            elif recent_wr < 0.50:
                adj -= 0.08  # below breakeven

        # --- 2. Direction bias (recent last 20 for this direction) ---
        if direction:
            dir_wr, dir_n = self._recent_win_rate("direction", direction, 20)
            if dir_n >= min_samples:
                overall_wr = stats.get("overall_win_rate", 0.5)
                diff = dir_wr - overall_wr
                # Stronger multiplier — 0.35 instead of 0.20
                if abs(diff) > 0.08:
                    adj += diff * 0.35

        # --- 3. Hour-of-day penalty (lower threshold to 5 samples) ---
        hour_stats = stats.get("by_hour", {}).get(str(hour))
        if hour_stats and hour_stats["total"] >= 5:
            if hour_stats["win_rate"] < 0.35:
                adj -= 0.08  # bad hour — stronger penalty
            elif hour_stats["win_rate"] > 0.70:
                adj += 0.03

        # --- 4. Oracle rounds (data shows 4-5 is sweet spot, 6-7 is death) ---
        if oracle_rounds > 0:
            rounds_wr, rounds_n = self._recent_win_rate_by_bucket(
                "oracle_rounds", oracle_rounds, self.ORACLE_ROUNDS_BUCKETS, 20
            )
            if rounds_n >= 5:
                if rounds_wr < 0.35:
                    adj -= 0.10  # this rounds range is losing badly
                elif rounds_wr > 0.65:
                    adj += 0.04

        # --- 5. High confidence cap (kept from v2) ---
        if base_confidence >= 0.90:
            base_confidence = 0.85
            adj = min(adj, 0.0)

        result = base_confidence + adj
        return max(0.0, min(1.0, round(result, 4)))

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def is_choppy(self, last_n: int = 6) -> bool:
        """Detect if the market is in a choppy regime.

        Looks at the last N resolved bets. If directions flip frequently
        AND win rate is low, the market is chopping.
        """
        recent = self._records[-last_n:] if len(self._records) >= last_n else self._records
        if len(recent) < 4:
            return False

        # Count direction flips
        dirs = [r.get("direction", "") for r in recent]
        flips = sum(1 for i in range(1, len(dirs)) if dirs[i] != dirs[i-1] and dirs[i] and dirs[i-1])

        # Recent win rate
        wins = sum(1 for r in recent if r.get("won"))
        wr = wins / len(recent)

        # Choppy = lots of flips + bad results
        return flips >= len(recent) * 0.5 and wr < 0.45

    def get_insights(self) -> dict:
        """Return all current stats for display in the web UI."""
        with self._lock:
            result = dict(self._stats)
            result["is_choppy"] = self.is_choppy()
            # Add recent win rates for key signals
            src_wr, src_n = self._recent_win_rate("signal_source", "oracle_lock", 25)
            result["oracle_lock_recent_wr"] = {"win_rate": src_wr, "total": src_n}
            src_wr2, src_n2 = self._recent_win_rate("signal_source", "oracle+binance", 25)
            result["oracle_binance_recent_wr"] = {"win_rate": src_wr2, "total": src_n2}
            return result

    def get_records(self, last_n: int = 0) -> list[dict]:
        """Return historical records, optionally limited to last N."""
        with self._lock:
            if last_n > 0:
                return list(self._records[-last_n:])
            return list(self._records)

    def reload(self):
        """Force a full reload from disk."""
        with self._lock:
            self._load_history()
            self._rebuild_stats()

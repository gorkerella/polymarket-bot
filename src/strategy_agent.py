"""
Strategy Agent v2 — Ultra-smart autonomous evolution engine.

Features:
  - Runs 30-50 strategy variants simultaneously per window
  - Crossover breeding: combine parameters from 2 winning parents
  - Mutation: small random tweaks to explore nearby parameter space
  - Pattern analysis: tracks which parameter RANGES win, narrows search
  - Independent API verification: every bet gets checked against Polymarket
  - Continuous evolution: evaluates every 6 windows (~30 min)
  - Never stops: kills losers, breeds winners, explores randomly, forever
  - Full evolution history: every generation logged with stats
"""

import copy
import json
import os
import random
import time
import requests
from dataclasses import dataclass, field, asdict
from typing import Optional, TYPE_CHECKING, Dict, List

from loguru import logger

from .adaptive_strategy import AdaptiveStrategy, DEFAULT_PARAMS
from .strategy import TradeSignal
from .market_manager import BtcMarket
from .price_feed import PriceUpdate

if TYPE_CHECKING:
    from .oracle_reader import ChainlinkOracle
    from .data_streams import DataStreamsReader
    from .outcome_cache import OutcomeCache
    from .market_regime import MarketRegimeDetector

DATA_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data")
AGENT_FILE = os.path.join(DATA_DIR, "agent_state.json")
AGENT_BACKUP_FILE = os.path.join(DATA_DIR, "agent_state.backup.json")
AGENT_BETS_FILE = os.path.join(DATA_DIR, "agent_bets.jsonl")
AGENT_HISTORY_FILE = os.path.join(DATA_DIR, "agent_evolution_history.jsonl")
WINDOW_LOG_FILE = os.path.join(DATA_DIR, "window_log.jsonl")
GAMMA_API = "https://gamma-api.polymarket.com"
HEADERS = {"User-Agent": "Mozilla/5.0"}


@dataclass
class AgentBet:
    strategy_name: str
    slug: str
    direction: str
    token_price: float
    bet_size: float
    window_end: float
    confidence: float
    move_pct: float
    placed_at: float = field(default_factory=time.time)
    resolved: bool = False
    won: Optional[bool] = None
    pnl: float = 0.0
    actual_outcome: Optional[str] = None
    confirmed: bool = False
    # Rich context — saved with every bet for analysis
    btc_price: float = 0.0
    oracle_open: float = 0.0
    oracle_close: float = 0.0
    regime: str = ""
    hour_utc: int = 0
    volatility: str = ""
    is_recommended: bool = False  # Was this the live-recommended strategy?


PARAM_RANGES = {
    "token_price_min": (0.0, 0.52),
    "token_price_max": (0.46, 0.60),
    "move_pct_min": (0.0, 0.15),
    "move_pct_max": (0.03, 5.0),
    "timing_start": (5, 280),
    "timing_end": (1, 60),
    "oracle_min_cert": (0.50, 0.95),
    "bet_size": (10.0, 30.0),
    "binance_min_move_usd": (0.0, 100.0),
    "binance_disagree_threshold": (3.0, 100.0),
    "skip_oracle_avg_move_lt": (0.0, 20.0),
    "velocity_lookback": (5, 30),
    "max_volatility_pct": (0.02, 1.0),
    "min_volatility_pct": (0.0, 0.10),
    "min_consistent_ticks": (3, 15),
    "max_spread_usd": (10.0, 200.0),
    "min_exchanges_agree": (0, 4),
}

DIRECTION_SOURCES = ["oracle", "binance", "either", "both_agree", "consensus"]


class StrategyAgent:

    MAX_STRATEGIES = 50
    MIN_STRATEGIES = 20
    EVAL_INTERVAL = 20         # Every 20 windows (~100 min) — enough data to judge
    MIN_BETS_TO_JUDGE = 8      # Need enough bets for statistical kill decisions
    MIN_BETS_TO_BREED = 5      # Need enough bets to be breeding stock
    ZERO_BET_KILL_WINDOWS = 15 # Kill strategies with 0 bets after this many windows
    MUTATION_RATE = 0.35
    MUTATION_STRENGTH = 0.20
    CROSSOVER_RATE = 0.4

    @staticmethod
    def _binomial_p_value(wins: int, n: int, p0: float = 0.5) -> float:
        """P-value: probability of >= wins successes if true rate is p0."""
        from math import comb
        return sum(comb(n, k) * p0**k * (1-p0)**(n-k) for k in range(wins, n+1))

    @staticmethod
    def _wilson_ci(wins: int, n: int, z: float = 1.96) -> tuple:
        """Wilson score 95% confidence interval for win rate."""
        from math import sqrt
        if n == 0:
            return (0.0, 1.0)
        p_hat = wins / n
        denom = 1 + z**2/n
        center = (p_hat + z**2/(2*n)) / denom
        margin = z * sqrt((p_hat*(1-p_hat) + z**2/(4*n))/n) / denom
        return (max(0, center - margin), min(1, center + margin))

    def _score_strategy(self, strat) -> float:
        """Score a strategy using statistical rigor.
        Higher = better. Negative = should be killed."""
        if strat.total_bets == 0:
            return 0.0  # Neutral — hasn't traded yet

        n = strat.total_bets
        w = strat.wins

        # Wilson lower bound — conservative estimate of true win rate
        ci_low, ci_high = self._wilson_ci(w, n)

        # P-value vs 50% (coin flip)
        p_val = self._binomial_p_value(w, n)

        # Score components:
        # 1. P&L (direct profitability)
        pnl_score = strat.total_pnl

        # 2. Statistical edge (Wilson lower bound - 0.50) * bet_count
        #    Positive = likely better than random, negative = likely worse
        edge_score = (ci_low - 0.50) * n * 20  # Scale factor

        # 3. Volume bonus — strategies that fire often are more useful
        volume_bonus = min(n * 0.5, 15)  # Cap at 15 points

        # 4. Penalty for strategies that just won't fire (0 bets after many windows)
        if n == 0:
            return -5.0

        return pnl_score + edge_score + volume_bonus

    def __init__(self, data_streams=None, outcome_cache=None,
                 multi_exchange=None, pyth=None, regime_detector=None):
        self.data_streams = data_streams
        self.outcome_cache = outcome_cache
        self.multi_exchange = multi_exchange
        self.pyth = pyth
        self.regime_detector: Optional["MarketRegimeDetector"] = regime_detector
        self.strategies: Dict[str, AdaptiveStrategy] = {}
        self.bets: List[AgentBet] = []
        self._window_count: int = 0
        self._last_eval_window: int = 0
        self._current_slug: Optional[str] = None
        self._generation: int = 0
        self._log: List[dict] = []
        self._total_strategies_created: int = 0
        self._total_strategies_killed: int = 0
        self._evolution_history: List[dict] = []
        self._last_api_check: Dict[str, float] = {}

        # Pattern tracking: what parameter ranges produce wins?
        self._winning_params: List[dict] = []

        # Stats — tracked from bets, never recalculated from strategies
        # so killed strategies' contributions aren't lost
        self.total_pnl: float = 0.0
        self.total_wins: int = 0
        self.total_losses: int = 0

        # Balance tracking
        self.starting_balance: float = 10000.0
        self.balance: float = 10000.0

        # Killed strategy stats accumulator — preserves stats from killed strategies
        self._killed_pnl: float = 0.0
        self._killed_wins: int = 0
        self._killed_losses: int = 0

        # Live trading — agent recommends one strategy for the dashboard
        self._active_strategy: Optional[str] = None
        self._active_since: float = 0
        self._switch_history: List[dict] = []
        self._last_recommendation_check: float = 0
        self._fallback_strategy: Optional[AdaptiveStrategy] = None
        self._logged_windows: set = set()  # Track which windows we've logged

        os.makedirs(DATA_DIR, exist_ok=True)
        self._load_state()

        # Bootstrap regime detector with historical bet data
        if self.regime_detector:
            self._bootstrap_regime()

        if not self.strategies:
            self._seed_initial_population()

    def _bootstrap_regime(self):
        """Feed historical bet data into regime detector if it has no data yet."""
        if not self.regime_detector or self.regime_detector._windows:
            return  # Already has data (loaded from disk)
        if not os.path.isfile(AGENT_BETS_FILE):
            return
        try:
            bets = []
            with open(AGENT_BETS_FILE, "r", encoding="utf-8") as f:
                for line in f:
                    if line.strip():
                        bets.append(json.loads(line))
            resolved = [b for b in bets if b.get("resolved") and b.get("actual_outcome")]
            if resolved:
                self.regime_detector.feed_historical(resolved)
                logger.info(f"[AGENT] Bootstrapped regime with {len(resolved)} historical bets")
        except Exception as e:
            logger.warning(f"[AGENT] Regime bootstrap failed: {e}")

    # ------------------------------------------------------------------
    # Seeding
    # ------------------------------------------------------------------

    def _seed_initial_population(self):
        """Seed with data-proven approaches + diverse random exploration.

        Data insights from 971 bets across all strategies:
        - Down direction: 62% WR vs Up 47% — massive edge
        - Token price 0.45-0.48: 100% WR (64/64 wins)
        - Hour 23 UTC: 92.5% WR (136/147), Hours 15-18,22: <40% WR
        - Confidence >= 0.77: 72%+ WR, confidence 0.65: 10% WR (toxic)
        - Both_agree direction source: strongest across agent
        - Early entry (50-200s) outperforms late sniping (3-25s)
        - $20-27 bet sizing optimal, $10-12 worst
        - Large negative moves (<-10%) = 77% WR
        """

        seeds = [
            # === DATA-PROVEN WINNERS ===

            # #1: The goldmine — token price 0.45-0.48 was 100% WR
            {"name": "price_goldmine", "token_price_min": 0.44, "token_price_max": 0.485,
             "timing_start": 200, "timing_end": 5, "oracle_min_cert": 0.60,
             "direction_source": "both_agree", "bet_size": 25.0,
             "require_binance_agree": True},

            # #2: High confidence crusher — conf >= 0.83 was 87% WR
            {"name": "high_conf", "token_price_max": 0.52,
             "timing_start": 60, "timing_end": 3, "oracle_min_cert": 0.83,
             "direction_source": "oracle", "bet_size": 25.0,
             "require_oracle_trend_agree": True},

            # #3: Both agree + early entry — top agent pattern
            {"name": "agree_early", "token_price_max": 0.52,
             "timing_start": 200, "timing_end": 30, "oracle_min_cert": 0.70,
             "direction_source": "both_agree", "bet_size": 22.0,
             "require_binance_agree": True},

            # #4: Both agree + mid timing (50-33s was 69% WR)
            {"name": "agree_mid", "token_price_max": 0.52,
             "timing_start": 55, "timing_end": 25, "oracle_min_cert": 0.70,
             "direction_source": "both_agree", "bet_size": 20.0},

            # #5: V5 proven — oracle+binance at 24-25s (57-58% WR, huge volume)
            {"name": "v5_proven", "token_price_max": 0.505,
             "timing_start": 25, "timing_end": 11, "oracle_min_cert": 0.70,
             "direction_source": "oracle", "bet_size": 20.0,
             "require_binance_agree": True},

            # #6: Velocity snipe — short window, strong signal (was 71% WR)
            {"name": "velocity_snipe", "timing_start": 15, "timing_end": 3,
             "direction_source": "oracle", "oracle_min_cert": 0.80,
             "use_velocity": True, "velocity_lookback": 10, "bet_size": 22.0},

            # #7: Large move catcher — big negative moves = 77% WR
            {"name": "big_move", "move_pct_min": 0.10, "move_pct_max": 999.0,
             "timing_start": 120, "timing_end": 5, "oracle_min_cert": 0.65,
             "direction_source": "both_agree", "bet_size": 20.0,
             "binance_min_move_usd": 30.0},

            # #8: Hour filter — avoid death hours (15-18, 22), play safe hours
            {"name": "safe_hours", "token_price_max": 0.52,
             "timing_start": 120, "timing_end": 5, "oracle_min_cert": 0.70,
             "direction_source": "both_agree", "bet_size": 22.0,
             "use_hour_filter": True, "bad_hours": [1, 10, 15, 16, 17, 18, 22]},

            # #9: Small moves stable — move < 0.10% was 67% WR in V5
            {"name": "small_stable", "token_price_min": 0.47, "token_price_max": 0.505,
             "move_pct_max": 0.10, "timing_start": 30, "timing_end": 10,
             "oracle_min_cert": 0.75, "direction_source": "both_agree",
             "require_binance_agree": True, "bet_size": 20.0},

            # #10: Wide early explorer — 222-45s timing range was 71% WR
            {"name": "wide_early", "token_price_max": 0.55,
             "timing_start": 250, "timing_end": 40, "oracle_min_cert": 0.65,
             "direction_source": "both_agree", "bet_size": 18.0},

            # #11: Oracle certainty wall — only when oracle is extremely sure
            {"name": "oracle_wall", "oracle_min_cert": 0.88,
             "timing_start": 25, "timing_end": 1, "direction_source": "oracle",
             "bet_size": 27.0, "token_price_max": 0.52,
             "require_oracle_trend_agree": True, "skip_oracle_rounds_6_7": True},

            # #12: Consensus + exchanges agree
            {"name": "multi_agree", "timing_start": 60, "timing_end": 5,
             "direction_source": "consensus", "oracle_min_cert": 0.65,
             "min_exchanges_agree": 2, "use_spread_filter": True,
             "max_spread_usd": 50.0, "bet_size": 20.0, "token_price_max": 0.52},
        ]

        for s in seeds:
            self._create_strategy(s)

        # Random exploration
        for i in range(self.MAX_STRATEGIES - len(seeds)):
            self._create_strategy(self._random_params(f"explore_{i}"))

        self._log_action("init", f"Seeded {len(self.strategies)} strategies (gen 0)")

    def _create_strategy(self, params: dict) -> AdaptiveStrategy:
        name = params.get("name", f"g{self._generation}_{self._total_strategies_created}")
        params["name"] = name
        strat = AdaptiveStrategy(params, data_streams=self.data_streams,
                                  multi_exchange=self.multi_exchange, pyth=self.pyth)
        self.strategies[name] = strat
        self._total_strategies_created += 1
        return strat

    # ------------------------------------------------------------------
    # Parameter generation
    # ------------------------------------------------------------------

    def _random_params(self, name: str) -> dict:
        """Generate random params biased toward FIRING often (data collection).
        Most filters default OFF so strategies actually place bets."""
        params = {"name": name}

        # Core params — biased toward permissive ranges
        params["token_price_min"] = round(random.uniform(0.0, 0.48), 3)
        params["token_price_max"] = round(random.uniform(0.50, 0.58), 3)
        params["move_pct_min"] = 0.0  # Almost always 0 — let strategies fire
        params["move_pct_max"] = round(random.choice([0.10, 0.20, 0.50, 1.0, 5.0, 999.0]), 3)
        params["timing_start"] = random.choice([25, 60, 120, 180, 250, 280])
        params["timing_end"] = random.randint(1, max(3, params["timing_start"] // 5))
        params["oracle_min_cert"] = round(random.choice([0.55, 0.60, 0.65, 0.70, 0.75, 0.80]), 2)
        params["bet_size"] = round(random.choice([12.0, 15.0, 18.0, 20.0, 22.0, 25.0]), 1)
        params["binance_min_move_usd"] = round(random.choice([0.0, 0.0, 0.0, 10.0, 30.0, 50.0]), 1)
        params["binance_disagree_threshold"] = round(random.uniform(5.0, 80.0), 1)

        # Less important params — use defaults from PARAM_RANGES
        for key in ["skip_oracle_avg_move_lt", "velocity_lookback", "max_volatility_pct",
                     "min_volatility_pct", "min_consistent_ticks", "max_spread_usd", "min_exchanges_agree"]:
            lo, hi = PARAM_RANGES[key]
            if isinstance(lo, float):
                params[key] = round(random.uniform(lo, hi), 3)
            else:
                params[key] = random.randint(lo, hi)

        self._fix_constraints(params)

        # Direction source — weighted toward proven winners
        params["direction_source"] = random.choice([
            "oracle", "oracle", "both_agree", "both_agree", "both_agree",
            "either", "binance", "consensus",
        ])
        params["use_oracle"] = params["direction_source"] not in ("binance",)
        params["require_binance_agree"] = random.choice([True, True, False])

        # Most advanced filters OFF by default — strategies should FIRE
        params["require_oracle_trend_agree"] = random.choice([True, False, False])
        params["skip_oracle_rounds_6_7"] = random.choice([True, False])
        params["use_velocity"] = random.choice([False, False, False, True])
        params["require_acceleration"] = False
        params["use_volatility_filter"] = random.choice([False, False, False, True])
        params["use_consistency"] = False
        params["use_spread_filter"] = False
        params["use_hour_filter"] = random.choice([False, False, False, True])
        params["use_prev_window"] = random.choice([False, False, False, True])
        if params["use_prev_window"]:
            params["prev_window_mode"] = random.choice(["momentum", "reversal"])
        if params["use_hour_filter"]:
            params["bad_hours"] = random.sample(list(range(24)), random.randint(1, 4))
        params["reduced_bet"] = round(params["bet_size"] * 0.7, 1)
        params["loss_streak_reduce"] = 3
        params["loss_streak_pause"] = 5
        params["cooldown_windows"] = random.randint(1, 3)
        return params

    def _mutate_params(self, parent: dict, name: str) -> dict:
        params = copy.deepcopy(parent)
        params["name"] = name

        for key, (lo, hi) in PARAM_RANGES.items():
            if random.random() < self.MUTATION_RATE:
                rng = hi - lo
                delta = rng * self.MUTATION_STRENGTH * random.uniform(-1, 1)
                if isinstance(lo, float):
                    params[key] = round(max(lo, min(hi, params.get(key, lo) + delta)), 3)
                else:
                    params[key] = max(lo, min(hi, int(params.get(key, lo) + delta)))

        # Random boolean/enum flips
        if random.random() < 0.1:
            params["require_binance_agree"] = not params.get("require_binance_agree", False)
        if random.random() < 0.1:
            params["use_velocity"] = not params.get("use_velocity", False)
        if random.random() < 0.08:
            params["direction_source"] = random.choice(DIRECTION_SOURCES)
            params["use_oracle"] = params["direction_source"] != "binance"

        self._fix_constraints(params)
        return params

    def _crossover_params(self, parent_a: dict, parent_b: dict, name: str) -> dict:
        """Combine parameters from two winning parents."""
        params = {"name": name}
        for key in PARAM_RANGES:
            # 50/50 chance of inheriting from either parent
            if random.random() < 0.5:
                params[key] = parent_a.get(key, DEFAULT_PARAMS.get(key))
            else:
                params[key] = parent_b.get(key, DEFAULT_PARAMS.get(key))

        # Booleans/enums: inherit from the better parent (a) more often
        for bkey in ["require_binance_agree", "require_oracle_trend_agree", "skip_oracle_rounds_6_7",
                      "use_velocity", "use_oracle", "direction_source"]:
            params[bkey] = parent_a.get(bkey) if random.random() < 0.6 else parent_b.get(bkey)

        # Small mutation on top of crossover
        for key, (lo, hi) in PARAM_RANGES.items():
            if random.random() < 0.15:
                rng = hi - lo
                delta = rng * 0.1 * random.uniform(-1, 1)
                if isinstance(lo, float):
                    params[key] = round(max(lo, min(hi, params[key] + delta)), 3)
                else:
                    params[key] = max(lo, min(hi, int(params[key] + delta)))

        self._fix_constraints(params)
        return params

    def _smart_params(self, name: str) -> dict:
        """Generate params biased toward ranges that have won before."""
        if len(self._winning_params) < 5:
            return self._random_params(name)

        # Pick a random winning param set and mutate it heavily
        base = random.choice(self._winning_params)
        params = copy.deepcopy(base)
        params["name"] = name

        for key, (lo, hi) in PARAM_RANGES.items():
            if random.random() < 0.5:
                rng = hi - lo
                delta = rng * 0.25 * random.uniform(-1, 1)
                if isinstance(lo, float):
                    params[key] = round(max(lo, min(hi, params.get(key, lo) + delta)), 3)
                else:
                    params[key] = max(lo, min(hi, int(params.get(key, lo) + delta)))

        self._fix_constraints(params)
        return params

    @staticmethod
    def _fix_constraints(params: dict):
        if params.get("token_price_min", 0) >= params.get("token_price_max", 1):
            params["token_price_min"], params["token_price_max"] = params["token_price_max"], params["token_price_min"]
        if params.get("timing_end", 3) >= params.get("timing_start", 25):
            params["timing_end"] = max(3, params["timing_start"] - 5)
        if params.get("move_pct_min", 0) >= params.get("move_pct_max", 1):
            params["move_pct_min"], params["move_pct_max"] = params["move_pct_max"], params["move_pct_min"]

    # ------------------------------------------------------------------
    # Main tick
    # ------------------------------------------------------------------

    def on_price_update(self, update: PriceUpdate, market: Optional[BtcMarket]):
        if market and market.slug != self._current_slug:
            self._current_slug = market.slug
            self._window_count += 1

        for strat in list(self.strategies.values()):
            strat.on_price_update(update, market)

    def check_signals(self, market: BtcMarket, seconds_until_close: float,
                      oracle=None, oracle_open: float = 0, oracle_close: float = 0,
                      ds_close: float = 0):
        self._resolve_pending(oracle_close, oracle_open, ds_close)

        # Log every window once (full market snapshot for data collection)
        if market.slug not in self._logged_windows and seconds_until_close <= 280:
            self._logged_windows.add(market.slug)
            self._log_window(market, oracle_open, oracle_close, ds_close)

        for name, strat in list(self.strategies.items()):
            if strat._fired:
                continue
            bet_key = f"{market.slug}_{name}"
            if any(b.slug == bet_key for b in self.bets if not b.resolved):
                continue

            signal = strat.get_signal(market, seconds_until_close, oracle)
            if signal:
                # Capture full market context with every bet
                from datetime import datetime, timezone as tz
                rd = self.regime_detector.get_regime_data() if self.regime_detector else {}
                bet = AgentBet(
                    strategy_name=name, slug=bet_key,
                    direction=signal.direction, token_price=signal.token_price,
                    bet_size=signal.bet_size_usdc, window_end=market.window_end,
                    confidence=signal.confidence, move_pct=signal.move_pct,
                    btc_price=strat._ticks[-1][1] if strat._ticks else 0,
                    oracle_open=oracle_open, oracle_close=oracle_close,
                    regime=rd.get("regime", ""),
                    hour_utc=datetime.now(tz.utc).hour,
                    volatility=rd.get("volatility", ""),
                    is_recommended=(name == self._active_strategy),
                )
                self.bets.append(bet)
                self._append_bet(bet)

    # ------------------------------------------------------------------
    # Resolution with independent API verification
    # ------------------------------------------------------------------

    def _resolve_pending(self, oracle_close: float, oracle_open: float, ds_close: float):
        now = time.time()
        any_resolved = False

        for bet in self.bets:
            if bet.resolved and bet.confirmed:
                continue

            # Resolved but not confirmed — verify via API
            if bet.resolved and not bet.confirmed:
                # Check cache first
                if self.outcome_cache and self.outcome_cache.is_confirmed(bet.slug):
                    correct = self.outcome_cache.get_outcome(bet.slug, bet.window_end)
                    if correct:
                        if correct != bet.actual_outcome:
                            self._correct_bet(bet, correct)
                        bet.confirmed = True
                        any_resolved = True
                    continue

                # Independent API check (throttled)
                if now - self._last_api_check.get(bet.slug, 0) < 20:
                    continue
                self._last_api_check[bet.slug] = now
                api_outcome = self._fetch_outcome(bet.slug)
                if api_outcome:
                    if api_outcome != bet.actual_outcome:
                        self._correct_bet(bet, api_outcome)
                    bet.confirmed = True
                    any_resolved = True
                    if self.outcome_cache:
                        self.outcome_cache.correct_outcome(bet.slug, api_outcome)
                continue

            if bet.resolved:
                continue
            if now < bet.window_end + 3:
                continue

            # Get outcome
            outcome = None
            if self.outcome_cache:
                outcome = self.outcome_cache.get_outcome(
                    bet.slug, bet.window_end,
                    fallback_close=ds_close or oracle_close,
                    fallback_open=oracle_open,
                )
            elif oracle_close and oracle_open and oracle_close != oracle_open:
                outcome = "Up" if oracle_close > oracle_open else "Down"

            if not outcome:
                continue

            bet.actual_outcome = outcome
            bet.won = (outcome == bet.direction)
            bet.pnl = round(bet.bet_size * (1.0 / bet.token_price - 1.0) if bet.won else -bet.bet_size, 2)
            bet.resolved = True
            any_resolved = True

            if bet.won:
                self.total_wins += 1
            else:
                self.total_losses += 1
            self.total_pnl = round(self.total_pnl + bet.pnl, 2)
            self.balance = round(self.starting_balance + self.total_pnl, 2)

            # Feed to strategy
            strat = self.strategies.get(bet.strategy_name)
            if strat:
                strat.record_result(bet.won, bet.pnl, {
                    "slug": bet.slug, "direction": bet.direction,
                    "token_price": bet.token_price, "won": bet.won, "pnl": bet.pnl,
                })

                # Track winning params for smart generation
                if bet.won and strat.win_rate >= 55 and strat.total_bets >= 3:
                    self._winning_params.append(copy.deepcopy(strat.params))
                    if len(self._winning_params) > 100:
                        self._winning_params = self._winning_params[-100:]

            # Feed strategy-condition matrix
            if self.regime_detector:
                from datetime import datetime, timezone
                hour = datetime.now(timezone.utc).hour
                rd = self.regime_detector.get_regime_data()
                self.regime_detector.record_strategy_result(
                    strategy_name=bet.strategy_name,
                    won=bet.won, pnl=bet.pnl,
                    regime=rd.get("regime", "neutral"),
                    hour=hour,
                    volatility=rd.get("volatility", "normal"),
                )

        # Save state after any resolutions so strategy stats survive restarts
        if any_resolved:
            self._save_all_bets()
            self._save_state()

        # Evolution check
        if self._window_count - self._last_eval_window >= self.EVAL_INTERVAL:
            self._evolve()
            self._last_eval_window = self._window_count

    def _correct_bet(self, bet: AgentBet, correct_outcome: str):
        old_won = bet.won
        old_pnl = bet.pnl
        bet.actual_outcome = correct_outcome
        bet.won = (correct_outcome == bet.direction)
        bet.pnl = round(bet.bet_size * (1.0 / bet.token_price - 1.0) if bet.won else -bet.bet_size, 2)

        self.total_pnl = round(self.total_pnl - old_pnl + bet.pnl, 2)
        self.balance = round(self.starting_balance + self.total_pnl, 2)
        if old_won and not bet.won:
            self.total_wins -= 1
            self.total_losses += 1
        elif not old_won and bet.won:
            self.total_losses -= 1
            self.total_wins += 1

        strat = self.strategies.get(bet.strategy_name)
        if strat:
            strat.total_pnl = round(strat.total_pnl - old_pnl + bet.pnl, 2)
            if old_won and not bet.won:
                strat.wins -= 1
                strat.losses += 1
            elif not old_won and bet.won:
                strat.losses -= 1
                strat.wins += 1

        self._log_action("correct", f"{bet.strategy_name}: was {'W' if old_won else 'L'} now {'W' if bet.won else 'L'}")

    def _fetch_outcome(self, slug: str) -> Optional[str]:
        # Strip strategy suffix — extract base polymarket slug
        # Agent slugs are like: btc-updown-5m-1234567890_strategy_name
        # Find the last occurrence of a known market pattern
        base = slug
        # Split on btc-updown or sol-updown pattern and reconstruct
        import re
        match = re.match(r'((?:btc|sol)-updown-5m-\d+)', slug)
        if match:
            base = match.group(1)
        else:
            # Fallback: strip everything after the timestamp
            parts = slug.split('_')
            # Reconstruct: btc-updown-5m-TIMESTAMP
            for i, p in enumerate(parts):
                if p.isdigit() and len(p) >= 10:
                    base = '_'.join(parts[:i+1])
                    # Fix: the slug uses hyphens not underscores
                    break
        try:
            r = requests.get(f"{GAMMA_API}/markets", params={"slug": base},
                             headers=HEADERS, timeout=5)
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

    # ------------------------------------------------------------------
    # Evolution engine
    # ------------------------------------------------------------------

    def _evolve(self):
        self._generation += 1

        # Rank by statistical score
        ranked = []
        for name, strat in self.strategies.items():
            score = self._score_strategy(strat)
            ci_low, ci_high = self._wilson_ci(strat.wins, strat.total_bets) if strat.total_bets > 0 else (0, 1)
            p_val = self._binomial_p_value(strat.wins, strat.total_bets) if strat.total_bets > 0 else 1.0
            ranked.append({
                "name": name, "score": score, "strat": strat,
                "ci_low": ci_low, "ci_high": ci_high, "p_val": p_val,
            })

        ranked.sort(key=lambda x: x["score"], reverse=True)

        # Log generation stats — full snapshot of all strategies
        gen_stats = {
            "generation": self._generation,
            "timestamp": time.strftime("%Y-%m-%d %H:%M:%S"),
            "active": len(self.strategies),
            "total_bets": self.total_wins + self.total_losses,
            "total_pnl": self.total_pnl,
            "top_3": [{"name": r["name"], "bets": r["strat"].total_bets,
                        "wr": r["strat"].win_rate, "pnl": r["strat"].total_pnl}
                       for r in ranked[:3]],
            "all_strategies": [{"name": r["name"], "bets": r["strat"].total_bets,
                                 "wins": r["strat"].wins, "losses": r["strat"].losses,
                                 "wr": round(r["strat"].win_rate, 1),
                                 "pnl": r["strat"].total_pnl, "score": round(r["score"], 1)}
                                for r in ranked],
        }
        self._evolution_history.append(gen_stats)
        self._append_evolution_history(gen_stats)

        # Kill underperformers using statistical scoring
        killed = []
        alive = dict(self.strategies)
        for r in reversed(ranked):
            if len(alive) <= self.MIN_STRATEGIES:
                break
            s = r["strat"]
            should_kill = False

            # Kill strategies that never fire (0 bets after enough windows)
            if s.total_bets == 0 and self._window_count > self.ZERO_BET_KILL_WINDOWS:
                should_kill = True  # Never fires — waste of slot

            # Kill statistically bad strategies (need enough data to judge)
            elif s.total_bets >= self.MIN_BETS_TO_JUDGE:
                ci_low = r.get("ci_low", 0.5)
                if s.total_bets >= 15 and ci_low < 0.40:
                    should_kill = True  # Statistically proven bad
                elif s.total_bets >= 10 and s.total_pnl < -30:
                    should_kill = True  # Losing real money
                elif s.total_bets >= 20 and s.win_rate < 45:
                    should_kill = True  # Sustained underperformance
                elif r["score"] < -20:
                    should_kill = True  # Composite score terrible

            if should_kill:
                killed.append(r["name"])
                del alive[r["name"]]
                self._total_strategies_killed += 1

        # Archive killed strategies with full params + stats, then remove
        for k in killed:
            strat = self.strategies.get(k)
            if strat:
                self._killed_pnl = round(self._killed_pnl + strat.total_pnl, 2)
                self._killed_wins += strat.wins
                self._killed_losses += strat.losses
                self._archive_killed_strategy(strat, self._generation)
            self.strategies.pop(k, None)

        if killed:
            self._log_action("kill", f"Killed {len(killed)}: {', '.join(killed[:5])}")

        # Top performers for breeding — need real data, not noise
        top = [r for r in ranked if r["name"] in self.strategies and r["strat"].total_bets >= self.MIN_BETS_TO_BREED]
        top_params = [r["strat"].params for r in top[:5]]

        # Spawn new strategies to fill population
        spawned = 0
        while len(self.strategies) < self.MAX_STRATEGIES:
            n = f"g{self._generation}_{self._total_strategies_created}"

            if len(top_params) >= 2 and random.random() < self.CROSSOVER_RATE:
                # Crossover: combine two winners
                a, b = random.sample(top_params[:5], 2)
                params = self._crossover_params(a, b, n)
                self._create_strategy(params)
                spawned += 1
            elif top_params and random.random() < 0.4:
                # Mutation: tweak a winner
                parent = random.choice(top_params[:3])
                params = self._mutate_params(parent, n)
                self._create_strategy(params)
                spawned += 1
            elif random.random() < 0.3:
                # Smart: bias toward proven winning ranges
                params = self._smart_params(n)
                self._create_strategy(params)
                spawned += 1
            else:
                # Random: pure exploration
                params = self._random_params(n)
                self._create_strategy(params)
                spawned += 1

        if spawned:
            self._log_action("evolve",
                f"Gen {self._generation}: killed {len(killed)}, spawned {spawned}, "
                f"pop={len(self.strategies)}, best={ranked[0]['name'] if ranked else '?'} "
                f"P&L=${ranked[0]['strat'].total_pnl:+.2f}" if ranked else "")

        # Recalculate totals from living strategies + accumulated killed stats
        self.total_pnl = round(sum(s.total_pnl for s in self.strategies.values()) + self._killed_pnl, 2)
        self.total_wins = sum(s.wins for s in self.strategies.values()) + self._killed_wins
        self.total_losses = sum(s.losses for s in self.strategies.values()) + self._killed_losses
        self.balance = round(self.starting_balance + self.total_pnl, 2)

        # Update evolution history entry with killed/spawned details
        if gen_stats:
            gen_stats["killed"] = killed
            gen_stats["spawned"] = spawned
            gen_stats["total_pnl"] = self.total_pnl

        self._save_all_bets()
        self._cleanup_old_bets()
        self._save_state()

    # ------------------------------------------------------------------
    # Persistence
    # ------------------------------------------------------------------

    def _log_action(self, action_type: str, message: str):
        self._log.append({
            "time": time.strftime("%H:%M:%S"),
            "gen": self._generation,
            "type": action_type,
            "message": message,
            "strategies": len(self.strategies),
            "total_bets": self.total_wins + self.total_losses,
            "pnl": self.total_pnl,
        })
        if len(self._log) > 300:
            self._log = self._log[-300:]

    def _append_bet(self, bet: AgentBet):
        try:
            with open(AGENT_BETS_FILE, "a", encoding="utf-8") as f:
                f.write(json.dumps(asdict(bet), default=str) + "\n")
        except OSError as e:
            logger.error(f"[AGENT] Bet save failed: {e}")

    def _save_all_bets(self):
        """Rewrite all bets with current resolved state."""
        try:
            with open(AGENT_BETS_FILE, "w", encoding="utf-8") as f:
                for bet in self.bets:
                    f.write(json.dumps(asdict(bet), default=str) + "\n")
        except OSError as e:
            logger.error(f"[AGENT] Full bet save failed: {e}")

    def _cleanup_old_bets(self):
        """Archive old resolved+confirmed bets to separate file, keep recent in memory."""
        now = time.time()
        cutoff = now - 86400  # Keep last 24 hours in memory
        old = [b for b in self.bets if b.placed_at <= cutoff and b.confirmed]
        if old:
            # Append to archive file (never deleted, full history)
            archive_path = os.path.join(DATA_DIR, "agent_bets_archive.jsonl")
            try:
                with open(archive_path, "a", encoding="utf-8") as f:
                    for bet in old:
                        f.write(json.dumps(asdict(bet), default=str) + "\n")
                logger.info(f"[AGENT] Archived {len(old)} old bets to agent_bets_archive.jsonl")
            except OSError as e:
                logger.error(f"[AGENT] Archive failed: {e}")
                return  # Don't remove from memory if archive failed
            self.bets = [b for b in self.bets if b.placed_at > cutoff or not b.confirmed]

    def _log_window(self, market: BtcMarket, oracle_open: float, oracle_close: float, ds_close: float):
        """Log every market window with full context — massive data collection."""
        from datetime import datetime, timezone as tz
        rd = self.regime_detector.get_regime_data() if self.regime_detector else {}
        btc_price = 0
        for strat in self.strategies.values():
            if strat._ticks:
                btc_price = strat._ticks[-1][1]
                break
        entry = {
            "timestamp": time.time(),
            "time": time.strftime("%Y-%m-%d %H:%M:%S"),
            "slug": market.slug,
            "window_end": market.window_end,
            "hour_utc": datetime.now(tz.utc).hour,
            "btc_price": btc_price,
            "oracle_open": oracle_open,
            "oracle_close": oracle_close,
            "ds_close": ds_close,
            "up_price": market.up_price,
            "down_price": market.down_price,
            "regime": rd.get("regime", ""),
            "volatility": rd.get("volatility", ""),
            "momentum": rd.get("momentum", 0),
            "flip_rate": rd.get("flip_rate", 0),
            "btc_trend_dir": rd.get("btc_trend_dir", ""),
            "btc_trend_pct": rd.get("btc_trend_pct", 0),
            "bull_score": rd.get("bull_score", 0),
            "bear_score": rd.get("bear_score", 0),
            "chop_score": rd.get("chop_score", 0),
            "strategies_fired": sum(1 for s in self.strategies.values() if s._fired),
            "active_strategy": self._active_strategy or "",
            "generation": self._generation,
        }
        try:
            with open(WINDOW_LOG_FILE, "a", encoding="utf-8") as f:
                f.write(json.dumps(entry, default=str) + "\n")
        except OSError:
            pass

    def _archive_killed_strategy(self, strat: AdaptiveStrategy, generation: int):
        """Save a killed strategy's full params + stats to disk. Never lost."""
        archive = {
            "name": strat.name,
            "killed_at_gen": generation,
            "killed_at": time.strftime("%Y-%m-%d %H:%M:%S"),
            "window_count": self._window_count,
            "wins": strat.wins,
            "losses": strat.losses,
            "total_bets": strat.total_bets,
            "win_rate": strat.win_rate,
            "total_pnl": strat.total_pnl,
            "roi": strat.roi,
            "per_bet": strat.per_bet,
            "params": strat.params,
        }
        path = os.path.join(DATA_DIR, "killed_strategies.jsonl")
        try:
            with open(path, "a", encoding="utf-8") as f:
                f.write(json.dumps(archive, default=str) + "\n")
        except OSError:
            pass

    def _append_evolution_history(self, entry: dict):
        try:
            with open(AGENT_HISTORY_FILE, "a", encoding="utf-8") as f:
                f.write(json.dumps(entry, default=str) + "\n")
        except OSError:
            pass

    def _save_state(self):
        state = {
            "generation": self._generation,
            "window_count": self._window_count,
            "last_eval_window": self._last_eval_window,
            "total_strategies_created": self._total_strategies_created,
            "total_strategies_killed": self._total_strategies_killed,
            "total_pnl": self.total_pnl,
            "total_wins": self.total_wins,
            "total_losses": self.total_losses,
            "starting_balance": self.starting_balance,
            "balance": self.balance,
            "killed_pnl": self._killed_pnl,
            "killed_wins": self._killed_wins,
            "killed_losses": self._killed_losses,
            "active_strategies": len(self.strategies),
            "strategies": {name: strat.to_dict() for name, strat in self.strategies.items()},
            "log": self._log[-100:],
            "winning_params": self._winning_params[-50:],
            "saved_at": time.time(),
        }
        try:
            # Backup existing state before overwriting
            if os.path.isfile(AGENT_FILE):
                import shutil
                shutil.copy2(AGENT_FILE, AGENT_BACKUP_FILE)
            with open(AGENT_FILE, "w", encoding="utf-8") as f:
                json.dump(state, f, indent=2, default=str)
            # Also save regime detector state
            if self.regime_detector:
                self.regime_detector.save_state()
        except OSError as e:
            logger.error(f"[AGENT] State save failed: {e}")

    def _load_state(self):
        if not os.path.isfile(AGENT_FILE):
            return
        try:
            with open(AGENT_FILE, "r", encoding="utf-8") as f:
                state = json.load(f)
            self._generation = state.get("generation", 0)
            self._window_count = state.get("window_count", 0)
            self._last_eval_window = state.get("last_eval_window", self._window_count)
            self._total_strategies_created = state.get("total_strategies_created", 0)
            self._total_strategies_killed = state.get("total_strategies_killed", 0)
            self._log = state.get("log", [])
            self._winning_params = state.get("winning_params", [])

            # Balance & killed stats
            self.starting_balance = state.get("starting_balance", 10000.0)
            self._killed_pnl = state.get("killed_pnl", 0.0)
            self._killed_wins = state.get("killed_wins", 0)
            self._killed_losses = state.get("killed_losses", 0)

            for name, sdata in state.get("strategies", {}).items():
                params = sdata.get("params", {})
                strat = AdaptiveStrategy(params, data_streams=self.data_streams)
                strat.wins = sdata.get("wins", 0)
                strat.losses = sdata.get("losses", 0)
                strat.total_pnl = sdata.get("total_pnl", 0)
                self.strategies[name] = strat

            # Recalculate totals from strategies + killed stats (authoritative)
            self.total_pnl = round(sum(s.total_pnl for s in self.strategies.values()) + self._killed_pnl, 2)
            self.total_wins = sum(s.wins for s in self.strategies.values()) + self._killed_wins
            self.total_losses = sum(s.losses for s in self.strategies.values()) + self._killed_losses
            self.balance = round(self.starting_balance + self.total_pnl, 2)

            # Load evolution history
            if os.path.isfile(AGENT_HISTORY_FILE):
                self._evolution_history = []
                for line in open(AGENT_HISTORY_FILE):
                    try:
                        self._evolution_history.append(json.loads(line.strip()))
                    except:
                        pass

            logger.info(
                f"[AGENT] Loaded: gen={self._generation} | {len(self.strategies)} strategies | "
                f"{self.total_wins}W/{self.total_losses}L | P&L=${self.total_pnl:+.2f} | "
                f"Balance=${self.balance:,.2f}"
            )
        except Exception as e:
            logger.warning(f"[AGENT] Load failed: {e}")

    # ------------------------------------------------------------------
    # Dashboard API
    # ------------------------------------------------------------------

    def get_dashboard_data(self) -> dict:
        strategies = []
        for name, strat in self.strategies.items():
            d = strat.to_dict()
            recent_bets = [b for b in self.bets[-500:] if b.strategy_name == name and b.resolved]
            d["recent"] = "".join("W" if b.won else "L" for b in recent_bets[-10:])
            d["confirmed_count"] = sum(1 for b in self.bets if b.strategy_name == name and b.confirmed)
            d["unconfirmed_count"] = sum(1 for b in self.bets if b.strategy_name == name and b.resolved and not b.confirmed)
            # Statistical info
            d["score"] = round(self._score_strategy(strat), 1)
            if strat.total_bets > 0:
                ci_low, ci_high = self._wilson_ci(strat.wins, strat.total_bets)
                d["ci_low"] = round(ci_low * 100, 1)
                d["ci_high"] = round(ci_high * 100, 1)
                d["p_value"] = round(self._binomial_p_value(strat.wins, strat.total_bets), 3)
                d["significant"] = d["p_value"] < 0.05
            else:
                d["ci_low"] = 0
                d["ci_high"] = 100
                d["p_value"] = 1.0
                d["significant"] = False
            strategies.append(d)
        strategies.sort(key=lambda x: x["total_pnl"], reverse=True)

        recent_bets = []
        for b in self.bets[-50:]:
            recent_bets.append({
                "strategy": b.strategy_name,
                "direction": b.direction,
                "token_price": b.token_price,
                "bet_size": b.bet_size,
                "won": b.won,
                "pnl": b.pnl,
                "resolved": b.resolved,
                "confirmed": b.confirmed,
                "actual_outcome": b.actual_outcome,
                "time": time.strftime("%H:%M:%S", time.localtime(b.placed_at)),
            })

        return {
            "generation": self._generation,
            "window_count": self._window_count,
            "active_strategies": len(self.strategies),
            "total_created": self._total_strategies_created,
            "total_killed": self._total_strategies_killed,
            "total_pnl": self.total_pnl,
            "total_wins": self.total_wins,
            "total_losses": self.total_losses,
            "win_rate": (self.total_wins / max(1, self.total_wins + self.total_losses) * 100),
            "starting_balance": self.starting_balance,
            "balance": self.balance,
            "strategies": strategies,
            "recent_bets": list(reversed(recent_bets)),
            "log": list(reversed(self._log[-50:])),
            "next_eval_in": max(0, self.EVAL_INTERVAL - (self._window_count - self._last_eval_window)),
            "evolution_history": self._evolution_history[-20:],
            "winning_param_count": len(self._winning_params),
            "active_strategy": self.get_active_strategy_info(),
            "regime": self.regime_detector.to_dict() if self.regime_detector else {},
            "strategy_matrix": self.regime_detector.get_strategy_matrix() if self.regime_detector else {},
            "hour_analysis": self.regime_detector.get_hour_analysis() if self.regime_detector else {},
            # Lifetime stats (never reset, survive strategy re-seeding)
            "lifetime": {
                "total_strategies_created": self._total_strategies_created,
                "total_strategies_killed": self._total_strategies_killed,
                "killed_pnl": self._killed_pnl,
                "killed_wins": self._killed_wins,
                "killed_losses": self._killed_losses,
                "generations": self._generation,
            },
        }

    # ------------------------------------------------------------------
    # Live trading — recommend + execute one strategy for the dashboard
    # ------------------------------------------------------------------

    def get_recommended_strategy(self) -> Optional[str]:
        """Pick the best strategy for current market conditions."""
        now = time.time()

        # Only recalculate every 30 seconds
        if now - self._last_recommendation_check < 30 and self._active_strategy:
            return self._active_strategy

        self._last_recommendation_check = now

        # Get regime context
        regime = None
        regime_data = {}
        if self.regime_detector:
            regime = self.regime_detector.get_regime()
            regime_data = self.regime_detector.get_regime_data()

        # Check condition matrix first — most precise recommendation
        if self.regime_detector and regime:
            from datetime import datetime, timezone
            hour = datetime.now(timezone.utc).hour
            vol = regime_data.get("volatility", "normal")
            matrix_picks = self.regime_detector.get_best_strategies_for_conditions(
                regime.value, hour, vol, min_bets=3
            )
            # Only use matrix if it has confident picks in current strategies
            matrix_names = [p["name"] for p in matrix_picks if p["name"] in self.strategies and p["score"] > 0]
            if matrix_names:
                best_name = matrix_names[0]
                if best_name != self._active_strategy:
                    old = self._active_strategy
                    self._active_strategy = best_name
                    self._active_since = now
                    switch_event = {
                        "timestamp": now, "time": time.strftime("%H:%M:%S"),
                        "old_strategy": old, "new_strategy": best_name,
                        "regime": regime.value, "regime_data": regime_data,
                        "source": "condition_matrix",
                        "matrix_top3": matrix_picks[:3],
                    }
                    self._switch_history.append(switch_event)
                    if len(self._switch_history) > 200:
                        self._switch_history = self._switch_history[-200:]
                    self._save_switch(switch_event)
                    if old:
                        self._log_action("switch",
                            f"Matrix switch: {old} -> {best_name} | "
                            f"regime={regime.value} hour={hour} vol={vol}")
                return self._active_strategy

        # Fallback: global score ranking
        candidates = []
        for name, strat in self.strategies.items():
            if strat.total_bets < 3:
                continue  # Not enough data

            n = strat.total_bets
            w = strat.wins
            ci_low, _ = self._wilson_ci(w, n)
            wr = strat.win_rate

            # Base score: Wilson lower bound (conservative WR estimate)
            score = ci_low * 100

            # Bonus for profitable strategies
            if strat.total_pnl > 0:
                score += min(strat.total_pnl / 5, 20)  # Cap at 20 bonus

            # Bonus for volume (more bets = more reliable)
            score += min(n * 0.3, 10)

            # Regime-specific bonuses
            p = strat.params
            if regime:
                from .market_regime import Regime
                trend_dir = self.regime_detector.get_trend_direction() if self.regime_detector else None

                if regime == Regime.CHOPPY:
                    # Favor conservative strategies in choppy markets
                    if p.get("use_volatility_filter"):
                        score += 5
                    if p.get("direction_source") == "both_agree":
                        score += 5
                    if p.get("oracle_min_cert", 0.7) >= 0.80:
                        score += 3

                elif regime in (Regime.STRONG_BULL, Regime.STRONG_BEAR):
                    # Favor trend-following strategies
                    if p.get("direction_source") in ("oracle", "both_agree"):
                        score += 5
                    # Early entry captures trends better
                    if p.get("timing_start", 25) >= 60:
                        score += 3

                # Hour awareness
                if p.get("use_hour_filter") and regime_data.get("current_hour") in p.get("bad_hours", []):
                    score -= 10  # This strategy would skip — not ideal for "always trade"

            # Penalty for strategies on cooldown
            if strat._cooldown_windows > 0:
                score -= 30

            candidates.append((name, score, wr, strat.total_pnl, n))

        if not candidates:
            return self._active_strategy

        candidates.sort(key=lambda x: x[1], reverse=True)
        best_name = candidates[0][0]

        # Switch detection
        if best_name != self._active_strategy:
            old = self._active_strategy
            self._active_strategy = best_name
            self._active_since = now

            switch_event = {
                "timestamp": now,
                "time": time.strftime("%H:%M:%S"),
                "old_strategy": old,
                "new_strategy": best_name,
                "regime": regime.value if regime else "unknown",
                "regime_data": regime_data,
                "new_score": candidates[0][1],
                "new_wr": candidates[0][2],
                "new_pnl": candidates[0][3],
                "new_bets": candidates[0][4],
                "top_3": [(c[0], round(c[1], 1)) for c in candidates[:3]],
            }
            self._switch_history.append(switch_event)
            if len(self._switch_history) > 200:
                self._switch_history = self._switch_history[-200:]

            # Persist switch
            self._save_switch(switch_event)

            if old:
                self._log_action("switch",
                    f"Strategy switch: {old} -> {best_name} | "
                    f"regime={regime.value if regime else '?'} | "
                    f"score={candidates[0][1]:.0f} WR={candidates[0][2]:.0f}%")

        return self._active_strategy

    def get_live_signal(self, market: BtcMarket, seconds_until_close: float,
                        oracle=None, oracle_open: float = 0, oracle_close: float = 0,
                        ds_close: float = 0) -> Optional[TradeSignal]:
        """Get a trading signal from the agent's recommended strategy.
        Falls back through alternatives to ensure we always trade."""

        # Make sure we have a recommendation
        rec_name = self.get_recommended_strategy()

        # Try recommended strategy first
        if rec_name and rec_name in self.strategies:
            strat = self.strategies[rec_name]
            signal = strat.get_signal(market, seconds_until_close, oracle)
            if signal:
                signal.signal_source = f"agent:{rec_name}"
                return signal

        # Try top alternatives
        candidates = []
        for name, strat in self.strategies.items():
            if name == rec_name or strat._fired:
                continue
            if strat.total_bets >= 2 and strat.win_rate >= 50:
                candidates.append((name, strat, self._score_strategy(strat)))
        candidates.sort(key=lambda x: x[2], reverse=True)

        for name, strat, _ in candidates[:5]:
            signal = strat.get_signal(market, seconds_until_close, oracle)
            if signal:
                signal.signal_source = f"agent:{name}(alt)"
                return signal

        # No fallback — if no strategy fires, the agent sees no edge. Sit out.
        return None

    def _save_switch(self, event: dict):
        """Persist strategy switch to disk."""
        path = os.path.join(DATA_DIR, "strategy_switches.jsonl")
        try:
            with open(path, "a", encoding="utf-8") as f:
                f.write(json.dumps(event, default=str) + "\n")
        except OSError:
            pass

    def get_active_strategy_info(self) -> dict:
        """Get info about the currently active live strategy."""
        name = self._active_strategy
        if not name or name not in self.strategies:
            return {"name": None, "active": False}

        strat = self.strategies[name]
        regime_str = "unknown"
        if self.regime_detector:
            regime_str = self.regime_detector.get_regime().value

        return {
            "name": name,
            "active": True,
            "wins": strat.wins,
            "losses": strat.losses,
            "win_rate": strat.win_rate,
            "total_pnl": strat.total_pnl,
            "total_bets": strat.total_bets,
            "params": strat.params,
            "active_since": time.strftime("%H:%M:%S", time.localtime(self._active_since)) if self._active_since else None,
            "regime": regime_str,
            "recent_switches": self._switch_history[-10:],
        }

    def reset_stats(self):
        """Reset PnL, win/loss counters, and balance — keep strategies and their learned data."""
        # Reset global counters
        self.total_pnl = 0.0
        self.total_wins = 0
        self.total_losses = 0
        self.balance = self.starting_balance
        self._killed_pnl = 0.0
        self._killed_wins = 0
        self._killed_losses = 0

        # Reset each strategy's stats but keep params and name
        for strat in self.strategies.values():
            strat.wins = 0
            strat.losses = 0
            strat.total_pnl = 0.0
            strat.bets = []
            strat._consecutive_losses = 0
            strat._cooldown_windows = 0

        # Clear in-memory bets (data files are preserved)
        self.bets = []

        # Log the reset
        self._log_action("reset", "Stats reset — strategies and learned params preserved")
        self._save_state()
        logger.info("[AGENT] Stats reset — balance back to ${:,.2f}".format(self.starting_balance))

    def run_hourly_analysis(self):
        """Periodic analysis of recent bets — logs insights and adjusts winning_params."""
        resolved = [b for b in self.bets if b.resolved]
        if len(resolved) < 5:
            return

        # Direction analysis
        down_bets = [b for b in resolved if b.direction == "Down"]
        up_bets = [b for b in resolved if b.direction == "Up"]
        down_wr = sum(1 for b in down_bets if b.won) / max(1, len(down_bets)) * 100
        up_wr = sum(1 for b in up_bets if b.won) / max(1, len(up_bets)) * 100

        # Token price analysis
        low_price = [b for b in resolved if b.token_price <= 0.485]
        low_wr = sum(1 for b in low_price if b.won) / max(1, len(low_price)) * 100 if low_price else 0

        # Confidence analysis
        high_conf = [b for b in resolved if b.confidence >= 0.77]
        high_conf_wr = sum(1 for b in high_conf if b.won) / max(1, len(high_conf)) * 100 if high_conf else 0

        # Best/worst strategies this session
        from collections import defaultdict
        strat_perf = defaultdict(lambda: {"w": 0, "l": 0, "pnl": 0.0})
        for b in resolved:
            if b.won:
                strat_perf[b.strategy_name]["w"] += 1
            else:
                strat_perf[b.strategy_name]["l"] += 1
            strat_perf[b.strategy_name]["pnl"] += b.pnl

        best = sorted(strat_perf.items(), key=lambda x: x[1]["pnl"], reverse=True)

        summary = (
            f"Session: {len(resolved)} bets, {self.total_wins}W/{self.total_losses}L "
            f"({self.total_wins/max(1,self.total_wins+self.total_losses)*100:.0f}%) "
            f"P&L=${self.total_pnl:+.2f} | "
            f"Down={down_wr:.0f}% Up={up_wr:.0f}% | "
            f"LowPrice={low_wr:.0f}% HighConf={high_conf_wr:.0f}%"
        )
        if best:
            top = best[0]
            summary += f" | Best: {top[0]}({top[1]['w']}W/{top[1]['l']}L ${top[1]['pnl']:+.0f})"

        self._log_action("analysis", summary)
        logger.info(f"[AGENT] Hourly: {summary}")

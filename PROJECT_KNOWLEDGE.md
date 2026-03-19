# Polymarket BTC/SOL 5-Minute Oracle Arbitrage Bot — Project Knowledge

## What This Bot Does
Trades Polymarket's 5-minute BTC and SOL binary options (Up/Down) markets. Each window is 5 minutes, settles based on Chainlink Data Streams oracle price. We read multiple data sources to predict the settlement direction and bet before the market prices it in.

## Architecture
- `main.py` — orchestrates everything, runs in demo (simulated) or live mode
- `src/strategy.py` — V5 main strategy (oracle + Binance confirmation)
- `src/strategy_v4.py` through `src/strategy_v9.py` — shadow strategies running simultaneously
- `src/strategy_agent.py` — autonomous genetic algorithm that evolves 50 strategies simultaneously
- `src/adaptive_strategy.py` — parameterized strategy class the agent configures
- `src/demo_tracker.py` — tracks V5 bets, verifies against Polymarket API
- `src/shadow_tracker_multi.py` — tracks shadow strategy bets with API verification
- `src/outcome_cache.py` — shared cache ensuring all trackers resolve same outcome per window
- `src/web_ui.py` — FastAPI dashboard at localhost:5000
- `data/` — all bet history, agent state, evolution history

## Data Sources (ranked by speed)
1. **Binance aggTrade WebSocket** — raw BTC/USDT trades (~100ms) — PRIMARY
2. **Binance bookTicker WebSocket** — best bid/ask on every change — LEADING INDICATOR
3. **Coinbase WebSocket** — BTC-USD ticker — CONFIRMATION
4. **OKX WebSocket** — BTC-USDT ticker — CONFIRMATION
5. **Bybit WebSocket** — BTC-USDT ticker — CONFIRMATION
6. **Pyth Network SSE** — independent oracle from market makers (~400ms) — CROSS-VALIDATION
7. **Chainlink on-chain oracle via Alchemy RPC** — BTC/USD aggregator on Polygon (27s heartbeat)
8. **Polymarket RTDS** — WAS the settlement feed but now returns HTTP 403 (blocked)
9. **Polymarket Order Book (CLOB WebSocket)** — order book imbalance signal

## Critical Bug History (learn from these)

### Resolution Bug (MAJOR — caused weeks of wrong data)
All shadow strategies resolved bets independently using oracle prices read at different moments. Oracle open_price changes when a new window starts. V5 resolved during the gap between windows (old open_price), shadow trackers resolved after new window started (new open_price). Result: same window got different outcomes across strategies. Fix: OutcomeCache captures prices during the window and all trackers use the same cached outcome. Then API verification corrects any remaining errors.

### V5PLUS Format String Bug (silent crash)
`f"obi={obi_value:+.2f if obi_value else 'n/a'}"` — invalid Python f-string. Crashed the entire callback silently. V5PLUS never placed a bet for hours. Fix: `f"obi={f'{obi_value:+.2f}' if obi_value else 'n/a'}"`

### OrderBook Never Subscribed (dead feature)
`_subscribe_to_market()` was defined but never called. The CLOB WebSocket connected but never subscribed to any market tokens. OBI signal was always empty/None. Fix: call subscribe on `set_market()` and on reconnect.

### V4 Thompson Bandit Wrong Timings
`active_timing = snipe_timing if 'snipe_timing' in dir() else self._timing_bandit.select()` — `snipe_timing` variable only existed in CASE 1, not CASE 2. Used `dir()` which is unreliable. Bandit learned from garbage values.

### Polymarket RTDS Blocked
`wss://ws-live-data.polymarket.com` returns HTTP 403. The `crypto_prices_chainlink` topic requires Chainlink enterprise access. The `crypto_prices` (Binance-sourced) topic may still work but we get 403 on connection now. DataStreamsReader has been non-functional.

### Chainlink Data Streams — Cannot Access
Enterprise-only, no free tier, no public API. This is what Polymarket ACTUALLY uses for settlement. We cannot get direct access without a sales agreement with Chainlink.

## Key Data Findings (from 350+ verified API-confirmed bets)

### What Wins
- **Token price 0.48-0.495** = 77% WR, +$457 (THE sweet spot)
- **Move size <0.10%** from open = 67% WR, +$828 (small moves = stable outcome)
- **oracle+binance signal** = 75% WR (both agree = high confidence)
- **$17-20 bet sizing** = 60.6% WR, +$667 (proven optimal)
- **Timing 21-25s** before close = 57.4% WR (best overall)
- **Token price 0.48-0.495 + move <0.20%** = 13W/0L = 100% WR on 13 bets

### What Loses
- **Token price <=0.47** = 28% WR, -$268 (trap zone — looks like good odds but isn't)
- **Token price >0.505** = ~48-50% WR (coin flip)
- **Move >0.20%** = 42% WR, -$314 (volatile = oracle can flip last second)
- **Bet size >$25** = 33% WR (oversizing kills you)
- **Timing 6-10s** = 50% WR (whipsaw zone)
- **97% of losses** happen when the oracle flips direction vs Binance in the last seconds

### Why Losses Happen
The oracle updates every 27 seconds (heartbeat) or on 0.1% deviation ($74 on $74K BTC). When BTC moves a lot (>0.20%), there's enough time for one more oracle update that can flip the outcome. When BTC barely moves (<0.10%), the oracle direction is locked — no flip possible. That's the edge.

### Strategy Performance (corrected, API-verified)
- V6 (multi-source scoring): 57% WR, +14% ROI — best shadow strategy
- V5 (main): 54% WR, +11% ROI — workhorse, most bets
- V4 (Thompson timing): 50% WR after correction — was inflated by resolution bug
- Data Collector: 52% WR — bets every window, useful for data
- V7 (strict filters): 29% WR — too strict, barely fires, when it does it's wrong
- V5Plus (multi-source Kelly): 47% WR — $40 quad+ bets too big for thin edge
- Sniper (removed): 25% WR — triple confirmation at 8-3s was too late
- Early Bird (removed): 1 bet in 24 hours — never fires

### Market Behavior
- Market settled Down 52.2% vs Up 47.8% across 180 windows observed
- All strategies profit more from Down bets (likely BTC trend effect)
- Performance degrades over time — the market gets more efficient as other bots adapt
- Hour 11 UTC is best (+$321), hours 09/15/17/20-21 are worst

## Autonomous Agent
The genetic algorithm agent (strategy_agent.py) runs 50 parameterized strategies simultaneously:
- Evolves every 6 windows (~30 min): kills losers, breeds winners, explores randomly
- Uses Wilson score confidence intervals and binomial p-values for statistical evaluation
- Need 30+ bets at 70% WR or 50+ at 65% to be statistically significant
- Crossover breeding: combines parameters from 2 winning parents
- Smart exploration: biases random generation toward proven winning parameter ranges
- Independent API verification on every bet
- Archives old bets to `agent_bets_archive.jsonl` (never deleted)
- Full parameter freedom: timing 1-280s, any direction source, velocity, volatility, consistency, hour filters, previous window momentum/reversal

## File Locations
- Bet data: `data/bets.jsonl` (V5), `data/shadow_*.jsonl` (shadows)
- Agent state: `data/agent_state.json`
- Agent bets: `data/agent_bets.jsonl` + `data/agent_bets_archive.jsonl`
- Agent evolution: `data/agent_evolution_history.jsonl`
- Learner history: `data/history.jsonl`
- Config: `.env` (has Alchemy RPC key, Polymarket keys)
- Dashboard: http://localhost:5000 (main), /agent (autonomous agent), /compare (all strategies)

## What To Try Next
- The agent is finding that early-entry (50-200s) oracle strategies outperform 3-25s — investigate
- Cross-exchange consensus as direction source (instead of single oracle) — agent is testing this
- Volatility filter — skip high-volatility windows entirely
- Mean reversion vs momentum — does previous window outcome predict next?
- SOL is marginal (52.6% WR) — consider dropping it
- Bet sizing should stay $17-20 — every time we went bigger it lost more
- If you can get Chainlink Data Streams access, that's the ultimate edge (it IS the settlement source)

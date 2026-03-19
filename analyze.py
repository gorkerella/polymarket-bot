"""Full data analysis of all bot trades."""
import json
from datetime import datetime, timezone
from collections import defaultdict

bets = []
with open('data/history.jsonl') as f:
    for line in f:
        b = json.loads(line)
        if b.get('won') is not None:
            bets.append(b)

N = len(bets)
wins = sum(1 for b in bets if b['won'])
losses = N - wins
total_pnl = sum(b['pnl'] for b in bets)
total_wagered = sum(b['bet_size'] for b in bets)

print("=" * 70)
print("POLYMARKET BOT — FULL DATA ANALYSIS")
t0 = datetime.fromtimestamp(bets[0]['timestamp'], tz=timezone.utc).strftime('%Y-%m-%d %H:%M')
t1 = datetime.fromtimestamp(bets[-1]['timestamp'], tz=timezone.utc).strftime('%Y-%m-%d %H:%M')
hrs = (bets[-1]['timestamp'] - bets[0]['timestamp']) / 3600
print(f"Period: {t0} UTC — {t1} UTC")
print(f"Duration: {hrs:.1f} hours")
print("=" * 70)

print(f"\n{'='*50}")
print(f"1. HEADLINE NUMBERS")
print(f"{'='*50}")
print(f"  Total bets:        {N}")
print(f"  Wins/Losses:       {wins}W / {losses}L")
print(f"  Win rate:          {wins/N:.1%}")
print(f"  Total P&L:         ${total_pnl:+.2f}")
print(f"  Total wagered:     ${total_wagered:,.0f}")
print(f"  ROI:               {total_pnl/total_wagered*100:+.1f}%")
print(f"  Avg bet size:      ${total_wagered/N:.2f}")
avg_win = sum(b['pnl'] for b in bets if b['won']) / wins
avg_loss = sum(b['pnl'] for b in bets if not b['won']) / losses
print(f"  Avg win:           ${avg_win:+.2f}")
print(f"  Avg loss:          ${avg_loss:+.2f}")
print(f"  Profit factor:     {abs(avg_win * wins) / abs(avg_loss * losses):.2f}")
print(f"  Biggest win:       ${max(b['pnl'] for b in bets):+.2f}")
print(f"  Biggest loss:      ${min(b['pnl'] for b in bets):+.2f}")
print(f"  Bets per hour:     {N / hrs:.1f}")

max_win_streak = max_loss_streak = cur_win = cur_loss = 0
for b in bets:
    if b['won']:
        cur_win += 1; cur_loss = 0; max_win_streak = max(max_win_streak, cur_win)
    else:
        cur_loss += 1; cur_win = 0; max_loss_streak = max(max_loss_streak, cur_loss)
print(f"  Longest win streak:  {max_win_streak}")
print(f"  Longest loss streak: {max_loss_streak}")

running = 0; peak_r = 0; max_dd = 0; peak_val = 0; peak_bet = 0; trough_val = 0; trough_bet = 0
for i, b in enumerate(bets):
    running += b['pnl']
    if running > peak_val:
        peak_val = running; peak_bet = i + 1
    peak_r = max(peak_r, running)
    dd = peak_r - running
    if dd > max_dd:
        max_dd = dd; trough_val = running; trough_bet = i + 1
print(f"  Peak P&L:          ${peak_val:+.2f} (after bet #{peak_bet})")
print(f"  Max drawdown:      ${max_dd:.2f} (at bet #{trough_bet})")

print(f"\n{'='*50}")
print(f"2. BY ASSET")
print(f"{'='*50}")
for asset in ['btc', 'sol']:
    ab = [b for b in bets if b['asset'] == asset]
    if not ab:
        continue
    w = sum(1 for b in ab if b['won'])
    pnl = sum(b['pnl'] for b in ab)
    wag = sum(b['bet_size'] for b in ab)
    avg_conf = sum(b['confidence'] for b in ab) / len(ab)
    print(f"\n  {asset.upper()} ({len(ab)} bets)")
    print(f"    Win rate:    {w}/{len(ab)} ({w/len(ab):.1%})")
    print(f"    P&L:         ${pnl:+.2f}")
    print(f"    ROI:         {pnl/wag*100:+.1f}%")
    print(f"    Avg bet:     ${wag/len(ab):.2f}")
    print(f"    Avg conf:    {avg_conf:.0%}")
    for d in ['Up', 'Down']:
        db = [b for b in ab if b['direction'] == d]
        if not db:
            continue
        dw = sum(1 for b in db if b['won'])
        dpnl = sum(b['pnl'] for b in db)
        print(f"    {d:4s}:  {dw}W/{len(db)-dw}L ({dw/len(db):.0%}) P&L=${dpnl:+.2f}")

print(f"\n{'='*50}")
print(f"3. BY DIRECTION (ALL ASSETS)")
print(f"{'='*50}")
for d in ['Up', 'Down']:
    db = [b for b in bets if b['direction'] == d]
    w = sum(1 for b in db if b['won'])
    pnl = sum(b['pnl'] for b in db)
    wag = sum(b['bet_size'] for b in db)
    print(f"  {d:4s}: {w}W/{len(db)-w}L ({w/len(db):.1%}) P&L=${pnl:+.2f} wagered=${wag:.0f} ROI={pnl/wag*100:+.1f}%")

print(f"\n{'='*50}")
print(f"4. BY SIGNAL SOURCE")
print(f"{'='*50}")
for src in sorted(set(b['signal_source'] for b in bets)):
    sb = [b for b in bets if b['signal_source'] == src]
    w = sum(1 for b in sb if b['won'])
    pnl = sum(b['pnl'] for b in sb)
    avg_conf = sum(b['confidence'] for b in sb) / len(sb)
    print(f"  {src:16s}: {w}W/{len(sb)-w}L ({w/len(sb):.1%}) P&L=${pnl:+.2f} avg_conf={avg_conf:.0%}")

print(f"\n{'='*50}")
print(f"5. BY CONFIDENCE BUCKET")
print(f"{'='*50}")
buckets = [(0, 0.65, '<65%'), (0.65, 0.70, '65-70%'), (0.70, 0.75, '70-75%'),
           (0.75, 0.80, '75-80%'), (0.80, 0.85, '80-85%'), (0.85, 0.90, '85-90%'),
           (0.90, 0.95, '90-95%'), (0.95, 1.01, '95%+')]
for lo, hi, label in buckets:
    cb = [b for b in bets if lo <= b['confidence'] < hi]
    if not cb:
        continue
    w = sum(1 for b in cb if b['won'])
    pnl = sum(b['pnl'] for b in cb)
    print(f"  {label:8s}: {len(cb):2d} bets, {w}W/{len(cb)-w}L ({w/len(cb):.1%}) P&L=${pnl:+.2f}")

print(f"\n{'='*50}")
print(f"6. BY SNIPE TIMING")
print(f"{'='*50}")
for t in sorted(set(b.get('snipe_timing', 0) for b in bets)):
    tb = [b for b in bets if b.get('snipe_timing', 0) == t]
    if not tb:
        continue
    w = sum(1 for b in tb if b['won'])
    pnl = sum(b['pnl'] for b in tb)
    label = f"{t}s" if t > 0 else "pre-timing"
    print(f"  {label:12s}: {len(tb):2d} bets, {w}W/{len(tb)-w}L ({w/len(tb):.1%}) P&L=${pnl:+.2f}")

print(f"\n{'='*50}")
print(f"7. BY HOUR (UTC)")
print(f"{'='*50}")
for h in sorted(set(b.get('hour_of_day', 0) for b in bets)):
    hb = [b for b in bets if b.get('hour_of_day') == h]
    if not hb:
        continue
    w = sum(1 for b in hb if b['won'])
    pnl = sum(b['pnl'] for b in hb)
    print(f"  {h:02d}:00 UTC: {len(hb):2d} bets, {w}W/{len(hb)-w}L ({w/len(hb):.1%}) P&L=${pnl:+.2f}")

print(f"\n{'='*50}")
print(f"8. BY TOKEN PRICE (ENTRY)")
print(f"{'='*50}")
tp_buckets = [(0.45, 0.48, '0.45-0.48'), (0.48, 0.50, '0.48-0.50'),
              (0.50, 0.51, '0.500'), (0.51, 0.53, '0.51-0.53'), (0.53, 0.60, '0.53+')]
for lo, hi, label in tp_buckets:
    tb = [b for b in bets if lo <= b['token_price'] < hi]
    if not tb:
        continue
    w = sum(1 for b in tb if b['won'])
    pnl = sum(b['pnl'] for b in tb)
    avg_pay = sum(b['pnl'] for b in tb if b['won']) / w if w else 0
    print(f"  token={label:9s}: {len(tb):2d} bets, {w}W/{len(tb)-w}L ({w/len(tb):.1%}) P&L=${pnl:+.2f} avg_win=${avg_pay:+.2f}")

print(f"\n{'='*50}")
print(f"9. ORACLE TRAJECTORY ANALYSIS")
print(f"{'='*50}")
has_traj = [b for b in bets if 'oracle_trending' in b]
no_traj = [b for b in bets if 'oracle_trending' not in b]
print(f"  Bets with trajectory data: {len(has_traj)}")
print(f"  Bets without (early phase): {len(no_traj)}")
if has_traj:
    for trending in [True, False]:
        tb = [b for b in has_traj if b.get('oracle_trending') == trending]
        if not tb:
            continue
        w = sum(1 for b in tb if b['won'])
        pnl = sum(b['pnl'] for b in tb)
        print(f"\n  Oracle trending={trending} ({len(tb)} bets)")
        print(f"    {w}W/{len(tb)-w}L ({w/len(tb):.1%}) P&L=${pnl:+.2f}")
        if trending:
            with_t = [b for b in tb if b.get('oracle_trend_direction') and b['direction'] == b['oracle_trend_direction']]
            against_t = [b for b in tb if b.get('oracle_trend_direction') and b['direction'] != b['oracle_trend_direction']]
            if with_t:
                ww = sum(1 for b in with_t if b['won'])
                wp = sum(b['pnl'] for b in with_t)
                print(f"    WITH trend:    {ww}W/{len(with_t)-ww}L ({ww/len(with_t):.1%}) P&L=${wp:+.2f}")
            if against_t:
                aw = sum(1 for b in against_t if b['won'])
                ap = sum(b['pnl'] for b in against_t)
                print(f"    AGAINST trend: {aw}W/{len(against_t)-aw}L ({aw/len(against_t):.1%}) P&L=${ap:+.2f}")

    print(f"\n  Oracle direction changes:")
    dc_buckets = [(0, 1, '0 changes'), (1, 2, '1 change'), (2, 3, '2 changes'), (3, 4, '3 changes'), (4, 100, '4+ changes')]
    for lo, hi, label in dc_buckets:
        db = [b for b in has_traj if lo <= b.get('oracle_direction_changes', 0) < hi]
        if not db:
            continue
        w = sum(1 for b in db if b['won'])
        pnl = sum(b['pnl'] for b in db)
        print(f"    {label:12s}: {len(db):2d} bets, {w}W/{len(db)-w}L ({w/len(db):.1%}) P&L=${pnl:+.2f}")

    print(f"\n  Oracle rounds at signal time:")
    for lo, hi, label in [(0, 2, '0-1 rounds'), (2, 4, '2-3 rounds'), (4, 6, '4-5 rounds'), (6, 8, '6-7 rounds'), (8, 100, '8+ rounds')]:
        rb = [b for b in has_traj if lo <= b.get('oracle_rounds', 0) < hi]
        if not rb:
            continue
        w = sum(1 for b in rb if b['won'])
        pnl = sum(b['pnl'] for b in rb)
        print(f"    {label:12s}: {len(rb):2d} bets, {w}W/{len(rb)-w}L ({w/len(rb):.1%}) P&L=${pnl:+.2f}")

    print(f"\n  Avg oracle round move (absolute) vs outcome:")
    for lo, hi, label in [(0, 5, '<$5'), (5, 15, '$5-15'), (15, 30, '$15-30'), (30, 999, '$30+')]:
        mb = [b for b in has_traj if lo <= abs(b.get('oracle_avg_round_move', 0)) < hi]
        if not mb:
            continue
        w = sum(1 for b in mb if b['won'])
        pnl = sum(b['pnl'] for b in mb)
        print(f"    {label:8s}: {len(mb):2d} bets, {w}W/{len(mb)-w}L ({w/len(mb):.1%}) P&L=${pnl:+.2f}")

print(f"\n{'='*50}")
print(f"10. ROLLING PERFORMANCE (10-BET WINDOWS)")
print(f"{'='*50}")
running = 0
for i in range(0, N, 10):
    chunk = bets[i:i + 10]
    w = sum(1 for b in chunk if b['won'])
    pnl = sum(b['pnl'] for b in chunk)
    running += pnl
    print(f"  Bets {i+1:2d}-{i+len(chunk):2d}: {w}W/{len(chunk)-w}L ({w/len(chunk):.0%}) P&L=${pnl:+7.2f} cumulative=${running:+7.2f}")

print(f"\n{'='*50}")
print(f"11. BTC vs SOL CORRELATION")
print(f"{'='*50}")
windows = defaultdict(list)
for b in bets:
    win_ts = int(b['timestamp'] // 300 * 300)
    windows[win_ts].append(b)

paired = {k: v for k, v in windows.items() if len(v) >= 2}
btc_sol_pairs = []
for k, v in paired.items():
    btc_b = [b for b in v if b['asset'] == 'btc']
    sol_b = [b for b in v if b['asset'] == 'sol']
    if btc_b and sol_b:
        btc_sol_pairs.append((btc_b[0], sol_b[0]))

print(f"  Windows with both BTC+SOL bets: {len(btc_sol_pairs)}")
if btc_sol_pairs:
    same_dir = sum(1 for b, s in btc_sol_pairs if b['direction'] == s['direction'])
    both_win = sum(1 for b, s in btc_sol_pairs if b['won'] and s['won'])
    both_lose = sum(1 for b, s in btc_sol_pairs if not b['won'] and not s['won'])
    split = len(btc_sol_pairs) - both_win - both_lose
    pair_pnl = sum(b['pnl'] + s['pnl'] for b, s in btc_sol_pairs)
    print(f"  Same direction:  {same_dir}/{len(btc_sol_pairs)} ({same_dir/len(btc_sol_pairs):.0%})")
    print(f"  Both win:        {both_win}/{len(btc_sol_pairs)} ({both_win/len(btc_sol_pairs):.0%})")
    print(f"  Both lose:       {both_lose}/{len(btc_sol_pairs)} ({both_lose/len(btc_sol_pairs):.0%})")
    print(f"  Split:           {split}/{len(btc_sol_pairs)} ({split/len(btc_sol_pairs):.0%})")
    print(f"  Paired P&L:      ${pair_pnl:+.2f}")

print(f"\n{'='*50}")
print(f"12. BET SIZE vs OUTCOME")
print(f"{'='*50}")
for lo, hi, label in [(10, 13, '$10-12'), (13, 16, '$13-15'), (16, 19, '$16-18'), (19, 21, '$19-20'), (21, 30, '$21+')]:
    sb = [b for b in bets if lo <= b['bet_size'] < hi]
    if not sb:
        continue
    w = sum(1 for b in sb if b['won'])
    pnl = sum(b['pnl'] for b in sb)
    print(f"  {label:8s}: {len(sb):2d} bets, {w}W/{len(sb)-w}L ({w/len(sb):.1%}) P&L=${pnl:+.2f}")

print(f"\n{'='*50}")
print(f"13. MOVE SIZE vs OUTCOME")
print(f"{'='*50}")
print(f"  Binance move % at signal (absolute):")
for lo, hi, label in [(0, 0.05, '<0.05%'), (0.05, 0.10, '0.05-0.10%'), (0.10, 0.20, '0.10-0.20%'), (0.20, 0.40, '0.20-0.40%'), (0.40, 1.0, '0.40%+')]:
    mb = [b for b in bets if lo <= abs(b.get('move_pct', 0)) < hi]
    if not mb:
        continue
    w = sum(1 for b in mb if b['won'])
    pnl = sum(b['pnl'] for b in mb)
    print(f"    {label:12s}: {len(mb):2d} bets, {w}W/{len(mb)-w}L ({w/len(mb):.1%}) P&L=${pnl:+.2f}")

print(f"\n{'='*50}")
print(f"14. PRICE ENVIRONMENT")
print(f"{'='*50}")
btc_prices = [b['btc_price_at_signal'] for b in bets if b.get('btc_price_at_signal')]
sol_prices = [b['sol_price_at_signal'] for b in bets if b.get('sol_price_at_signal')]
if btc_prices:
    print(f"  BTC range: ${min(btc_prices):,.0f} — ${max(btc_prices):,.0f}")
    print(f"  BTC avg:   ${sum(btc_prices)/len(btc_prices):,.0f}")
if sol_prices:
    print(f"  SOL range: ${min(sol_prices):.2f} — ${max(sol_prices):.2f}")
    print(f"  SOL avg:   ${sum(sol_prices)/len(sol_prices):.2f}")

if btc_prices:
    print(f"\n  BTC price at signal vs outcome:")
    for lo, hi, label in [(73500, 74000, '$73.5-74k'), (74000, 74500, '$74-74.5k'), (74500, 75000, '$74.5-75k')]:
        pb = [b for b in bets if b.get('btc_price_at_signal') and lo <= b['btc_price_at_signal'] < hi]
        if not pb:
            continue
        w = sum(1 for b in pb if b['won'])
        pnl = sum(b['pnl'] for b in pb)
        print(f"    {label:12s}: {len(pb):2d} bets, {w}W/{len(pb)-w}L ({w/len(pb):.1%}) P&L=${pnl:+.2f}")

print(f"\n{'='*50}")
print(f"15. TIME BETWEEN BETS")
print(f"{'='*50}")
gaps = [bets[i]['timestamp'] - bets[i-1]['timestamp'] for i in range(1, len(bets))]
if gaps:
    print(f"  Avg gap:         {sum(gaps)/len(gaps):.0f}s ({sum(gaps)/len(gaps)/60:.1f}min)")
    print(f"  Min gap:         {min(gaps):.0f}s")
    print(f"  Max gap:         {max(gaps):.0f}s ({max(gaps)/60:.0f}min)")
    rapid = sum(1 for g in gaps if g < 30)
    print(f"  Rapid fire (<30s): {rapid} times")
    rapid_bets = [bets[i] for i in range(1, len(bets)) if bets[i]['timestamp'] - bets[i-1]['timestamp'] < 30]
    if rapid_bets:
        rw = sum(1 for b in rapid_bets if b['won'])
        rp = sum(b['pnl'] for b in rapid_bets)
        print(f"    Rapid fire WR: {rw}/{len(rapid_bets)} ({rw/len(rapid_bets):.0%}) P&L=${rp:+.2f}")

print(f"\n{'='*50}")
print(f"16. SECONDS LEFT AT SIGNAL (actual entry timing)")
print(f"{'='*50}")
has_secs = [b for b in bets if b.get('seconds_left_at_signal')]
if has_secs:
    for lo, hi, label in [(0, 5, '0-5s left'), (5, 10, '5-10s'), (10, 15, '10-15s'), (15, 20, '15-20s'), (20, 30, '20-30s')]:
        sb = [b for b in has_secs if lo <= b['seconds_left_at_signal'] < hi]
        if not sb:
            continue
        w = sum(1 for b in sb if b['won'])
        pnl = sum(b['pnl'] for b in sb)
        print(f"  {label:10s}: {len(sb):2d} bets, {w}W/{len(sb)-w}L ({w/len(sb):.1%}) P&L=${pnl:+.2f}")

print(f"\n{'='*50}")
print(f"17. EVERY BET — CHRONOLOGICAL")
print(f"{'='*50}")
running = 0
for i, b in enumerate(bets):
    running += b['pnl']
    won = 'W' if b['won'] else 'L'
    t = datetime.fromtimestamp(b['timestamp'], tz=timezone.utc).strftime('%H:%M')
    timing = str(b.get('snipe_timing', '-'))
    trending = 'T' if b.get('oracle_trending') else ' '
    against = ''
    if b.get('oracle_trending') and b.get('oracle_trend_direction'):
        if b['direction'] != b['oracle_trend_direction']:
            against = ' !!AGAINST'
    print(f"  #{i+1:2d} {t} {b['asset'].upper():3s} {b['direction']:4s} {won} ${b['pnl']:+7.2f} cum=${running:+7.2f} conf={b['confidence']:.0%} sz=${b['bet_size']:.0f} tp={b['token_price']:.3f} {trending} {b['signal_source']:16s} t={timing}s{against}")

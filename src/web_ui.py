"""
Web dashboard for the Polymarket bot — BTC + SOL + Learning Insights.
Served at http://localhost:5000
"""

import asyncio
import json
import time
from typing import Optional, Set, TYPE_CHECKING

import uvicorn
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
from loguru import logger

if TYPE_CHECKING:
    from .demo_tracker import DemoTracker
    from .market_manager import BtcMarket
    from .sol_market_manager import SolMarket
    from .oracle_reader import ChainlinkOracle
    from .sol_oracle_reader import ChainlinkSolOracle
    from .learner import Learner


# ---------------------------------------------------------------------------
# HTML dashboard
# ---------------------------------------------------------------------------

HTML = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Polymarket BTC+SOL Bot</title>
<script src="https://cdn.tailwindcss.com"></script>
<script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.0/dist/chart.umd.min.js"></script>
<style>
  * { font-family: 'Courier New', Courier, monospace; }
  body { background: #030712; }
  .card { background: #0c1220; border: 1px solid #1e293b; border-radius: 12px; padding: 16px; }
  .label { color: #4b5563; font-size: 11px; text-transform: uppercase; letter-spacing: .1em; margin-bottom: 8px; }
  .big  { font-size: 28px; font-weight: 700; }
  .mid  { font-size: 20px; font-weight: 700; }
  .up   { color: #10b981; }
  .dn   { color: #ef4444; }
  .dim  { color: #6b7280; }
  .sol-accent { color: #9945FF; }
  .btc-accent { color: #f7931a; }
  @keyframes blink { 0%,100%{opacity:1} 50%{opacity:.4} }
  .blink { animation: blink 1.2s ease-in-out infinite; }
  @keyframes pulse-glow { 0%,100%{box-shadow:0 0 8px rgba(34,211,238,.15)} 50%{box-shadow:0 0 16px rgba(34,211,238,.35)} }
  @keyframes slide-in { from{transform:translateY(-8px);opacity:0} to{transform:translateY(0);opacity:1} }
  tr:hover { background: rgba(255,255,255,.02); }
  .insight-bar { height:6px; border-radius:3px; background:#1e293b; overflow:hidden; }
  .insight-fill { height:100%; border-radius:3px; transition:width 0.3s; }

  /* Activity log drawer */
  .activity-drawer { transition: max-height .3s ease, opacity .3s ease; overflow:hidden; }
  .activity-drawer.closed { max-height:0; opacity:0; }
  .activity-drawer.open { max-height:400px; opacity:1; }
  .activity-toggle { cursor:pointer; user-select:none; transition:color .15s; }
  .activity-toggle:hover { color:#a5f3fc; }
  .activity-item { animation: slide-in .25s ease-out; }
  .activity-badge { display:inline-block; padding:1px 6px; border-radius:4px; font-size:10px;
    font-weight:600; letter-spacing:.04em; }
  .badge-skip { background:rgba(245,158,11,.12); color:#f59e0b; }
  .badge-fail { background:rgba(239,68,68,.12); color:#ef4444; }
  .badge-risk { background:rgba(168,85,247,.12); color:#a855f7; }
  .badge-info { background:rgba(34,211,238,.12); color:#22d3ee; }

  /* Wallet card glow */
  .wallet-card { background: linear-gradient(135deg,#0c1220 0%,#0f1729 100%);
    border:1px solid #1e293b; border-radius:12px; padding:16px; position:relative; overflow:hidden; }
  .wallet-card::before { content:''; position:absolute; top:0; left:0; right:0; height:2px;
    background:linear-gradient(90deg,#10b981,#22d3ee,#9945FF); }
</style>
</head>
<body class="text-gray-100 min-h-screen">

<!-- Header + Nav -->
<div style="background:#080f1c;border-bottom:1px solid #0e4f5e" class="px-6 py-3">
  <div class="flex items-center justify-between">
    <div class="flex items-center gap-2" style="flex-wrap:wrap">
      <a href="/" style="color:#22d3ee;font-weight:700;font-size:13px;padding:4px 12px;background:#1e293b;border-radius:6px;text-decoration:none">Dashboard</a>
      <a href="/agent" style="color:#e879f9;font-size:13px;padding:4px 12px;border-radius:6px;text-decoration:none;border:1px solid #581c87">Agent Lab</a>
      <a href="/data" style="color:#60a5fa;font-size:13px;padding:4px 12px;border-radius:6px;text-decoration:none;border:1px solid #1e3a5f">Data</a>
    </div>
    <p class="font-bold tracking-widest text-base" style="color:#22d3ee">
      POLYMARKET BOT &nbsp;·&nbsp;
      <span id="mode-label">DEMO</span> &nbsp;·&nbsp; uptime
      <span id="uptime" style="color:#a5f3fc">00:00:00</span>
    </p>
    <div style="width:160px"></div>
  </div>
</div>

<!-- Asset cards row -->
<div class="grid gap-3 p-4" style="grid-template-columns:1fr 1fr 1fr 1fr 1fr">

  <!-- BTC Price -->
  <div class="card" id="btc-price-card">
    <div class="label"><span class="btc-accent">₿</span> BTC / USDT</div>
    <div id="btc-price" class="big">—</div>
    <div id="btc-move-bar" class="mt-2 text-xs"></div>
  </div>

  <!-- BTC Oracle -->
  <div class="card">
    <div class="label"><span class="btc-accent">₿</span> BTC Oracle</div>
    <div id="btc-ora-price" class="mid">—</div>
    <div id="btc-ora-move"  class="text-sm mt-1">—</div>
    <div id="btc-ora-meta"  class="text-xs dim mt-1">—</div>
  </div>

  <!-- SOL Price -->
  <div class="card" id="sol-price-card">
    <div class="label"><span class="sol-accent">◎</span> SOL / USDT</div>
    <div id="sol-price" class="big">—</div>
    <div id="sol-move-bar" class="mt-2 text-xs"></div>
  </div>

  <!-- SOL Oracle -->
  <div class="card">
    <div class="label"><span class="sol-accent">◎</span> SOL Oracle</div>
    <div id="sol-ora-price" class="mid">—</div>
    <div id="sol-ora-move"  class="text-sm mt-1">—</div>
    <div id="sol-ora-meta"  class="text-xs dim mt-1">—</div>
  </div>

  <!-- Balance + P&L -->
  <div class="wallet-card">
    <div class="label">Dashboard Balance</div>
    <!-- Balance -->
    <div style="margin-bottom:10px">
      <div class="dim" style="font-size:10px;letter-spacing:.06em">BALANCE</div>
      <div id="wallet-bal" class="mid" style="color:#a5f3fc">—</div>
    </div>
    <!-- Divider -->
    <div style="height:1px;background:linear-gradient(90deg,transparent,#1e293b,transparent);margin:6px 0"></div>
    <!-- P&L -->
    <div style="margin-top:8px">
      <div class="dim" style="font-size:10px;letter-spacing:.06em">P&L</div>
      <div id="pnl" style="font-size:22px;font-weight:700">—</div>
    </div>
    <!-- Win/Loss -->
    <div id="wl" class="text-xs" style="margin-top:4px">—</div>
    <div id="pending" class="text-xs" style="color:#f59e0b;margin-top:2px">—</div>
  </div>
</div>

<!-- Window timers row -->
<div class="grid gap-3 px-4 pb-3" style="grid-template-columns:1fr 1fr">
  <div class="card" id="btc-win-card">
    <div class="label"><span class="btc-accent">₿</span> BTC Window</div>
    <div id="btc-win-timer"  class="mid">—</div>
    <div id="btc-win-prices" class="text-sm mt-1 dim">—</div>
    <div id="btc-win-signal" class="text-xs mt-1">—</div>
  </div>
  <div class="card" id="sol-win-card">
    <div class="label"><span class="sol-accent">◎</span> SOL Window</div>
    <div id="sol-win-timer"  class="mid">—</div>
    <div id="sol-win-prices" class="text-sm mt-1 dim">—</div>
    <div id="sol-win-signal" class="text-xs mt-1">—</div>
  </div>
</div>

<!-- Agent Strategy + Market Regime -->
<div class="grid gap-3 px-4 pb-3" style="grid-template-columns:2fr 1fr 1fr">
  <!-- Active Strategy -->
  <div class="card" style="border-color:#581c87">
    <div class="label" style="color:#e879f9">Active Strategy (Agent-Driven)</div>
    <div class="flex items-center gap-3">
      <div id="agent-strat-name" class="mid" style="color:#e879f9">—</div>
      <div id="agent-strat-stats" class="text-sm dim">—</div>
    </div>
    <div id="agent-strat-params" class="text-xs dim mt-1">—</div>
    <div id="agent-strat-switch" class="text-xs mt-1" style="color:#f59e0b">—</div>
  </div>
  <!-- Market Regime -->
  <div class="card">
    <div class="label">Market Regime</div>
    <div id="regime-label" class="mid">—</div>
    <div id="regime-details" class="text-xs dim mt-1">—</div>
  </div>
  <!-- Regime Stats -->
  <div class="card">
    <div class="label">Regime Data</div>
    <div id="regime-trend" class="text-sm">—</div>
    <div id="regime-vol" class="text-xs dim mt-1">—</div>
    <div id="regime-flip" class="text-xs dim mt-1">—</div>
  </div>
</div>

<!-- Charts row -->
<div class="grid gap-3 px-4 pb-3" style="grid-template-columns:1fr 1fr">
  <div class="card" style="height:100px;padding:10px">
    <canvas id="btc-chart"></canvas>
  </div>
  <div class="card" style="height:100px;padding:10px">
    <canvas id="sol-chart"></canvas>
  </div>
</div>

<!-- Activity Log (collapsible) -->
<div class="px-4 pb-3">
  <div class="card" style="padding:12px 16px">
    <div class="flex items-center justify-between activity-toggle" onclick="toggleActivity()">
      <div class="flex items-center gap-2">
        <div class="label" style="margin:0">Activity Log</div>
        <span id="activity-count" class="badge-info activity-badge" style="display:none">0</span>
      </div>
      <div class="flex items-center gap-2">
        <span id="activity-arrow" class="dim" style="font-size:14px;transition:transform .2s">▼</span>
      </div>
    </div>
    <div id="activity-drawer" class="activity-drawer closed">
      <div id="activity-list" class="mt-2" style="max-height:280px;overflow-y:auto;padding-right:4px">
        <div class="dim text-xs py-3 text-center">No activity yet…</div>
      </div>
    </div>
  </div>
</div>

<!-- Bets table -->
<div class="px-4 pb-8" style="margin-bottom:80px">
  <div class="card">
    <div class="label">Recent Bets</div>
    <div class="overflow-x-auto">
      <table class="w-full text-sm" style="border-collapse:collapse">
        <thead>
          <tr style="color:#4b5563;border-bottom:1px solid #1e293b;text-align:left">
            <th class="pb-2 pr-4">Time</th>
            <th class="pb-2 pr-4">Asset</th>
            <th class="pb-2 pr-4">Dir</th>
            <th class="pb-2 pr-4" style="text-align:right">Size</th>
            <th class="pb-2 pr-4">Source</th>
            <th class="pb-2 pr-4" style="text-align:right">Conf</th>
            <th class="pb-2 pr-4">Actual</th>
            <th class="pb-2 pr-4">Result</th>
            <th class="pb-2" style="text-align:right">P&L</th>
          </tr>
        </thead>
        <tbody id="tbody">
          <tr><td colspan="9" class="dim py-6 text-center">No bets yet…</td></tr>
        </tbody>
      </table>
    </div>
  </div>
</div>

<script>
// ── Charts ────────────────────────────────────────────────────────────────
function makeChart(id, color) {
  const ctx = document.getElementById(id).getContext('2d');
  return new Chart(ctx, {
    type: 'line',
    data: { labels: [], datasets: [{ data: [], borderColor: color, borderWidth: 1.5,
      pointRadius: 0, fill: { target: 'origin', above: color.replace(')', ',.04)').replace('rgb','rgba') },
      tension: .3 }] },
    options: {
      responsive: true, maintainAspectRatio: false, animation: false,
      plugins: { legend: { display: false } },
      scales: {
        x: { display: false },
        y: { display: true, grid: { color: 'rgba(255,255,255,.03)' },
             ticks: { color: '#4b5563', font: { size: 9 }, maxTicksLimit: 3,
                      callback: v => '$' + v.toLocaleString() },
             border: { display: false } }
      }
    }
  });
}
const btcChart = makeChart('btc-chart', 'rgb(247,147,26)');
const solChart = makeChart('sol-chart', 'rgb(153,69,255)');

// ── Helpers ────────────────────────────────────────────────────────────────
const fmt  = n => n.toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
const pad2 = n => String(Math.floor(n)).padStart(2, '0');
const uptimeFmt = s => `${pad2(s/3600)}:${pad2((s%3600)/60)}:${pad2(s%60)}`;
// ── Activity log state ────────────────────────────────────────────────────
let activityOpen = false;
let activityItems = [];
let seenActivityCount = 0;

function toggleActivity() {
  activityOpen = !activityOpen;
  const drawer = document.getElementById('activity-drawer');
  const arrow = document.getElementById('activity-arrow');
  drawer.className = 'activity-drawer ' + (activityOpen ? 'open' : 'closed');
  arrow.style.transform = activityOpen ? 'rotate(180deg)' : '';
  if (activityOpen) {
    seenActivityCount = activityItems.length;
    document.getElementById('activity-count').style.display = 'none';
  }
}

function renderActivity(items) {
  activityItems = items || [];
  const el = document.getElementById('activity-list');
  if (!activityItems.length) {
    el.innerHTML = '<div class="dim text-xs py-3 text-center">No activity yet…</div>';
    return;
  }
  const badgeMap = { skip:'badge-skip', fail:'badge-fail', risk:'badge-risk', info:'badge-info' };
  el.innerHTML = activityItems.slice(-50).reverse().map(a => {
    const bc = badgeMap[a.type] || 'badge-info';
    const ac = a.asset === 'btc' ? '#f7931a' : a.asset === 'sol' ? '#9945FF' : '#6b7280';
    return `<div class="activity-item flex items-start gap-2 py-1" style="border-bottom:1px solid #111827">
      <span class="dim" style="font-size:10px;min-width:52px;padding-top:2px">${a.time}</span>
      <span class="activity-badge ${bc}">${a.type.toUpperCase()}</span>
      ${a.asset ? `<span style="color:${ac};font-size:10px;font-weight:700;padding-top:1px">${a.asset.toUpperCase()}</span>` : ''}
      <span class="text-xs" style="color:#94a3b8;line-height:1.4">${a.message}</span>
    </div>`;
  }).join('');

  // Badge count for unseen items
  const unseen = activityItems.length - seenActivityCount;
  const badge = document.getElementById('activity-count');
  if (unseen > 0 && !activityOpen) {
    badge.textContent = unseen;
    badge.style.display = 'inline-block';
  } else {
    badge.style.display = 'none';
  }
}

// ── Thinking log state ────────────────────────────────────────────────────
// ── Render helpers ────────────────────────────────────────────────────────
function renderMoveBar(prefix, mb) {
  const el = document.getElementById(prefix + '-move-bar');
  if (!mb) { el.innerHTML = '<span class="dim">awaiting window…</span>'; return; }
  const c  = mb.move_usd >= 0 ? '#10b981' : '#ef4444';
  const f  = Math.round(Math.min(mb.filled, 1) * 10);
  const bar = '\u2588'.repeat(f) + '\u2591'.repeat(10 - f);
  const sts = mb.ready
    ? '<span class="up blink">\u25CF READY</span>'
    : `<span style="color:#f59e0b">need $${mb.needed.toFixed(prefix==='sol'?2:0)} more</span>`;
  el.innerHTML =
    `<span style="color:${c}">${bar}</span> ${sts}<br>` +
    `<span class="dim">open $${fmt(mb.open)} move </span>` +
    `<span style="color:${c}">${mb.move_usd>=0?'+':''}$${prefix==='sol'?mb.move_usd.toFixed(2):mb.move_usd.toFixed(0)} ` +
    `(${mb.move_pct>=0?'+':''}${mb.move_pct.toFixed(3)}%)</span>`;
}

function renderOracle(prefix, or_data) {
  if (or_data && or_data.price) {
    const c = or_data.move >= 0 ? '#10b981' : '#ef4444';
    document.getElementById(prefix + '-ora-price').textContent = '$' + fmt(or_data.price);
    document.getElementById(prefix + '-ora-move').innerHTML =
      `Move: <span style="color:${c}">${or_data.move>=0?'+':''}$${or_data.move.toFixed(prefix==='sol'?2:0)}</span>`;
    document.getElementById(prefix + '-ora-meta').textContent =
      `round \u2026${or_data.round_id} \u00b7 age ${or_data.age}s`;
  } else {
    document.getElementById(prefix + '-ora-price').textContent = '\u2014';
    document.getElementById(prefix + '-ora-move').innerHTML = '<span class="dim">connecting\u2026</span>';
    document.getElementById(prefix + '-ora-meta').textContent = '';
  }
}

function renderWindow(prefix, w) {
  if (w && w.seconds_left > 0) {
    const s = w.seconds_left;
    const c = s < 30 ? '#ef4444' : s < 60 ? '#f59e0b' : '#10b981';
    document.getElementById(prefix + '-win-card').style.borderColor = c;
    document.getElementById(prefix + '-win-timer').innerHTML =
      `<span style="color:${c}">\u23f1 ${pad2(s/60)}m ${pad2(s%60)}s</span>`;
    document.getElementById(prefix + '-win-prices').textContent =
      `Up: ${w.up_price.toFixed(3)}   Down: ${w.down_price.toFixed(3)}`;
  } else {
    document.getElementById(prefix + '-win-card').style.borderColor = '#1e293b';
    document.getElementById(prefix + '-win-timer').innerHTML = '<span class="dim">Waiting\u2026</span>';
    document.getElementById(prefix + '-win-prices').textContent = '';
  }
  const sig = prefix === 'btc' ? d_last?.btc_last_signal : d_last?.sol_last_signal;
  document.getElementById(prefix + '-win-signal').innerHTML = sig
    ? `<span style="color:#22d3ee">\u21b3 ${sig}</span>` : '';
}

let d_last = null;

// ── Main render ───────────────────────────────────────────────────────────
function render(d) {
  d_last = d;
  document.getElementById('uptime').textContent = uptimeFmt(d.uptime);
  document.getElementById('mode-label').textContent = d.mode || 'DEMO';

  // BTC price
  const btcUp = d.btc_price >= (d.btc_prev_price || d.btc_price);
  document.getElementById('btc-price-card').style.borderColor = btcUp ? '#f7931a' : '#dc2626';
  document.getElementById('btc-price').innerHTML =
    `<span class="${btcUp?'up':'dn'}">${btcUp?'\u25b2':'\u25bc'} $${fmt(d.btc_price)}</span>`;

  // SOL price
  const solUp = d.sol_price >= (d.sol_prev_price || d.sol_price);
  document.getElementById('sol-price-card').style.borderColor = solUp ? '#9945FF' : '#dc2626';
  document.getElementById('sol-price').innerHTML =
    `<span class="${solUp?'up':'dn'}">${solUp?'\u25b2':'\u25bc'} $${fmt(d.sol_price)}</span>`;

  // Move bars
  renderMoveBar('btc', d.btc_move_bar);
  renderMoveBar('sol', d.sol_move_bar);

  // Oracles
  renderOracle('btc', d.btc_oracle);
  renderOracle('sol', d.sol_oracle);

  // Windows
  renderWindow('btc', d.btc_window);
  renderWindow('sol', d.sol_window);

  // Agent Strategy
  const ag = d.agent_strategy || {};
  if (ag.name) {
    document.getElementById('agent-strat-name').textContent = ag.name;
    const agWr = ag.total_bets > 0 ? Math.round(ag.wins/(ag.wins+ag.losses)*100) : 0;
    const agPc = ag.total_pnl >= 0 ? '#10b981' : '#ef4444';
    document.getElementById('agent-strat-stats').innerHTML =
      `<span class="up">${ag.wins||0}W</span>/<span class="dn">${ag.losses||0}L</span> ` +
      `<span style="color:${agWr>=55?'#10b981':agWr>=45?'#f59e0b':'#ef4444'}">${agWr}%</span> ` +
      `<span style="color:${agPc}">$${(ag.total_pnl||0).toFixed(2)}</span>`;
    const p = ag.params || {};
    document.getElementById('agent-strat-params').textContent =
      `dir=${p.direction_source||'?'} timing=${p.timing_end||'?'}-${p.timing_start||'?'}s cert=${((p.oracle_min_cert||0.7)*100).toFixed(0)}% bet=$${p.bet_size||20}`;
    if (ag.active_since) {
      document.getElementById('agent-strat-switch').textContent = 'Active since ' + ag.active_since;
    }
  }

  // Market Regime
  const rg = d.regime || {};
  if (rg.regime) {
    const rc = {strong_bull:'#10b981',mild_bull:'#86efac',neutral:'#6b7280',mild_bear:'#fca5a5',strong_bear:'#ef4444',choppy:'#f59e0b'};
    const rl = {strong_bull:'STRONG BULL',mild_bull:'MILD BULL',neutral:'NEUTRAL',mild_bear:'MILD BEAR',strong_bear:'STRONG BEAR',choppy:'CHOPPY'};
    document.getElementById('regime-label').innerHTML = `<span style="color:${rc[rg.regime]||'#6b7280'}">${rl[rg.regime]||rg.regime}</span>`;
    document.getElementById('regime-details').textContent = `${rg.windows_analyzed||0} windows analyzed`;
    document.getElementById('regime-trend').innerHTML =
      `Up: <span class="up">${rg.up_pct||0}%</span> Down: <span class="dn">${rg.down_pct||0}%</span>`;
    document.getElementById('regime-vol').textContent = `Volatility: ${rg.volatility||'?'} | Avg move: ${(rg.avg_move_pct||0).toFixed(3)}%`;
    document.getElementById('regime-flip').textContent = `Flip rate: ${rg.flip_rate||0}% | Streak: ${rg.current_streak||0} ${rg.streak_direction||''}`;
  }

  // Dashboard balance
  const dBal = d.dashboard_balance || d.wallet_balance;
  if (dBal !== null && dBal !== undefined) {
    const dStart = d.dashboard_starting || 1000;
    const balC = dBal >= dStart ? '#10b981' : dBal >= dStart * 0.9 ? '#f59e0b' : '#ef4444';
    document.getElementById('wallet-bal').innerHTML = `<span style="color:${balC}">$${fmt(dBal)}</span>`;
  } else {
    document.getElementById('wallet-bal').innerHTML = `<span class="dim" style="font-size:14px">$1,000.00</span>`;
  }

  // P&L
  const pc = d.pnl >= 0 ? '#10b981' : '#ef4444';
  document.getElementById('pnl').innerHTML =
    `<span style="color:${pc}">${d.pnl>=0?'+':''}$${fmt(d.pnl)}</span>`;
  const wr = (d.wins + d.losses) > 0 ? Math.round(d.wins/(d.wins+d.losses)*100) : 0;
  document.getElementById('wl').innerHTML =
    `<span class="up">W ${d.wins}</span> &nbsp; <span class="dn">L ${d.losses}</span> &nbsp; ` +
    `<span style="color:#f59e0b">WR ${wr}%</span>`;
  document.getElementById('pending').textContent =
    d.pending > 0 ? `\u23f3 ${d.pending} pending resolution` : '';

  // Sparklines
  function updateChart(chart, history, upColor, dnColor) {
    if (history && history.length > 1) {
      chart.data.labels = history.map((_,i) => i);
      chart.data.datasets[0].data = history;
      const trend = history.at(-1) >= history[0];
      chart.data.datasets[0].borderColor = trend ? upColor : dnColor;
      chart.update('none');
    }
  }
  updateChart(btcChart, d.btc_price_history, '#f7931a', '#ef4444');
  updateChart(solChart, d.sol_price_history, '#9945FF', '#ef4444');

  // Activity log
  renderActivity(d.activity_log);

  // Bets table
  const tbody = document.getElementById('tbody');
  if (!d.bets || !d.bets.length) {
    tbody.innerHTML = '<tr><td colspan="9" class="dim py-6 text-center">No bets yet\u2026</td></tr>';
    return;
  }
  const srcFmt = {
    'oracle_lock':   '<span style="color:#22d3ee">oracle \uD83D\uDD12</span>',
    'oracle+binance':'<span style="color:#818cf8">oracle+bnb</span>',
    'v9_golden_zone':'<span style="color:#f43f5e">v9</span>',
  };
  tbody.innerHTML = d.bets.map(b => {
    const dc  = b.direction === 'Up' ? '#10b981' : '#ef4444';
    const ac  = b.asset === 'btc' ? '#f7931a' : '#9945FF';
    const src = srcFmt[b.source] || `<span class="dim">${b.source}</span>`;
    const act = b.resolved
      ? `<span style="color:${b.actual==='Up'?'#10b981':'#ef4444'}">${b.actual}</span>`
      : '<span class="dim">\u2014</span>';
    const chk = b.confirmed ? ' \u2705' : ' \u23f3';
    const res = !b.resolved
      ? '<span style="color:#f59e0b" class="blink">\u23f3 PENDING</span>'
      : b.won
        ? `<span class="up">WIN${chk}</span>`
        : `<span class="dn">LOSS${chk}</span>`;
    const pnl = !b.resolved ? '<span class="dim">\u2014</span>'
      : b.pnl >= 0
        ? `<span class="up">+$${b.pnl.toFixed(2)}</span>`
        : `<span class="dn">-$${Math.abs(b.pnl).toFixed(2)}</span>`;
    return `<tr style="border-bottom:1px solid #111827">
      <td class="py-2 pr-4 dim">${b.time}</td>
      <td class="pr-4"><span style="color:${ac};font-weight:700">${b.asset.toUpperCase()}</span></td>
      <td class="pr-4"><span style="color:${dc}">${b.direction}</span></td>
      <td class="pr-4 text-right">$${b.size.toFixed(0)}</td>
      <td class="pr-4">${src}</td>
      <td class="pr-4 text-right dim">${(b.confidence*100).toFixed(0)}%</td>
      <td class="pr-4">${act}</td>
      <td class="pr-4">${res}</td>
      <td class="text-right">${pnl}</td>
    </tr>`;
  }).join('');
}

// ── WebSocket ──────────────────────────────────────────────────────────────
function connect() {
  const ws = new WebSocket(`ws://${location.host}/ws`);
  ws.onmessage = e => { try { render(JSON.parse(e.data)); } catch(_){} };
  ws.onclose   = () => setTimeout(connect, 2000);
  ws.onerror   = () => ws.close();
}
connect();
</script>
</body>
</html>
"""

# ---------------------------------------------------------------------------
# Arbitrage page HTML
# ---------------------------------------------------------------------------

ARB_HTML = r"""<!DOCTYPE html>
<html lang="en"><head><meta charset="UTF-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>V4 Shadow Strategy</title><script src="https://cdn.tailwindcss.com"></script>
<style>*{font-family:'Courier New',Courier,monospace}body{background:#030712}.card{background:#0c1220;border:1px solid #1e293b;border-radius:12px;padding:16px}.label{color:#4b5563;font-size:11px;text-transform:uppercase;letter-spacing:.1em;margin-bottom:8px}.big{font-size:28px;font-weight:700}.up{color:#10b981}.dn{color:#ef4444}.dim{color:#6b7280}tr:hover{background:rgba(255,255,255,.02)}</style>
</head><body class="text-gray-100 min-h-screen">
<div style="background:#080f1c;border-bottom:1px solid #0e4f5e" class="px-6 py-3">
  <div class="flex items-center justify-between">
    <div class="flex items-center gap-2" style="flex-wrap:wrap">
      <a href="/" style="color:#6b7280;font-size:13px;padding:4px 12px;border-radius:6px;text-decoration:none;border:1px solid #1e293b">V5 Main</a>
      <a href="/arb" style="color:#f59e0b;font-weight:700;font-size:13px;padding:4px 12px;background:#1e293b;border-radius:6px;text-decoration:none">V4</a>
      <a href="/data" style="color:#6b7280;font-size:13px;padding:4px 12px;border-radius:6px;text-decoration:none;border:1px solid #1e293b">Data</a>
      <a href="/v6" style="color:#6b7280;font-size:13px;padding:4px 12px;border-radius:6px;text-decoration:none;border:1px solid #1e293b">V6</a>
      <a href="/v5plus" style="color:#6b7280;font-size:13px;padding:4px 12px;border-radius:6px;text-decoration:none;border:1px solid #1e293b">V5+</a>
      <a href="/v7" style="color:#6b7280;font-size:13px;padding:4px 12px;border-radius:6px;text-decoration:none;border:1px solid #1e293b">V7</a>
      <a href="/v8" style="color:#6b7280;font-size:13px;padding:4px 12px;border-radius:6px;text-decoration:none;border:1px solid #1e293b">V8</a>
      <a href="/v9" style="color:#6b7280;font-size:13px;padding:4px 12px;border-radius:6px;text-decoration:none;border:1px solid #1e293b">V9</a>
      <a href="/compare" style="color:#6b7280;font-size:13px;padding:4px 12px;border-radius:6px;text-decoration:none;border:1px solid #1e293b">Compare</a>
      <a href="/agent" style="color:#e879f9;font-size:13px;padding:4px 12px;border-radius:6px;text-decoration:none;border:1px solid #581c87">Agent</a>
    </div>
    <p class="font-bold tracking-widest text-base" style="color:#f59e0b">V4 STRATEGY</p>
    <div style="width:160px"></div>
  </div>
</div>
<div class="grid gap-3 px-4 py-4" style="grid-template-columns:1fr 1fr 1fr 1fr">
  <div class="card"><div class="label">Bets</div><div id="s-bets" class="big" style="color:#f59e0b">0</div></div>
  <div class="card"><div class="label">Win Rate</div><div id="s-wr" class="big">-</div></div>
  <div class="card"><div class="label">P&L</div><div id="s-pnl" class="big">-</div></div>
  <div class="card"><div class="label">Pending</div><div id="s-pending" class="big dim">0</div></div>
</div>
<div class="px-4 pb-4"><div class="card">
  <div class="label">V4 Shadow Bets (same market data, different filters)</div>
  <div class="overflow-x-auto"><table class="w-full text-sm" style="border-collapse:collapse">
    <thead><tr style="color:#4b5563;border-bottom:1px solid #1e293b;text-align:left">
      <th class="pb-2 pr-4">Time</th><th class="pb-2 pr-4">Asset</th><th class="pb-2 pr-4">Dir</th><th class="pb-2 pr-4 text-right">Size</th>
      <th class="pb-2 pr-4">Source</th><th class="pb-2 pr-4 text-right">Token</th><th class="pb-2 pr-4 text-right">Conf</th>
      <th class="pb-2 pr-4">Actual</th><th class="pb-2 pr-4">Result</th><th class="pb-2 text-right">P&L</th>
    </tr></thead>
    <tbody id="s-tbody"><tr><td colspan="10" class="dim py-6 text-center">Waiting for v4 shadow bets...</td></tr></tbody>
  </table></div>
</div></div>
<script>
const fmt=n=>n.toLocaleString('en-US',{minimumFractionDigits:2,maximumFractionDigits:2});
async function poll(){try{const r=await fetch('/api/shadow');const d=await r.json();
  document.getElementById('s-bets').textContent=(d.wins+d.losses)||0;
  const wr=d.wins+d.losses>0?((d.wins/(d.wins+d.losses))*100).toFixed(0)+'%':'-';
  document.getElementById('s-wr').innerHTML=`<span style="color:${d.win_rate>=50?'#10b981':'#ef4444'}">${wr}</span>`;
  const p=d.pnl||0;document.getElementById('s-pnl').innerHTML=`<span style="color:${p>=0?'#10b981':'#ef4444'}">${p>=0?'+':''}$${fmt(p)}</span>`;
  document.getElementById('s-pending').textContent=d.pending||0;
  const tb=document.getElementById('s-tbody');
  if(!d.bets||!d.bets.length){tb.innerHTML='<tr><td colspan="10" class="dim py-6 text-center">No v4 shadow bets yet...</td></tr>';return;}
  tb.innerHTML=d.bets.map(b=>{const dc=b.direction==='Up'?'#10b981':'#ef4444';
    const act=b.resolved?`<span style="color:${b.actual==='Up'?'#10b981':'#ef4444'}">${b.actual}</span>`:'<span class="dim">-</span>';
    const chk=b.confirmed?' \u2705':' \u23f3';
    const res=!b.resolved?'<span style="color:#f59e0b">\u23f3 PENDING</span>':b.won?`<span class="up">WIN${chk}</span>`:`<span class="dn">LOSS${chk}</span>`;
    const pnl=!b.resolved?'<span class="dim">-</span>':b.pnl>=0?`<span class="up">+$${fmt(b.pnl)}</span>`:`<span class="dn">-$${fmt(Math.abs(b.pnl))}</span>`;
    const ac=b.asset==='sol'?'#9945FF':'#f7931a';
    const srcFmt={'oracle_lock':'oracle','oracle+binance':'ora+bnb','data_collector':'data','v6_data_driven':'v6','v7_proven_edge':'v7','v8_consensus':'v8','v9_golden_zone':'v9'};
    const src=srcFmt[b.signal_source]||b.signal_source||'-';
    return`<tr style="border-bottom:1px solid #111827"><td class="py-2 pr-4 dim">${b.time}</td><td class="pr-4"><span style="color:${ac};font-weight:700">${(b.asset||'btc').toUpperCase()}</span></td><td class="pr-4"><span style="color:${dc}">${b.direction}</span></td><td class="pr-4 text-right">$${b.size.toFixed(0)}</td><td class="pr-4 dim">${src}</td><td class="pr-4 text-right">${b.token.toFixed(3)}</td><td class="pr-4 text-right dim">${(b.conf*100).toFixed(0)}%</td><td class="pr-4">${act}</td><td class="pr-4">${res}</td><td class="text-right">${pnl}</td></tr>`;
  }).join('');}catch(_){}}
poll();setInterval(poll,3000);
</script></body></html>"""

COMPARE_HTML = r"""<!DOCTYPE html>
<html lang="en"><head><meta charset="UTF-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>V4 vs V5 Compare</title><script src="https://cdn.tailwindcss.com"></script>
<style>*{font-family:'Courier New',Courier,monospace}body{background:#030712}.card{background:#0c1220;border:1px solid #1e293b;border-radius:12px;padding:16px}.label{color:#4b5563;font-size:11px;text-transform:uppercase;letter-spacing:.1em;margin-bottom:8px}.big{font-size:28px;font-weight:700}.up{color:#10b981}.dn{color:#ef4444}.dim{color:#6b7280}</style>
</head><body class="text-gray-100 min-h-screen">
<div style="background:#080f1c;border-bottom:1px solid #0e4f5e" class="px-6 py-3">
  <div class="flex items-center justify-between">
    <div class="flex items-center gap-2" style="flex-wrap:wrap">
      <a href="/" style="color:#6b7280;font-size:13px;padding:4px 12px;border-radius:6px;text-decoration:none;border:1px solid #1e293b">V5 Main</a>
      <a href="/arb" style="color:#6b7280;font-size:13px;padding:4px 12px;border-radius:6px;text-decoration:none;border:1px solid #1e293b">V4</a>
      <a href="/data" style="color:#6b7280;font-size:13px;padding:4px 12px;border-radius:6px;text-decoration:none;border:1px solid #1e293b">Data</a>
      <a href="/v6" style="color:#6b7280;font-size:13px;padding:4px 12px;border-radius:6px;text-decoration:none;border:1px solid #1e293b">V6</a>
      <a href="/v5plus" style="color:#6b7280;font-size:13px;padding:4px 12px;border-radius:6px;text-decoration:none;border:1px solid #1e293b">V5+</a>
      <a href="/v7" style="color:#6b7280;font-size:13px;padding:4px 12px;border-radius:6px;text-decoration:none;border:1px solid #1e293b">V7</a>
      <a href="/v8" style="color:#6b7280;font-size:13px;padding:4px 12px;border-radius:6px;text-decoration:none;border:1px solid #1e293b">V8</a>
      <a href="/v9" style="color:#6b7280;font-size:13px;padding:4px 12px;border-radius:6px;text-decoration:none;border:1px solid #1e293b">V9</a>
      <a href="/compare" style="color:#a78bfa;font-weight:700;font-size:13px;padding:4px 12px;background:#1e293b;border-radius:6px;text-decoration:none">Compare</a>
    </div>
    <p class="font-bold tracking-widest text-base" style="color:#a78bfa">STRATEGY COMPARISON</p>
    <div style="width:160px"></div>
  </div>
</div>
<!-- All strategies in clean grid -->
<div class="grid gap-3 px-4 py-4" style="grid-template-columns:1fr 1fr 1fr 1fr 1fr 1fr 1fr">
  <div class="card" style="border-color:#22d3ee">
    <div class="label" style="color:#22d3ee">V5 Main</div>
    <div class="text-xs dim mb-1">Oracle + token gate + learner</div>
    <div id="v5-bets" class="big" style="color:#22d3ee">0</div>
    <div class="dim text-xs">bets</div>
    <div id="v5-wr" class="mid mt-1">-</div>
    <div class="dim text-xs">win rate</div>
    <div id="v5-pnl" class="mid mt-1">-</div>
    <div class="dim text-xs">P&L</div>
  </div>
  <div class="card" style="border-color:#f59e0b">
    <div class="label" style="color:#f59e0b">V4</div>
    <div class="text-xs dim mb-1">Oracle + Thompson timing</div>
    <div id="v4-bets" class="big" style="color:#f59e0b">0</div>
    <div class="dim text-xs">bets</div>
    <div id="v4-wr" class="mid mt-1">-</div>
    <div class="dim text-xs">win rate</div>
    <div id="v4-pnl" class="mid mt-1">-</div>
    <div class="dim text-xs">P&L</div>
  </div>
  <div class="card" style="border-color:#60a5fa">
    <div class="label" style="color:#60a5fa">Data</div>
    <div class="text-xs dim mb-1">Every window, scored signals</div>
    <div id="da-bets" class="big" style="color:#60a5fa">0</div>
    <div class="dim text-xs">bets</div>
    <div id="da-wr" class="mid mt-1">-</div>
    <div class="dim text-xs">win rate</div>
    <div id="da-pnl" class="mid mt-1">-</div>
    <div class="dim text-xs">P&L</div>
  </div>
  <div class="card" style="border-color:#a78bfa">
    <div class="label" style="color:#a78bfa">V6</div>
    <div class="text-xs dim mb-1">Data-driven, multi-source $20-24</div>
    <div id="v6-bets" class="big" style="color:#a78bfa">0</div>
    <div class="dim text-xs">bets</div>
    <div id="v6-wr" class="mid mt-1">-</div>
    <div class="dim text-xs">win rate</div>
    <div id="v6-pnl" class="mid mt-1">-</div>
    <div class="dim text-xs">P&L</div>
  </div>
  <div class="card" style="border-color:#fbbf24">
    <div class="label" style="color:#fbbf24">V5+</div>
    <div class="text-xs dim mb-1">OBI + Pyth + Kelly sizing</div>
    <div id="v5p-bets" class="big" style="color:#fbbf24">0</div>
    <div class="dim text-xs">bets</div>
    <div id="v5p-wr" class="mid mt-1">-</div>
    <div class="dim text-xs">win rate</div>
    <div id="v5p-pnl" class="mid mt-1">-</div>
    <div class="dim text-xs">P&L</div>
  </div>
  <div class="card" style="border-color:#fb923c">
    <div class="label" style="color:#fb923c">V7</div>
    <div class="text-xs dim mb-1">Proven edge, strict filters $18-20</div>
    <div id="v7-bets" class="big" style="color:#fb923c">0</div>
    <div class="dim text-xs">bets</div>
    <div id="v7-wr" class="mid mt-1">-</div>
    <div class="dim text-xs">win rate</div>
    <div id="v7-pnl" class="mid mt-1">-</div>
    <div class="dim text-xs">P&L</div>
  </div>
  <div class="card" style="border-color:#14b8a6">
    <div class="label" style="color:#14b8a6">V8</div>
    <div class="text-xs dim mb-1">Consensus engine, multi-exchange</div>
    <div id="v8-bets" class="big" style="color:#14b8a6">0</div>
    <div class="dim text-xs">bets</div>
    <div id="v8-wr" class="mid mt-1">-</div>
    <div class="dim text-xs">win rate</div>
    <div id="v8-pnl" class="mid mt-1">-</div>
    <div class="dim text-xs">P&L</div>
  </div>
  <div class="card" style="border-color:#f43f5e">
    <div class="label" style="color:#f43f5e">V9</div>
    <div class="text-xs dim mb-1">Golden zone, 100% WR filters</div>
    <div id="v9-bets" class="big" style="color:#f43f5e">0</div>
    <div class="dim text-xs">bets</div>
    <div id="v9-wr" class="mid mt-1">-</div>
    <div class="dim text-xs">win rate</div>
    <div id="v9-pnl" class="mid mt-1">-</div>
    <div class="dim text-xs">P&L</div>
  </div>
</div>
<!-- Winner banner -->
<div class="px-4 pb-2"><div class="card" style="text-align:center">
  <div class="label">Current Leader</div>
  <div id="leader" class="big">Collecting data...</div>
</div></div>
<script>
const fmt=n=>n.toLocaleString('en-US',{minimumFractionDigits:2,maximumFractionDigits:2});
function fillCard(prefix,data,color){
  document.getElementById(prefix+'-bets').textContent=data.total;
  const wr=data.total>0?((data.wins/data.total)*100).toFixed(0)+'%':'-';
  document.getElementById(prefix+'-wr').innerHTML=`<span style="color:${data.win_rate>=50?'#10b981':'#ef4444'}">${wr}</span>`;
  const p=data.pnl||0;
  document.getElementById(prefix+'-pnl').innerHTML=`<span style="color:${p>=0?'#10b981':'#ef4444'}">${p>=0?'+':''}$${fmt(p)}</span>`;
}
async function poll(){try{const r=await fetch('/api/compare');const d=await r.json();
  fillCard('v5',d.v5,'#22d3ee');
  fillCard('v4',d.v4,'#f59e0b');
  if(d.data) fillCard('da',d.data,'#60a5fa');
  if(d.v6) fillCard('v6',d.v6,'#a78bfa');
  if(d.v5plus) fillCard('v5p',d.v5plus,'#fbbf24');
  if(d.v7) fillCard('v7',d.v7,'#fb923c');
  if(d.v8) fillCard('v8',d.v8,'#14b8a6');
  if(d.v9) fillCard('v9',d.v9,'#f43f5e');
  // Find leader by P&L
  const all=[{name:'V5',pnl:d.v5.pnl,color:'#22d3ee',total:d.v5.total},{name:'V4',pnl:d.v4.pnl,color:'#f59e0b',total:d.v4.total}];
  if(d.data) all.push({name:'Data',pnl:d.data.pnl,color:'#60a5fa',total:d.data.total});
  if(d.v6) all.push({name:'V6',pnl:d.v6.pnl,color:'#a78bfa',total:d.v6.total});
  if(d.v5plus) all.push({name:'V5+',pnl:d.v5plus.pnl,color:'#fbbf24',total:d.v5plus.total});
  if(d.v7) all.push({name:'V7',pnl:d.v7.pnl,color:'#fb923c',total:d.v7.total});
  if(d.v8) all.push({name:'V8',pnl:d.v8.pnl,color:'#14b8a6',total:d.v8.total});
  if(d.v9) all.push({name:'V9',pnl:d.v9.pnl,color:'#f43f5e',total:d.v9.total});
  const active=all.filter(s=>s.total>0);
  if(active.length>0){const best=active.reduce((a,b)=>a.pnl>b.pnl?a:b);
    document.getElementById('leader').innerHTML=`<span style="color:${best.color}">${best.name}</span> <span class="dim text-lg">+$${fmt(best.pnl)}</span>`;
  }else{document.getElementById('leader').innerHTML='<span class="dim">Waiting for bets...</span>';}
}catch(_){}}
poll();setInterval(poll,3000);
</script></body></html>"""


# ---------------------------------------------------------------------------
# WebUI class
# ---------------------------------------------------------------------------

class WebUI:
    MAX_ACTIVITY = 100  # keep last N events

    def __init__(
        self,
        demo_tracker: "DemoTracker",
        btc_oracle: "ChainlinkOracle",
        sol_oracle: "ChainlinkSolOracle" = None,
        learner: "Learner" = None,
        arb_monitor=None,
        strategy_agent=None,
        # Legacy params (ignored, kept for compatibility)
        shadow_tracker=None, data_tracker=None, v6_tracker=None,
        v5plus_tracker=None, v7_tracker=None, v8_tracker=None, v9_tracker=None,
    ):
        self.strategy_agent = strategy_agent
        self.tracker     = demo_tracker
        self.btc_oracle  = btc_oracle
        self.sol_oracle  = sol_oracle
        self.learner     = learner
        self.arb_monitor = arb_monitor
        self._start_time = time.time()

        # BTC state
        self.btc_price:          float          = 0.0
        self._btc_prev_price:    float          = 0.0
        self.btc_open_price:     Optional[float] = None
        self.btc_market:         Optional["BtcMarket"] = None
        self._btc_move_usd:      Optional[float] = None
        self._btc_min_move_usd:  float          = 125.0
        self._btc_last_signal:   Optional[str]  = None
        self._btc_price_history: list[float]    = []

        # SOL state
        self.sol_price:          float          = 0.0
        self._sol_prev_price:    float          = 0.0
        self.sol_open_price:     Optional[float] = None
        self.sol_market:         Optional["SolMarket"] = None
        self._sol_move_usd:      Optional[float] = None
        self._sol_min_move_usd:  float          = 1.50
        self._sol_last_signal:   Optional[str]  = None
        self._sol_price_history: list[float]    = []

        # Wallet
        self.wallet_balance: Optional[float] = None
        self.mode: str = "DEMO"

        # Activity log (skips, fails, etc.)
        self._activity_log: list[dict] = []

        # Thinking log (replaces old thinking bubble)
        self._thinking_log: list[dict] = []
        self.MAX_THINKING = 50

        self._clients: Set[WebSocket] = set()
        self._state:   dict           = {}
        self._tick_count: int         = 0

        self.app = FastAPI()
        self._setup_routes()

    def _setup_routes(self):
        app = self.app

        @app.get("/", response_class=HTMLResponse)
        async def index():
            return HTML

        @app.get("/arb", response_class=HTMLResponse)
        async def arb_page():
            return ARB_HTML

        @app.get("/compare", response_class=HTMLResponse)
        async def compare_page():
            return COMPARE_HTML

        @app.get("/agent", response_class=HTMLResponse)
        async def agent_page():
            return self._agent_dashboard()

        @app.get("/data", response_class=HTMLResponse)
        async def data_page():
            return self._data_page()

        @app.get("/api/agent")
        async def agent_api():
            if self.strategy_agent:
                return self.strategy_agent.get_dashboard_data()
            return {}

        @app.post("/api/agent/reset")
        async def agent_reset():
            if self.strategy_agent:
                self.strategy_agent.reset_stats()
                return {"status": "ok", "message": "Stats reset — strategies preserved"}
            return {"status": "error", "message": "Agent not running"}

        @app.post("/api/dashboard/reset")
        async def dashboard_reset():
            self.tracker.reset_stats()
            return {"status": "ok", "message": "Dashboard reset — balance $1,000"}

        @app.get("/api/regime")
        async def regime_api():
            if self.strategy_agent and self.strategy_agent.regime_detector:
                return self.strategy_agent.regime_detector.to_dict()
            return {"regime": "unknown"}

        @app.get("/api/active-strategy")
        async def active_strategy_api():
            if self.strategy_agent:
                return self.strategy_agent.get_active_strategy_info()
            return {"name": None, "active": False}

        @app.get("/api/shadow")
        async def shadow_api():
            # Legacy endpoint — return empty data
            return {"wins": 0, "losses": 0, "pnl": 0, "win_rate": 0, "pending": 0, "bets": []}
            return {
                "wins": st.wins, "losses": st.losses,
                "pnl": st.total_pnl, "win_rate": st.win_rate,
                "pending": sum(1 for b in st.bets if not b.resolved),
                "bets": bets,
            }

        @app.get("/api/compare")
        async def compare_api():
            def build_stats(tracker):
                if not tracker:
                    return {"total": 0, "wins": 0, "losses": 0, "pnl": 0, "win_rate": 0, "bets": []}
                bets = []
                for b in tracker.recent(15):
                    bets.append({
                        "time": time.strftime("%H:%M:%S", time.localtime(b.placed_at)),
                        "direction": b.direction, "size": b.bet_size,
                        "resolved": b.resolved, "won": b.won, "pnl": b.pnl,
                    })
                return {
                    "total": tracker.wins + tracker.losses,
                    "wins": tracker.wins, "losses": tracker.losses,
                    "pnl": tracker.total_pnl, "win_rate": tracker.win_rate,
                    "bets": bets,
                }
            return {
                "v4": build_stats(self.shadow_tracker),
                "v5": build_stats(self.tracker),
                "data": build_stats(self.data_tracker),
                "v6": build_stats(self.v6_tracker),
                "v5plus": build_stats(self.v5plus_tracker),
                "v7": build_stats(self.v7_tracker),
                "v8": build_stats(self.v8_tracker),
                "v9": build_stats(self.v9_tracker),
            }

        @app.get("/api/strategy/{name}")
        async def strategy_api(name: str):
            tracker_map = {
                "data": self.data_tracker,
                "v4": self.shadow_tracker,
                "v6": self.v6_tracker,
                "v5plus": self.v5plus_tracker,
                "v7": self.v7_tracker,
                "v8": self.v8_tracker,
                "v9": self.v9_tracker,
            }
            t = tracker_map.get(name)
            if not t:
                return {"wins": 0, "losses": 0, "pnl": 0, "win_rate": 0, "bets": []}
            bets = []
            for b in t.recent(20):
                asset = "sol" if "sol-" in b.slug else "btc"
                bets.append({
                    "time": time.strftime("%H:%M:%S", time.localtime(b.placed_at)),
                    "asset": asset,
                    "direction": b.direction, "size": b.bet_size,
                    "token": b.token_price, "conf": b.confidence,
                    "signal_source": getattr(b, 'signal_source', ''),
                    "actual": b.actual_outcome or "", "resolved": b.resolved,
                    "won": b.won, "pnl": b.pnl,
                    "confirmed": getattr(b, 'confirmed', False),
                })
            return {
                "wins": t.wins, "losses": t.losses,
                "pnl": t.total_pnl, "win_rate": t.win_rate,
                "pending": sum(1 for b in t.bets if not b.resolved),
                "bets": bets,
            }

        @app.get("/api/arb")
        async def arb_api():
            if self.arb_monitor:
                return {
                    "stats": self.arb_monitor.stats,
                    "recent_opportunities": self.arb_monitor.recent(30),
                    "executed": list(reversed(self.arb_monitor.executed[-20:])),
                }
            return {"stats": {}, "recent_opportunities": [], "executed": []}

        @app.websocket("/ws")
        async def ws_endpoint(ws: WebSocket):
            await ws.accept()
            self._clients.add(ws)
            try:
                if self._state:
                    await ws.send_text(json.dumps(self._state))
                while True:
                    await asyncio.sleep(30)
            except WebSocketDisconnect:
                pass
            finally:
                self._clients.discard(ws)

    # ------------------------------------------------------------------
    # Activity log + Thinking API
    # ------------------------------------------------------------------

    def _agent_dashboard(self) -> str:
        """Generate the autonomous agent dashboard page."""
        return r"""<!DOCTYPE html><html lang="en"><head><meta charset="UTF-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Strategy Agent</title><script src="https://cdn.tailwindcss.com"></script>
<style>*{font-family:'Courier New',Courier,monospace}body{background:#030712}.card{background:#0c1220;border:1px solid #1e293b;border-radius:12px;padding:16px}.label{color:#4b5563;font-size:11px;text-transform:uppercase;letter-spacing:.1em;margin-bottom:8px}.big{font-size:28px;font-weight:700}.mid{font-size:20px;font-weight:700}.up{color:#10b981}.dn{color:#ef4444}.dim{color:#6b7280}tr:hover{background:rgba(255,255,255,.02)}</style>
</head><body class="text-gray-100 min-h-screen">
<div style="background:#080f1c;border-bottom:1px solid #0e4f5e" class="px-6 py-3">
  <div class="flex items-center justify-between">
    <div class="flex items-center gap-2" style="flex-wrap:wrap">
      <a href="/" style="color:#6b7280;font-size:13px;padding:4px 12px;border-radius:6px;text-decoration:none;border:1px solid #1e293b">Dashboard</a>
      <a href="/agent" style="color:#e879f9;font-weight:700;font-size:13px;padding:4px 12px;background:#1e293b;border-radius:6px;text-decoration:none">Agent Lab</a>
      <a href="/data" style="color:#60a5fa;font-size:13px;padding:4px 12px;border-radius:6px;text-decoration:none;border:1px solid #1e3a5f">Data</a>
    </div>
    <p class="font-bold tracking-widest text-base" style="color:#e879f9">AUTONOMOUS STRATEGY AGENT</p>
    <div style="width:160px;text-align:right">
      <button id="reset-btn" onclick="resetStats()" style="background:#1e293b;color:#ef4444;border:1px solid #ef4444;border-radius:6px;padding:4px 14px;font-size:12px;cursor:pointer;font-family:inherit;font-weight:600;transition:all .15s" onmouseover="this.style.background='#ef4444';this.style.color='#fff'" onmouseout="this.style.background='#1e293b';this.style.color='#ef4444'">Reset Stats</button>
    </div>
  </div>
</div>

<!-- Agent stats -->
<div class="grid gap-3 px-4 py-4" style="grid-template-columns:repeat(8,1fr)">
  <div class="card"><div class="label">Balance</div><div id="a-bal" class="big" style="color:#22d3ee">-</div></div>
  <div class="card"><div class="label">Total P&L</div><div id="a-pnl" class="big">-</div></div>
  <div class="card"><div class="label">Wins</div><div id="a-wins" class="big up">0</div></div>
  <div class="card"><div class="label">Losses</div><div id="a-losses" class="big dn">0</div></div>
  <div class="card"><div class="label">Win Rate</div><div id="a-wr" class="big">-</div></div>
  <div class="card"><div class="label">Generation</div><div id="a-gen" class="big" style="color:#e879f9">0</div></div>
  <div class="card"><div class="label">Strategies</div><div id="a-active" class="big" style="color:#e879f9">0</div></div>
  <div class="card"><div class="label">Next Eval</div><div id="a-eval" class="big dim">-</div></div>
</div>

<!-- Lifetime stats -->
<div class="px-4 pb-3">
  <div class="card" style="padding:8px 16px">
    <div class="flex items-center gap-6 text-xs">
      <span class="dim">LIFETIME:</span>
      <span id="a-lt-created" class="dim">-</span>
      <span id="a-lt-killed" class="dim">-</span>
      <span id="a-lt-killed-pnl" class="dim">-</span>
      <span id="a-lt-regime" class="dim">-</span>
      <span id="a-lt-matrix" class="dim">-</span>
    </div>
  </div>
</div>

<!-- Strategy rankings table -->
<div class="px-4 pb-3"><div class="card">
  <div class="label">Strategy Rankings (sorted by P&L)</div>
  <div class="overflow-x-auto" style="max-height:350px;overflow-y:auto">
    <table class="w-full text-sm" style="border-collapse:collapse">
      <thead><tr style="color:#4b5563;border-bottom:1px solid #1e293b;text-align:left;position:sticky;top:0;background:#0c1220">
        <th class="pb-2 pr-4">Strategy</th><th class="pb-2 pr-4 text-right">Bets</th>
        <th class="pb-2 pr-4 text-right">W/L</th><th class="pb-2 pr-4 text-right">WR</th>
        <th class="pb-2 pr-4 text-right">P&L</th><th class="pb-2 pr-4 text-right">ROI</th>
        <th class="pb-2 pr-4 text-right">$/bet</th>
        <th class="pb-2 pr-4">Streak</th><th class="pb-2 pr-4">Score</th>
        <th class="pb-2 pr-4">95% CI</th><th class="pb-2 pr-4">Sig?</th>
        <th class="pb-2 pr-4">Dir Src</th><th class="pb-2 pr-4">Token Range</th>
        <th class="pb-2 pr-4">Move Max</th><th class="pb-2 pr-4">Timing</th>
      </tr></thead>
      <tbody id="a-strategies"><tr><td colspan="11" class="dim py-4 text-center">Loading...</td></tr></tbody>
    </table>
  </div>
</div></div>

<!-- Recent bets -->
<div class="px-4 pb-3"><div class="card">
  <div class="label">Recent Agent Bets</div>
  <div class="overflow-x-auto" style="max-height:250px;overflow-y:auto">
    <table class="w-full text-sm" style="border-collapse:collapse">
      <thead><tr style="color:#4b5563;border-bottom:1px solid #1e293b;text-align:left;position:sticky;top:0;background:#0c1220">
        <th class="pb-2 pr-4">Time</th><th class="pb-2 pr-4">Strategy</th>
        <th class="pb-2 pr-4">Dir</th><th class="pb-2 pr-4 text-right">Size</th>
        <th class="pb-2 pr-4 text-right">Token</th><th class="pb-2 pr-4">Actual</th>
        <th class="pb-2 pr-4">Result</th><th class="pb-2 text-right">P&L</th>
      </tr></thead>
      <tbody id="a-bets-table"><tr><td colspan="7" class="dim py-4 text-center">No bets yet...</td></tr></tbody>
    </table>
  </div>
</div></div>

<!-- Evolution History -->
<div class="px-4 pb-3"><div class="card">
  <div class="label">Evolution History</div>
  <div id="a-evo" style="max-height:200px;overflow-y:auto;font-size:12px" class="dim">Waiting for first evolution...</div>
</div></div>

<!-- Agent log -->
<div class="px-4 pb-8"><div class="card">
  <div class="label">Agent Decision Log</div>
  <div id="a-log" style="max-height:200px;overflow-y:auto;font-size:12px" class="dim">Waiting for agent activity...</div>
</div></div>

<script>
const fmt=n=>n.toLocaleString('en-US',{minimumFractionDigits:2,maximumFractionDigits:2});
async function resetStats(){
  if(!confirm('Reset all P&L, win/loss stats, and balance?\n\nStrategies, learned params, and evolution data will be preserved.'))return;
  try{const r=await fetch('/api/agent/reset',{method:'POST'});const d=await r.json();if(d.status==='ok'){poll();}else{alert('Reset failed: '+d.message);}}catch(e){alert('Reset error: '+e);}
}
async function poll(){try{
  const r=await fetch('/api/agent');const d=await r.json();
  document.getElementById('a-gen').textContent=d.generation||0;
  document.getElementById('a-active').textContent=d.active_strategies||0;
  document.getElementById('a-wins').textContent=d.total_wins||0;
  document.getElementById('a-losses').textContent=d.total_losses||0;
  const wr=d.total_wins+d.total_losses>0?((d.total_wins/(d.total_wins+d.total_losses))*100).toFixed(0)+'%':'-';
  document.getElementById('a-wr').innerHTML=`<span style="color:${d.win_rate>=50?'#10b981':'#ef4444'}">${wr}</span>`;
  const p=d.total_pnl||0;
  document.getElementById('a-pnl').innerHTML=`<span style="color:${p>=0?'#10b981':'#ef4444'}">${p>=0?'+':''}$${fmt(p)}</span>`;
  const bal=d.balance||10000;
  const balColor=bal>=d.starting_balance?'#10b981':bal>=d.starting_balance*0.9?'#f59e0b':'#ef4444';
  document.getElementById('a-bal').innerHTML=`<span style="color:${balColor}">$${fmt(bal)}</span>`;
  document.getElementById('a-eval').textContent=d.next_eval_in+' windows';

  // Lifetime stats
  const lt=d.lifetime||{};
  document.getElementById('a-lt-created').textContent=`${lt.total_strategies_created||0} strategies created`;
  document.getElementById('a-lt-killed').textContent=`${lt.total_strategies_killed||0} killed`;
  const kp=lt.killed_pnl||0;
  document.getElementById('a-lt-killed-pnl').innerHTML=`Killed PnL: <span style="color:${kp>=0?'#10b981':'#ef4444'}">$${fmt(kp)}</span> (${lt.killed_wins||0}W/${lt.killed_losses||0}L)`;
  const rg=d.regime||{};
  document.getElementById('a-lt-regime').textContent=`Regime: ${rg.regime||'?'} (${rg.total_windows||0} windows)`;
  document.getElementById('a-lt-matrix').textContent=`Matrix: ${rg.matrix_strategies||0} strategies tracked`;

  // Strategy table
  const st=document.getElementById('a-strategies');
  if(!d.strategies||!d.strategies.length){st.innerHTML='<tr><td colspan="11" class="dim py-4 text-center">No strategies yet...</td></tr>';
  }else{
    const activeName=(d.active_strategy||{}).name||'';
    st.innerHTML=d.strategies.map(s=>{
      const p=s.params||{};
      const wr=s.total_bets>0?((s.wins/s.total_bets)*100).toFixed(0)+'%':'-';
      const wrc=s.win_rate>=55?'#10b981':s.win_rate>=45?'#f59e0b':'#ef4444';
      const pnlc=s.total_pnl>=0?'#10b981':'#ef4444';
      const tp=`${(p.token_price_min||0).toFixed(2)}-${(p.token_price_max||1).toFixed(2)}`;
      const mv=p.move_pct_max>=100?'any':(p.move_pct_max||0).toFixed(2)+'%';
      const tm=`${p.timing_end||3}-${p.timing_start||25}s`;
      const oc=(p.oracle_min_cert||0.7).toFixed(0)+'%';
      const streak=(s.recent||'').split('').map(c=>c==='W'?'<span class="up">W</span>':'<span class="dn">L</span>').join('');
      const vrf=s.confirmed_count||0;const unv=s.unconfirmed_count||0;
      const vrfStr=unv>0?`${vrf}<span class="dim">+${unv}?</span>`:vrf;
      const isActive=s.name===activeName;
      const rowBg=isActive?'background:rgba(232,121,249,.08);border-left:3px solid #e879f9':'border-bottom:1px solid #111827';
      const liveTag=isActive?'<span style="background:#581c87;color:#e879f9;padding:1px 5px;border-radius:3px;font-size:9px;margin-left:4px;font-weight:700">LIVE</span>':'';
      return `<tr style="${rowBg}">
        <td class="py-1 pr-4" style="color:#e879f9;font-size:11px">${s.name}${liveTag}</td>
        <td class="pr-4 text-right">${s.total_bets}</td>
        <td class="pr-4 text-right">${s.wins}W/${s.losses}L</td>
        <td class="pr-4 text-right"><span style="color:${wrc}">${wr}</span></td>
        <td class="pr-4 text-right"><span style="color:${pnlc}">${s.total_pnl>=0?'+':''}$${fmt(s.total_pnl)}</span></td>
        <td class="pr-4 text-right">${s.total_bets>0?(s.roi).toFixed(1)+'%':'-'}</td>
        <td class="pr-4 text-right">${s.total_bets>0?'$'+s.per_bet.toFixed(2):'-'}</td>
        <td class="pr-4" style="font-size:10px">${streak||'-'}</td>
        <td class="pr-4 text-right" style="font-size:10px;color:${s.score>=10?'#10b981':s.score>=0?'#6b7280':'#ef4444'}">${s.score||0}</td>
        <td class="pr-4 dim" style="font-size:10px">${s.total_bets>0?s.ci_low+'%-'+s.ci_high+'%':'-'}</td>
        <td class="pr-4" style="font-size:10px;color:${s.significant?'#10b981':'#6b7280'}">${s.significant?'YES':s.total_bets>=8?'no':'-'}</td>
        <td class="pr-4" style="font-size:10px;color:#e879f9">${(p.direction_source||'oracle').slice(0,8)}</td>
        <td class="pr-4 dim" style="font-size:10px">${tp}</td>
        <td class="pr-4 dim" style="font-size:10px">${mv}</td>
        <td class="pr-4 dim" style="font-size:10px">${tm}</td>
      </tr>`;
    }).join('');
  }

  // Recent bets
  const bt=document.getElementById('a-bets-table');
  if(!d.recent_bets||!d.recent_bets.length){bt.innerHTML='<tr><td colspan="7" class="dim py-4 text-center">No bets yet...</td></tr>';
  }else{
    bt.innerHTML=d.recent_bets.map(b=>{
      const dc=b.direction==='Up'?'#10b981':'#ef4444';
      const chk=b.confirmed?' \u2705':' \u23f3';
      const res=!b.resolved?'<span style="color:#f59e0b">\u23f3</span>':b.won?`<span class="up">W${chk}</span>`:`<span class="dn">L${chk}</span>`;
      const pnl=!b.resolved?'-':b.pnl>=0?`<span class="up">+$${fmt(b.pnl)}</span>`:`<span class="dn">-$${fmt(Math.abs(b.pnl))}</span>`;
      const act=b.resolved&&b.actual_outcome?`<span style="color:${b.actual_outcome==='Up'?'#10b981':'#ef4444'}">${b.actual_outcome}</span>`:'<span class="dim">-</span>';
      return `<tr style="border-bottom:1px solid #111827">
        <td class="py-1 pr-4 dim" style="font-size:11px">${b.time}</td>
        <td class="pr-4" style="color:#e879f9;font-size:11px">${b.strategy}</td>
        <td class="pr-4"><span style="color:${dc}">${b.direction}</span></td>
        <td class="pr-4 text-right">$${b.bet_size.toFixed(0)}</td>
        <td class="pr-4 text-right">${b.token_price.toFixed(3)}</td>
        <td class="pr-4">${act}</td>
        <td class="pr-4">${res}</td>
        <td class="text-right">${pnl}</td>
      </tr>`;
    }).join('');
  }

  // Evolution history
  const evo=document.getElementById('a-evo');
  if(d.evolution_history&&d.evolution_history.length){
    evo.innerHTML=d.evolution_history.map(e=>{
      const top3=e.top_3?e.top_3.map(t=>`<span style="color:#e879f9">${t.name}</span>(${t.bets}b,${t.wr.toFixed(0)}%,$${fmt(t.pnl)})`).join(' | '):'';
      return `<div style="border-bottom:1px solid #111827;padding:4px 0">
        <span style="color:#e879f9;font-weight:700">Gen ${e.generation}</span>
        <span class="dim" style="font-size:10px;margin-left:8px">${e.timestamp||''}</span>
        <span style="margin-left:8px">${e.active} strategies, ${e.total_bets} bets, P&L <span style="color:${e.total_pnl>=0?'#10b981':'#ef4444'}">$${fmt(e.total_pnl)}</span></span>
        <div style="font-size:10px;margin-top:2px">Top: ${top3}</div>
      </div>`;
    }).reverse().join('');
  }

  // Log
  const lg=document.getElementById('a-log');
  if(d.log&&d.log.length){
    lg.innerHTML=d.log.map(l=>{
      const tc=l.type==='kill'?'#ef4444':l.type==='spawn'||l.type==='evolve'?'#10b981':l.type==='init'?'#e879f9':l.type==='correct'?'#f59e0b':l.type==='reset'?'#22d3ee':'#6b7280';
      return `<div style="border-bottom:1px solid #111827;padding:3px 0"><span class="dim" style="font-size:10px">${l.time} gen${l.gen}</span> <span style="color:${tc};font-size:11px;font-weight:600">${l.type.toUpperCase()}</span> <span style="font-size:11px">${l.message}</span> <span class="dim" style="font-size:10px">P&L:$${fmt(l.pnl||0)}</span></div>`;
    }).join('');
  }
}catch(e){console.error(e)}}
poll();setInterval(poll,3000);
</script></body></html>"""

    def _data_page(self) -> str:
        """Generate the data analysis page."""
        return r"""<!DOCTYPE html><html lang="en"><head><meta charset="UTF-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Market Data</title><script src="https://cdn.tailwindcss.com"></script>
<style>*{font-family:'Courier New',Courier,monospace}body{background:#030712}.card{background:#0c1220;border:1px solid #1e293b;border-radius:12px;padding:16px}.label{color:#4b5563;font-size:11px;text-transform:uppercase;letter-spacing:.1em;margin-bottom:8px}.big{font-size:28px;font-weight:700}.mid{font-size:20px;font-weight:700}.up{color:#10b981}.dn{color:#ef4444}.dim{color:#6b7280}tr:hover{background:rgba(255,255,255,.02)}.heatcell{padding:4px 8px;text-align:center;font-size:11px;border-radius:4px}</style>
</head><body class="text-gray-100 min-h-screen">
<div style="background:#080f1c;border-bottom:1px solid #0e4f5e" class="px-6 py-3">
  <div class="flex items-center justify-between">
    <div class="flex items-center gap-2">
      <a href="/" style="color:#6b7280;font-size:13px;padding:4px 12px;border-radius:6px;text-decoration:none;border:1px solid #1e293b">Dashboard</a>
      <a href="/agent" style="color:#e879f9;font-size:13px;padding:4px 12px;border-radius:6px;text-decoration:none;border:1px solid #581c87">Agent Lab</a>
      <a href="/data" style="color:#60a5fa;font-weight:700;font-size:13px;padding:4px 12px;background:#1e293b;border-radius:6px;text-decoration:none">Data</a>
    </div>
    <p class="font-bold tracking-widest text-base" style="color:#60a5fa">MARKET DATA & ANALYSIS</p>
    <div style="width:120px"></div>
  </div>
</div>

<!-- Regime Overview -->
<div class="grid gap-3 px-4 py-4" style="grid-template-columns:1fr 1fr 1fr 1fr">
  <div class="card"><div class="label">Current Regime</div><div id="d-regime" class="big">-</div><div id="d-regime-detail" class="text-xs dim mt-1">-</div></div>
  <div class="card"><div class="label">BTC Trend (1h)</div><div id="d-btc-trend" class="big">-</div><div id="d-btc-detail" class="text-xs dim mt-1">-</div></div>
  <div class="card"><div class="label">Volatility</div><div id="d-vol" class="big">-</div><div id="d-vol-detail" class="text-xs dim mt-1">-</div></div>
  <div class="card"><div class="label">Oracle-Binance Div</div><div id="d-div" class="big">-</div><div id="d-div-detail" class="text-xs dim mt-1">-</div></div>
</div>

<!-- Hour Heatmap -->
<div class="px-4 pb-3"><div class="card">
  <div class="label">Hour-by-Hour Performance (UTC)</div>
  <div id="d-hours" class="flex flex-wrap gap-1 mt-2">Loading...</div>
</div></div>

<!-- Strategy-Condition Matrix -->
<div class="px-4 pb-3"><div class="card">
  <div class="label">Strategy-Condition Matrix (WR% by regime/hour/volatility)</div>
  <div class="overflow-x-auto" style="max-height:400px;overflow-y:auto">
    <table class="w-full text-sm" style="border-collapse:collapse">
      <thead><tr style="color:#4b5563;border-bottom:1px solid #1e293b;text-align:left;position:sticky;top:0;background:#0c1220">
        <th class="pb-2 pr-4">Strategy</th><th class="pb-2 pr-4">Condition</th>
        <th class="pb-2 pr-4 text-right">Bets</th><th class="pb-2 pr-4 text-right">WR</th>
        <th class="pb-2 pr-4 text-right">P&L</th>
      </tr></thead>
      <tbody id="d-matrix"><tr><td colspan="5" class="dim py-4 text-center">Collecting data...</td></tr></tbody>
    </table>
  </div>
</div></div>

<!-- Strategy Performance by Regime -->
<div class="px-4 pb-3"><div class="card">
  <div class="label">Top Strategies Per Regime</div>
  <div id="d-regime-strats" class="text-sm" style="max-height:300px;overflow-y:auto">Collecting data...</div>
</div></div>

<!-- Strategy Switch History -->
<div class="px-4 pb-8"><div class="card">
  <div class="label">Strategy Switch History</div>
  <div id="d-switches" class="text-xs" style="max-height:250px;overflow-y:auto">No switches yet...</div>
</div></div>

<script>
const fmt=n=>n.toLocaleString('en-US',{minimumFractionDigits:2,maximumFractionDigits:2});
async function poll(){try{
  const r=await fetch('/api/agent');const d=await r.json();
  const rg=d.regime||{};
  const rc={strong_bull:'#10b981',mild_bull:'#86efac',neutral:'#6b7280',mild_bear:'#fca5a5',strong_bear:'#ef4444',choppy:'#f59e0b'};
  const rl={strong_bull:'STRONG BULL',mild_bull:'MILD BULL',neutral:'NEUTRAL',mild_bear:'MILD BEAR',strong_bear:'STRONG BEAR',choppy:'CHOPPY'};

  // Regime
  document.getElementById('d-regime').innerHTML=`<span style="color:${rc[rg.regime]||'#6b7280'}">${rl[rg.regime]||rg.regime||'-'}</span>`;
  document.getElementById('d-regime-detail').textContent=`${rg.windows_analyzed||0} windows | Up ${rg.up_pct||50}% Down ${rg.down_pct||50}% | Flip ${rg.flip_rate||0}%`;

  // BTC trend
  const btDir=rg.btc_trend_dir||'flat';
  const btc=btDir==='up'?'#10b981':btDir==='down'?'#ef4444':'#6b7280';
  document.getElementById('d-btc-trend').innerHTML=`<span style="color:${btc}">${btDir.toUpperCase()}</span>`;
  document.getElementById('d-btc-detail').textContent=`${(rg.btc_trend_pct||0).toFixed(3)}% (1h)`;

  // Volatility
  const vc={high:'#ef4444',normal:'#f59e0b',low:'#10b981'};
  const vol=rg.volatility||'normal';
  document.getElementById('d-vol').innerHTML=`<span style="color:${vc[vol]||'#6b7280'}">${vol.toUpperCase()}</span>`;
  document.getElementById('d-vol-detail').textContent=`Avg move: ${(rg.avg_move_pct||0).toFixed(4)}% | Large moves: ${rg.large_move_pct||0}%`;

  // Divergence
  document.getElementById('d-div').textContent=`${(rg.avg_divergence_pct||0).toFixed(4)}%`;
  document.getElementById('d-div-detail').textContent=`${rg.divergence_samples||0} samples`;

  // Hour heatmap
  const ha=d.hour_analysis||{};
  let hhtml='';
  for(let h=0;h<24;h++){
    const hs=ha[h]||{total:0,up_pct:50};
    const t=hs.total;
    const up=hs.up_pct||50;
    let bg='#1e293b';let fg='#6b7280';
    if(t>=3){
      if(up>=65){bg='rgba(16,185,129,.2)';fg='#10b981';}
      else if(up>=55){bg='rgba(16,185,129,.1)';fg='#86efac';}
      else if(up<=35){bg='rgba(239,68,68,.2)';fg='#ef4444';}
      else if(up<=45){bg='rgba(239,68,68,.1)';fg='#fca5a5';}
      else{bg='rgba(107,114,128,.1)';fg='#94a3b8';}
    }
    const cur=rg.current_hour===h?'border:2px solid #22d3ee':'border:1px solid transparent';
    hhtml+=`<div class="heatcell" style="background:${bg};color:${fg};${cur};min-width:44px">
      <div style="font-size:10px;color:#4b5563">${h}:00</div>
      <div style="font-weight:700">${t>0?up.toFixed(0)+'%':'-'}</div>
      <div style="font-size:9px">${t} bets</div>
    </div>`;
  }
  document.getElementById('d-hours').innerHTML=hhtml;

  // Strategy-condition matrix
  const mx=d.strategy_matrix||{};
  const mrows=[];
  for(const[strat,conds] of Object.entries(mx)){
    for(const[cond,stats] of Object.entries(conds)){
      mrows.push({strat,cond,total:stats.total,wr:stats.wr,pnl:stats.pnl,wins:stats.wins,losses:stats.losses});
    }
  }
  mrows.sort((a,b)=>b.total-a.total);
  const mtb=document.getElementById('d-matrix');
  if(mrows.length){
    mtb.innerHTML=mrows.slice(0,100).map(r=>{
      const wrc=r.wr>=55?'#10b981':r.wr>=45?'#f59e0b':'#ef4444';
      const pc=r.pnl>=0?'#10b981':'#ef4444';
      return `<tr style="border-bottom:1px solid #111827">
        <td class="py-1 pr-4" style="color:#e879f9;font-size:11px">${r.strat}</td>
        <td class="pr-4" style="font-size:11px">${r.cond}</td>
        <td class="pr-4 text-right">${r.total} (${r.wins}W/${r.losses}L)</td>
        <td class="pr-4 text-right"><span style="color:${wrc}">${r.wr}%</span></td>
        <td class="pr-4 text-right"><span style="color:${pc}">${r.pnl>=0?'+':''}$${fmt(r.pnl)}</span></td>
      </tr>`;
    }).join('');
  }

  // Top strategies per regime
  const regimes=['strong_bull','mild_bull','neutral','mild_bear','strong_bear','choppy'];
  let rshtml='';
  for(const reg of regimes){
    const key='regime:'+reg;
    const strats=[];
    for(const[sname,conds] of Object.entries(mx)){
      const e=conds[key];
      if(e&&e.total>=2){strats.push({name:sname,...e});}
    }
    strats.sort((a,b)=>b.wr-a.wr);
    if(strats.length){
      const rc2=rc[reg]||'#6b7280';
      rshtml+=`<div style="margin-bottom:8px"><span style="color:${rc2};font-weight:700">${rl[reg]||reg}</span>: `;
      rshtml+=strats.slice(0,5).map(s=>`<span style="color:#e879f9">${s.name}</span>(<span style="color:${s.wr>=55?'#10b981':'#ef4444'}">${s.wr}%</span>/${s.total}b)`).join(' | ');
      rshtml+='</div>';
    }
  }
  document.getElementById('d-regime-strats').innerHTML=rshtml||'<span class="dim">Need more data...</span>';

  // Switch history
  const act=d.active_strategy||{};
  const sw=act.recent_switches||[];
  if(sw.length){
    document.getElementById('d-switches').innerHTML=sw.map(s=>{
      const rc2=rc[s.regime]||'#6b7280';
      return `<div style="border-bottom:1px solid #111827;padding:4px 0">
        <span class="dim">${s.time||'?'}</span>
        <span style="color:#f59e0b">${s.old_strategy||'none'}</span> &rarr;
        <span style="color:#e879f9;font-weight:700">${s.new_strategy}</span>
        <span style="color:${rc2};font-size:10px;margin-left:4px">${s.regime||'?'}</span>
        ${s.source?`<span class="dim" style="font-size:10px;margin-left:4px">[${s.source}]</span>`:''}
      </div>`;
    }).reverse().join('');
  }

}catch(e){console.error(e)}}
poll();setInterval(poll,5000);
</script></body></html>"""

    def _shadow_page(self, title: str, api_name: str, color: str, active_path: str) -> str:
        """Generate an HTML page for any shadow strategy."""
        nav_items = [
            ("/", "V5 Main"), ("/arb", "V4"),
            ("/data", "Data"), ("/v6", "V6"), ("/v5plus", "V5+"),
            ("/v7", "V7"), ("/v8", "V8"), ("/v9", "V9"), ("/compare", "Compare"), ("/agent", "Agent"),
        ]
        nav_html = ""
        for href, label in nav_items:
            if href == active_path:
                nav_html += f'<a href="{href}" style="color:{color};font-weight:700;font-size:13px;padding:4px 12px;background:#1e293b;border-radius:6px;text-decoration:none">{label}</a>'
            else:
                nav_html += f'<a href="{href}" style="color:#6b7280;font-size:13px;padding:4px 12px;border-radius:6px;text-decoration:none;border:1px solid #1e293b">{label}</a>'

        # Build HTML with string concat to avoid f-string + JS brace conflicts
        js = r"""<script>
const fmt=n=>n.toLocaleString('en-US',{minimumFractionDigits:2,maximumFractionDigits:2});
async function poll(){try{const r=await fetch('/api/strategy/""" + api_name + r"""');const d=await r.json();
  document.getElementById('s-bets').textContent=(d.wins+d.losses)||0;
  const wr=d.wins+d.losses>0?((d.wins/(d.wins+d.losses))*100).toFixed(0)+'%':'-';
  document.getElementById('s-wr').innerHTML=`<span style="color:${d.win_rate>=50?'#10b981':'#ef4444'}">${wr}</span>`;
  const p=d.pnl||0;document.getElementById('s-pnl').innerHTML=`<span style="color:${p>=0?'#10b981':'#ef4444'}">${p>=0?'+':''}$${fmt(p)}</span>`;
  document.getElementById('s-pending').textContent=d.pending||0;
  const tb=document.getElementById('s-tbody');
  if(!d.bets||!d.bets.length){tb.innerHTML='<tr><td colspan="10" class="dim py-6 text-center">No bets yet...</td></tr>';return;}
  tb.innerHTML=d.bets.map(b=>{const dc=b.direction==='Up'?'#10b981':'#ef4444';
    const act=b.resolved?`<span style="color:${b.actual==='Up'?'#10b981':'#ef4444'}">${b.actual}</span>`:'<span class="dim">-</span>';
    const chk=b.confirmed?' \u2705':' \u23f3';
    const res=!b.resolved?'<span style="color:#f59e0b">\u23f3 PENDING</span>':b.won?`<span class="up">WIN${chk}</span>`:`<span class="dn">LOSS${chk}</span>`;
    const pnl=!b.resolved?'<span class="dim">-</span>':b.pnl>=0?`<span class="up">+$${fmt(b.pnl)}</span>`:`<span class="dn">-$${fmt(Math.abs(b.pnl))}</span>`;
    const ac=b.asset==='sol'?'#9945FF':'#f7931a';
    const srcFmt={'oracle_lock':'oracle','oracle+binance':'ora+bnb','data_collector':'data','v6_data_driven':'v6','v7_proven_edge':'v7','v8_consensus':'v8','v9_golden_zone':'v9'};
    const src=srcFmt[b.signal_source]||b.signal_source||'-';
    return`<tr style="border-bottom:1px solid #111827"><td class="py-2 pr-4 dim">${b.time}</td><td class="pr-4"><span style="color:${ac};font-weight:700">${(b.asset||'btc').toUpperCase()}</span></td><td class="pr-4"><span style="color:${dc}">${b.direction}</span></td><td class="pr-4 text-right">$${b.size.toFixed(0)}</td><td class="pr-4 dim">${src}</td><td class="pr-4 text-right">${b.token.toFixed(3)}</td><td class="pr-4 text-right dim">${(b.conf*100).toFixed(0)}%</td><td class="pr-4">${act}</td><td class="pr-4">${res}</td><td class="text-right">${pnl}</td></tr>`;
  }).join('');}catch(_){}}
poll();setInterval(poll,3000);
</script>"""

        return f"""<!DOCTYPE html><html lang="en"><head><meta charset="UTF-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>{title} Strategy</title><script src="https://cdn.tailwindcss.com"></script>
<style>*{{font-family:'Courier New',Courier,monospace}}body{{background:#030712}}.card{{background:#0c1220;border:1px solid #1e293b;border-radius:12px;padding:16px}}.label{{color:#4b5563;font-size:11px;text-transform:uppercase;letter-spacing:.1em;margin-bottom:8px}}.big{{font-size:28px;font-weight:700}}.up{{color:#10b981}}.dn{{color:#ef4444}}.dim{{color:#6b7280}}tr:hover{{background:rgba(255,255,255,.02)}}</style>
</head><body class="text-gray-100 min-h-screen">
<div style="background:#080f1c;border-bottom:1px solid #0e4f5e" class="px-6 py-3">
  <div class="flex items-center justify-between">
    <div class="flex items-center gap-2" style="flex-wrap:wrap">{nav_html}</div>
    <p class="font-bold tracking-widest text-base" style="color:{color}">{title.upper()} STRATEGY</p>
    <div style="width:160px"></div>
  </div>
</div>
<div class="grid gap-3 px-4 py-4" style="grid-template-columns:1fr 1fr 1fr 1fr">
  <div class="card"><div class="label">Bets</div><div id="s-bets" class="big" style="color:{color}">0</div></div>
  <div class="card"><div class="label">Win Rate</div><div id="s-wr" class="big">-</div></div>
  <div class="card"><div class="label">P&L</div><div id="s-pnl" class="big">-</div></div>
  <div class="card"><div class="label">Pending</div><div id="s-pending" class="big dim">0</div></div>
</div>
<div class="px-4 pb-4"><div class="card">
  <div class="label">{title} Bets</div>
  <div class="overflow-x-auto"><table class="w-full text-sm" style="border-collapse:collapse">
    <thead><tr style="color:#4b5563;border-bottom:1px solid #1e293b;text-align:left">
      <th class="pb-2 pr-4">Time</th><th class="pb-2 pr-4">Asset</th><th class="pb-2 pr-4">Dir</th><th class="pb-2 pr-4 text-right">Size</th>
      <th class="pb-2 pr-4">Source</th><th class="pb-2 pr-4 text-right">Token</th><th class="pb-2 pr-4 text-right">Conf</th>
      <th class="pb-2 pr-4">Actual</th><th class="pb-2 pr-4">Result</th><th class="pb-2 text-right">P&L</th>
    </tr></thead>
    <tbody id="s-tbody"><tr><td colspan="10" class="dim py-6 text-center">Waiting for bets...</td></tr></tbody>
  </table></div>
</div></div>
{js}</body></html>"""

    def log_activity(self, event_type: str, message: str, asset: str = ""):
        """Log a skip, fail, risk, or info event to the activity drawer.
        event_type: 'skip' | 'fail' | 'risk' | 'info'
        """
        self._activity_log.append({
            "time": time.strftime("%H:%M:%S"),
            "type": event_type,
            "asset": asset.lower(),
            "message": message,
        })
        if len(self._activity_log) > self.MAX_ACTIVITY:
            self._activity_log = self._activity_log[-self.MAX_ACTIVITY:]

    def set_thinking(self, main: str, **kwargs):
        """Legacy — kept for compatibility but no longer drives UI."""
        pass

    def log_thought(self, thought_type: str, title: str, body: str):
        """Add an entry to the thinking log.
        thought_type: 'signal' | 'win' | 'loss' | 'skip' | 'info'
        """
        self._thinking_log.append({
            "time": time.strftime("%H:%M:%S"),
            "type": thought_type,
            "title": title,
            "body": body,
        })
        if len(self._thinking_log) > self.MAX_THINKING:
            self._thinking_log = self._thinking_log[-self.MAX_THINKING:]

    def log_signal_reasoning(self, asset: str, direction: str, confidence: float,
                              bet_size: float, signal_source: str, reasons: list[str]):
        """Log why a trade was taken."""
        title = f"{asset.upper()} {direction} ${bet_size:.0f} @ {confidence:.0%}"
        body = f"Source: {signal_source}<br>" + "<br>".join(f"• {r}" for r in reasons)
        self.log_thought("signal", title, body)

    def log_result_reasoning(self, asset: str, direction: str, won: bool,
                              pnl: float, reasons: list[str]):
        """Log reasoning for why a bet won or lost."""
        result = "WIN" if won else "LOSS"
        title = f"{asset.upper()} {direction} → {result} ${pnl:+.2f}"
        body = "<br>".join(f"• {r}" for r in reasons)
        self.log_thought("win" if won else "loss", title, body)

    # ------------------------------------------------------------------
    # Tick methods
    # ------------------------------------------------------------------

    def tick_btc(
        self,
        price: float,
        market: Optional["BtcMarket"],
        open_price: Optional[float],
        move_usd: Optional[float] = None,
        min_move_usd: float = 125.0,
    ):
        self._btc_prev_price    = self.btc_price
        self.btc_price          = price
        self.btc_market         = market
        self.btc_open_price     = open_price
        self._btc_move_usd      = move_usd
        self._btc_min_move_usd  = min_move_usd

        if price > 0:
            self._btc_price_history.append(price)
            if len(self._btc_price_history) > 120:
                self._btc_price_history = self._btc_price_history[-120:]

        self._tick_count += 1
        if self._tick_count % 2 == 0:
            self._build_state()
            asyncio.create_task(self._broadcast())

    def tick_sol(
        self,
        price: float,
        market: Optional["SolMarket"],
        open_price: Optional[float],
        move_usd: Optional[float] = None,
        min_move_usd: float = 1.50,
    ):
        self._sol_prev_price    = self.sol_price
        self.sol_price          = price
        self.sol_market         = market
        self.sol_open_price     = open_price
        self._sol_move_usd      = move_usd
        self._sol_min_move_usd  = min_move_usd

        if price > 0:
            self._sol_price_history.append(price)
            if len(self._sol_price_history) > 120:
                self._sol_price_history = self._sol_price_history[-120:]

        self._build_state()
        asyncio.create_task(self._broadcast())

    def signal_fired(self, asset: str, direction: str, confidence: float, bet_size: float):
        sig = f"{direction}  ${bet_size:.0f}  conf={confidence:.0%}"
        if asset.upper() == "BTC":
            self._btc_last_signal = sig
        else:
            self._sol_last_signal = sig

    # ------------------------------------------------------------------

    def _build_oracle_data(self, oracle, label: str) -> dict:
        if not oracle or not getattr(oracle, 'available', False) or not oracle.current_price:
            return {}
        oracle_move = (oracle.current_price - oracle.open_price) if oracle.open_price else 0.0
        return {
            "price":    oracle.current_price,
            "move":     oracle_move,
            "round_id": str(oracle.round_id)[-8:] if oracle.round_id else "",
            "age":      int(time.time() - oracle.last_updated),
        }

    def _build_window_data(self, market) -> dict:
        if not market:
            return {}
        return {
            "seconds_left": max(0.0, market.window_end - time.time()),
            "up_price":     market.up_price,
            "down_price":   market.down_price,
        }

    def _build_move_bar(self, open_price, move_usd, min_move_usd) -> dict:
        if not open_price or move_usd is None:
            return {}
        return {
            "move_usd": move_usd,
            "move_pct": move_usd / open_price * 100,
            "open":     open_price,
            "filled":   min(abs(move_usd) / min_move_usd, 1.0),
            "needed":   max(0.0, min_move_usd - abs(move_usd)),
            "ready":    abs(move_usd) >= min_move_usd,
        }

    def _build_state(self):
        now = time.time()

        bets = []
        for b in self.tracker.recent(20):
            asset = "sol" if b.slug.startswith("sol-") else "btc"
            bets.append({
                "time":       time.strftime("%H:%M:%S", time.localtime(b.placed_at)),
                "asset":      asset,
                "direction":  b.direction,
                "size":       b.bet_size,
                "source":     getattr(b, "signal_source", "?"),
                "confidence": b.confidence,
                "actual":     b.actual_outcome or "",
                "resolved":   b.resolved,
                "confirmed":  getattr(b, "confirmed", False),
                "won":        b.won,
                "pnl":        b.pnl,
            })

        self._state = {
            "uptime":            int(now - self._start_time),
            "mode":              self.mode,
            # Wallet
            "wallet_balance":    self.wallet_balance,
            "dashboard_balance": self.tracker.balance,
            "dashboard_starting": self.tracker.starting_balance,
            # BTC
            "btc_price":         self.btc_price,
            "btc_prev_price":    self._btc_prev_price,
            "btc_price_history": self._btc_price_history[-80:],
            "btc_oracle":        self._build_oracle_data(self.btc_oracle, "BTC"),
            "btc_window":        self._build_window_data(self.btc_market),
            "btc_move_bar":      self._build_move_bar(self.btc_open_price, self._btc_move_usd, self._btc_min_move_usd),
            "btc_last_signal":   self._btc_last_signal,
            # SOL
            "sol_price":         self.sol_price,
            "sol_prev_price":    self._sol_prev_price,
            "sol_price_history": self._sol_price_history[-80:],
            "sol_oracle":        self._build_oracle_data(self.sol_oracle, "SOL"),
            "sol_window":        self._build_window_data(self.sol_market),
            "sol_move_bar":      self._build_move_bar(self.sol_open_price, self._sol_move_usd, self._sol_min_move_usd),
            "sol_last_signal":   self._sol_last_signal,
            # Session
            "pnl":               self.tracker.total_pnl,
            "wins":              self.tracker.wins,
            "losses":            self.tracker.losses,
            "win_rate":          self.tracker.win_rate,
            "pending":           self.tracker.pending_count,
            "bets":              bets,
            # Activity log
            "activity_log":      self._activity_log[-50:],
            # Thinking log
            "thinking":          {"log": self._thinking_log[-self.MAX_THINKING:]},
            # Learning insights
            "insights":          self.learner.get_insights() if self.learner else {},
            # Arbitrage stats
            "arb_stats":         self.arb_monitor.stats if self.arb_monitor else {},
            # Agent-driven trading info
            "agent_strategy":    self.strategy_agent.get_active_strategy_info() if self.strategy_agent else {},
            "regime":            self.strategy_agent.regime_detector.to_dict() if self.strategy_agent and self.strategy_agent.regime_detector else {},
        }

    async def _broadcast(self):
        if not self._clients or not self._state:
            return
        msg  = json.dumps(self._state)
        dead: Set[WebSocket] = set()
        for ws in list(self._clients):
            try:
                await ws.send_text(msg)
            except Exception:
                dead.add(ws)
        self._clients -= dead

    async def run(self):
        config = uvicorn.Config(
            self.app,
            host="127.0.0.1",
            port=5000,
            log_level="error",
            access_log=False,
        )
        server = uvicorn.Server(config)
        logger.info("Web dashboard -> http://localhost:5000")
        await server.serve()

    def start(self): pass
    def stop(self):  pass

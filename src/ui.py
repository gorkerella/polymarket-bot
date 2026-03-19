import time
from typing import Optional, TYPE_CHECKING

from rich import box
from rich.layout import Layout
from rich.live import Live
from rich.panel import Panel
from rich.table import Table
from rich.text import Text

if TYPE_CHECKING:
    from .demo_tracker import DemoTracker
    from .market_manager import BtcMarket


class BotUI:
    """
    Live terminal dashboard for the demo bot.

    Layout:
    ┌─────────────────────────────────────────┐
    │              HEADER                     │
    ├──────────────────┬──────────────────────┤
    │   BTC PRICE      │   CURRENT WINDOW     │
    ├──────────────────┴──────────────────────┤
    │              SESSION STATS              │
    ├─────────────────────────────────────────┤
    │              RECENT BETS                │
    └─────────────────────────────────────────┘
    """

    def __init__(self, demo_tracker: "DemoTracker"):
        self.tracker = demo_tracker
        self._live: Optional[Live] = None

        # State updated by the bot
        self.btc_price: float = 0.0
        self._prev_price: float = 0.0
        self.window_open_price: Optional[float] = None
        self.current_market: Optional["BtcMarket"] = None
        self.last_signal: Optional[str] = None
        self._start_time: float = time.time()
        self._move_usd: Optional[float] = None
        self._min_move_usd: float = 150

    # ------------------------------------------------------------------
    def start(self):
        self._live = Live(
            self._render(),
            refresh_per_second=2,
            screen=True,
        )
        self._live.start()

    def stop(self):
        if self._live:
            self._live.stop()

    def tick(self, price: float, market: Optional["BtcMarket"], open_price: Optional[float], move_usd: Optional[float] = None, min_move_usd: float = 150):
        """Call on every price update to refresh the display."""
        self._prev_price = self.btc_price
        self.btc_price = price
        self.current_market = market
        self.window_open_price = open_price
        self._move_usd = move_usd
        self._min_move_usd = min_move_usd
        if self._live:
            self._live.update(self._render())

    def signal_fired(self, direction: str, confidence: float, bet_size: float):
        self.last_signal = f"{direction}  ${bet_size:.0f}  conf={confidence:.0%}"

    # ------------------------------------------------------------------
    def _render(self) -> Layout:
        layout = Layout()
        layout.split_column(
            Layout(name="header", size=3),
            Layout(name="middle", size=8),
            Layout(name="stats",  size=5),
            Layout(name="bets"),
        )
        layout["middle"].split_row(
            Layout(name="price",  ratio=1),
            Layout(name="window", ratio=1),
        )

        layout["header"].update(self._header())
        layout["price"].update(self._price_panel())
        layout["window"].update(self._window_panel())
        layout["stats"].update(self._stats_panel())
        layout["bets"].update(self._bets_panel())

        return layout

    # --- Panels -------------------------------------------------------

    def _header(self) -> Panel:
        uptime = int(time.time() - self._start_time)
        h, m, s = uptime // 3600, (uptime % 3600) // 60, uptime % 60
        return Panel(
            Text(
                f"POLYMARKET  BTC 5-MIN ARB BOT  ·  DEMO MODE  ·  uptime {h:02d}:{m:02d}:{s:02d}",
                justify="center",
                style="bold cyan",
            ),
            style="cyan",
        )

    def _price_panel(self) -> Panel:
        if self.btc_price == 0:
            return Panel("[dim]Connecting to Binance...[/dim]", title="BTC / USDT")

        up = self.btc_price >= self._prev_price
        arrow = "▲" if up else "▼"
        color = "green" if up else "red"

        lines = [f"[{color}]{arrow}  ${self.btc_price:,.2f}[/{color}]"]

        if self.window_open_price and self._move_usd is not None:
            pct    = self._move_usd / self.window_open_price * 100
            pc     = "green" if self._move_usd >= 0 else "red"
            needed = self._min_move_usd
            has    = abs(self._move_usd)
            bar_filled = int(min(has / needed, 1.0) * 10)
            bar    = "█" * bar_filled + "░" * (10 - bar_filled)
            status = "[green]BET READY[/green]" if has >= needed else f"[yellow]need ${needed - has:.0f} more[/yellow]"
            lines.append(f"[dim]Open:  ${self.window_open_price:,.2f}[/dim]")
            lines.append(f"Move: [{pc}]{self._move_usd:+.0f} ({pct:+.3f}%)[/{pc}]")
            lines.append(f"[{pc}]{bar}[/{pc}] {status}")

        return Panel(Text.from_markup("\n".join(lines)), title="BTC / USDT", border_style=color)

    def _window_panel(self) -> Panel:
        if not self.current_market:
            return Panel("[dim]Waiting for next window...[/dim]", title="Current Window")

        secs = max(0.0, self.current_market.window_end - time.time())
        mins = int(secs // 60)
        s    = int(secs % 60)

        tc = "red" if secs < 30 else "yellow" if secs < 60 else "green"

        lines = [f"[{tc}]⏱  {mins}m {s:02d}s remaining[/{tc}]"]
        lines.append(
            f"[dim]Up: {self.current_market.up_price:.3f}   "
            f"Down: {self.current_market.down_price:.3f}[/dim]"
        )
        if self.last_signal:
            lines.append(f"[cyan]Last signal: {self.last_signal}[/cyan]")

        return Panel(Text.from_markup("\n".join(lines)), title="Current Window", border_style=tc)

    def _stats_panel(self) -> Panel:
        pnl = self.tracker.total_pnl
        pc  = "green" if pnl >= 0 else "red"

        content = Text.from_markup(
            f"[{pc}]Session P&L:  {pnl:+.2f} USDC[/{pc}]\n"
            f"[green]Wins: {self.tracker.wins}[/green]   "
            f"[red]Losses: {self.tracker.losses}[/red]   "
            f"[yellow]Win rate: {self.tracker.win_rate:.0f}%[/yellow]   "
            f"[dim]Pending: {self.tracker.pending_count}[/dim]"
        )
        return Panel(content, title="Demo Session Stats", border_style=pc if pnl != 0 else "white")

    def _bets_panel(self) -> Panel:
        table = Table(box=box.SIMPLE, show_header=True, header_style="bold white", expand=True)
        table.add_column("Time",   width=9,  style="dim")
        table.add_column("Dir",    width=5)
        table.add_column("Size",   width=7)
        table.add_column("Source", width=14)
        table.add_column("Conf",   width=6)
        table.add_column("Actual", width=8)
        table.add_column("Result", width=9)
        table.add_column("P&L",    width=10)

        for bet in self.tracker.recent(12):
            t       = time.strftime("%H:%M:%S", time.localtime(bet.placed_at))
            dc      = "green" if bet.direction == "Up" else "red"
            dir_str = f"[{dc}]{bet.direction}[/{dc}]"
            size_s  = f"${bet.bet_size:.0f}"
            conf_s  = f"{bet.confidence:.0%}"

            src = getattr(bet, "signal_source", "?")
            if src == "oracle_lock":
                src_s = "[cyan]oracle🔒[/cyan]"
            elif src == "oracle+binance":
                src_s = "[blue]oracle+bnb[/blue]"
            else:
                src_s = "[dim]binance[/dim]"

            if bet.resolved:
                actual   = bet.actual_outcome or "?"
                ac       = "green" if actual == "Up" else "red"
                close_s  = f"[{ac}]{actual}[/{ac}]"
                result_s = "[green]WIN ✅[/green]" if bet.won else "[red]LOSS ❌[/red]"
                pnl_s    = f"[green]+${bet.pnl:.2f}[/green]" if bet.pnl >= 0 else f"[red]-${abs(bet.pnl):.2f}[/red]"
            else:
                close_s  = "[dim]—[/dim]"
                result_s = "[yellow]PENDING ⏳[/yellow]"
                pnl_s    = "[dim]—[/dim]"

            table.add_row(t, dir_str, size_s, src_s, conf_s, close_s, result_s, pnl_s)

        return Panel(table, title="Recent Bets")

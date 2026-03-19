import time
from datetime import datetime, timezone

from loguru import logger


class RiskManager:
    """
    Guards against runaway losses.

    Rules:
      - Max loss per day: configurable (default $200)
      - Max one open position at a time (5-min markets are fast)
      - Never bet more than MAX_BET_USDC per window
    """

    def __init__(self, max_daily_loss: float, max_open_positions: int):
        self.max_daily_loss = max_daily_loss
        self.max_open_positions = max_open_positions

        self._daily_pnl: float = 0.0
        self._open_positions: int = 0
        self._current_day: int = datetime.now(timezone.utc).toordinal()
        self._trade_log: list[dict] = []

    # ------------------------------------------------------------------
    def can_trade(self) -> tuple[bool, str]:
        self._maybe_reset_day()

        if self._daily_pnl <= -self.max_daily_loss:
            return False, f"Daily loss limit reached: ${abs(self._daily_pnl):.2f}"

        if self._open_positions >= self.max_open_positions:
            return False, f"Max open positions ({self.max_open_positions}) reached"

        return True, "OK"

    def open_position(self, amount: float, direction: str, slug: str):
        self._open_positions += 1
        self._trade_log.append({
            "slug": slug,
            "direction": direction,
            "amount": amount,
            "opened_at": time.time(),
            "result": None,
        })
        logger.info(f"Position opened: {direction} ${amount:.2f} | open={self._open_positions}")

    def close_position(self, profit_or_loss: float):
        """
        Call when a market resolves.
        profit_or_loss: positive = win, negative = loss (full stake).
        """
        self._open_positions = max(0, self._open_positions - 1)
        self._daily_pnl += profit_or_loss

        pnl_str = f"+${profit_or_loss:.2f}" if profit_or_loss >= 0 else f"-${abs(profit_or_loss):.2f}"
        logger.info(f"Position closed: {pnl_str} | daily P&L: {self._daily_pnl:+.2f}")

        if self._trade_log:
            self._trade_log[-1]["result"] = profit_or_loss

    # ------------------------------------------------------------------
    @property
    def daily_pnl(self) -> float:
        return self._daily_pnl

    @property
    def open_positions(self) -> int:
        return self._open_positions

    def summary(self) -> str:
        return (
            f"Daily P&L: {self._daily_pnl:+.2f} USDC | "
            f"Open positions: {self._open_positions} | "
            f"Trades today: {len(self._trade_log)}"
        )

    def _maybe_reset_day(self):
        today = datetime.now(timezone.utc).toordinal()
        if today != self._current_day:
            logger.info(f"New UTC day. Yesterday P&L: {self._daily_pnl:+.2f}")
            self._daily_pnl = 0.0
            self._trade_log.clear()
            self._current_day = today

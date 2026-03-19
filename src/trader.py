from typing import Optional

from loguru import logger
from py_clob_client.client import ClobClient
from py_clob_client.clob_types import MarketOrderArgs, OrderType

from .strategy import TradeSignal


class Trader:
    """
    Wraps the Polymarket CLOB client.

    We use FOK (Fill-or-Kill) market orders in the final seconds so the
    bet is either filled immediately or not at all — no leftover orders
    after the window closes.

    Fee note: takers pay ~1000 bps. We place market orders so we ARE
    takers, but our edge (betting near-certain outcomes) covers this.
    For larger scale, consider limit orders (0% maker fee) placed a few
    seconds before close so they get filled by retail.
    """

    def __init__(self, private_key: str, funder: str, host: str, chain_id: int):
        if not private_key:
            raise ValueError("POLYMARKET_PRIVATE_KEY is not set in .env")
        if not funder:
            raise ValueError("POLYMARKET_FUNDER is not set in .env")

        # signature_type=2 = browser/proxy wallet (Phantom connected to Polymarket)
        # key      = your Phantom ETH private key
        # funder   = your Polymarket proxy wallet address (shown on profile)
        self.client = ClobClient(
            host,
            key=private_key,
            chain_id=chain_id,
            signature_type=2,
            funder=funder,
        )
        self.client.set_api_creds(self.client.create_or_derive_api_creds())
        logger.info(f"Polymarket CLOB client initialized (proxy wallet: {funder})")

    def get_balance(self) -> float:
        try:
            resp = self.client.get_balance_allowance()
            return float(resp.get("balance", 0))
        except Exception as e:
            logger.error(f"Balance check failed: {e}")
            return 0.0

    def place_trade(self, signal: TradeSignal) -> Optional[dict]:
        """
        Places a FOK market order. Returns the response dict on success,
        None on failure.
        """
        try:
            order_args = MarketOrderArgs(
                token_id=signal.token_id,
                amount=signal.bet_size_usdc,
                side="BUY",
            )
            signed = self.client.create_market_order(order_args)
            resp = self.client.post_order(signed, OrderType.FOK)

            if resp and resp.get("status") in ("matched", "placed"):
                logger.success(
                    f"Trade filled: {signal.direction} ${signal.bet_size_usdc:.2f} "
                    f"@ {signal.token_price:.3f} | {resp.get('orderID', '')}"
                )
                return resp
            else:
                logger.warning(f"Order not filled: {resp}")
                return None

        except Exception as e:
            logger.error(f"Trade error: {e}")
            return None

    def dry_run_trade(self, signal: TradeSignal):
        """Log what we would do without sending anything — for testing."""
        logger.info(
            f"[DRY RUN] Would bet {signal.direction} ${signal.bet_size_usdc:.2f} "
            f"on token {signal.token_id[:12]}... "
            f"@ {signal.token_price:.3f} (confidence={signal.confidence:.2f})"
        )

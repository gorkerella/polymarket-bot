import os
from dotenv import load_dotenv

load_dotenv()


class Config:
    # Polymarket
    POLYMARKET_PRIVATE_KEY: str = os.getenv("POLYMARKET_PRIVATE_KEY", "")
    POLYMARKET_FUNDER:      str = os.getenv("POLYMARKET_FUNDER", "")
    POLYMARKET_HOST:        str = "https://clob.polymarket.com"
    GAMMA_API:              str = "https://gamma-api.polymarket.com"
    CHAIN_ID:               int = 137  # Polygon mainnet

    # Oracle (Chainlink BTC/USD on Polygon — same source Polymarket uses)
    POLYGON_RPC_URL:           str   = os.getenv("POLYGON_RPC_URL", "https://polygon-rpc.com")
    ORACLE_CERTAINTY_THRESHOLD:     float = float(os.getenv("ORACLE_CERTAINTY_THRESHOLD", "0.90"))
    SOL_ORACLE_CERTAINTY_THRESHOLD: float = float(os.getenv("SOL_ORACLE_CERTAINTY_THRESHOLD", "0.92"))

    # Strategy — BTC
    WINDOW_SECONDS: int   = 300
    SNIPE_SECONDS:  int   = int(os.getenv("SNIPE_SECONDS",   "20"))   # Binance/mixed signal window
    MIN_MOVE_USD:   float = float(os.getenv("MIN_MOVE_USD",  "150"))  # Min Binance $ move to bet (BTC)
    MAX_BET_USDC:   float = float(os.getenv("MAX_BET_USDC",  "20"))

    # Strategy — SOL
    SOL_MIN_MOVE_USD: float = float(os.getenv("SOL_MIN_MOVE_USD", "1.50"))  # SOL is ~$140 vs BTC ~$74k

    # Risk
    MAX_DAILY_LOSS_USDC: float = float(os.getenv("MAX_DAILY_LOSS_USDC", "200"))
    MAX_OPEN_POSITIONS:  int   = 4  # allow multiple simultaneous positions

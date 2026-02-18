"""
設定管理モジュール

.envファイルから設定値を読み込み、型安全なdataclassで提供する。
"""

from __future__ import annotations

import os
from dataclasses import dataclass

from dotenv import load_dotenv

load_dotenv()


@dataclass(frozen=True)
class Config:
    """アプリケーション設定"""

    # --- 認証 ---
    agent_private_key: str
    account_address: str

    # --- トレード設定 ---
    slippage_tolerance: float  # 例: 0.001 = 0.1%
    min_order_usd: float  # 最小注文額 (USD)

    # --- リーダーボード設定 ---
    leaderboard_top_n: int  # 追跡する上位人数
    leaderboard_interval_sec: int  # 取得間隔 (秒)

    # --- ネットワーク ---
    use_testnet: bool

    @property
    def base_url(self) -> str:
        if self.use_testnet:
            return "https://api.hyperliquid-testnet.xyz"
        return "https://api.hyperliquid.xyz"

    @property
    def info_url(self) -> str:
        return f"{self.base_url}/info"

    @property
    def exchange_url(self) -> str:
        return f"{self.base_url}/exchange"

    @property
    def ws_url(self) -> str:
        if self.use_testnet:
            return "wss://api.hyperliquid-testnet.xyz/ws"
        return "wss://api.hyperliquid.xyz/ws"


def load_config() -> Config:
    """環境変数からConfigオブジェクトを構築する。

    Raises:
        ValueError: 必須の環境変数が未設定の場合
    """
    agent_key = os.getenv("AGENT_PRIVATE_KEY", "")
    account_addr = os.getenv("ACCOUNT_ADDRESS", "")

    if not agent_key or agent_key == "0x...":
        raise ValueError(
            "AGENT_PRIVATE_KEY が設定されていません。"
            ".env ファイルに API Agent の秘密鍵を設定してください。"
        )
    if not account_addr or account_addr == "0x...":
        raise ValueError(
            "ACCOUNT_ADDRESS が設定されていません。"
            ".env ファイルにウォレットアドレスを設定してください。"
        )

    return Config(
        agent_private_key=agent_key,
        account_address=account_addr,
        slippage_tolerance=float(os.getenv("SLIPPAGE_TOLERANCE", "0.001")),
        min_order_usd=float(os.getenv("MIN_ORDER_USD", "10")),
        leaderboard_top_n=int(os.getenv("LEADERBOARD_TOP_N", "10")),
        leaderboard_interval_sec=int(os.getenv("LEADERBOARD_INTERVAL_SEC", "3600")),
        use_testnet=os.getenv("USE_TESTNET", "false").lower() == "true",
    )

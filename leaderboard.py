"""
分析層：トップトレーダー追跡

2つの方式でターゲットトレーダーを管理する:
  1. 手動リスト: tracking_list.json にアドレスを直接追加
  2. 自動発見: Hyperliquid の公開データから上位トレーダーを検出

注: Hyperliquid の公式 info API にはグローバルな "leaderboard" エンドポイントが
存在しないため、既知のアドレスの portfolio / clearinghouseState を取得して
パフォーマンスを評価する方式を採用する。
"""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import httpx

from config import Config
from utils import load_json, save_json, setup_logger

logger = setup_logger("leaderboard")

TRACKING_LIST_PATH = Path(__file__).parent / "tracking_list.json"

# -------------------------------------------------------------------------
# 既知の高パフォーマンストレーダー（シードリスト）
# 実運用時は自分で調査したアドレスに差し替えてください
# Hyperliquid のフロントエンド ( https://app.hyperliquid.xyz/leaderboard )
# から手動で確認できるアドレスを登録します
# -------------------------------------------------------------------------
SEED_ADDRESSES: list[str] = [
    # ↓ 例: Hyperliquid リーダーボードで確認できるアドレスを貼ってください
    # "0x1234567890abcdef1234567890abcdef12345678",
]


async def fetch_trader_info(
    config: Config,
    address: str,
) -> dict[str, Any] | None:
    """トレーダーの clearinghouseState を取得する。

    Returns:
        {"address": ..., "accountValue": ..., "positions": ..., "pnl": ...}
        取得失敗時は None
    """
    try:
        async with httpx.AsyncClient(timeout=15.0) as client:
            # clearinghouseState: 資産額・ポジション情報
            resp = await client.post(
                config.info_url,
                json={"type": "clearinghouseState", "user": address},
            )
            resp.raise_for_status()
            state = resp.json()

        ms = state.get("marginSummary", {})
        account_value = float(ms.get("accountValue", "0"))
        positions = state.get("assetPositions", [])

        # 未実現PnL合計を計算
        total_unrealized_pnl = 0.0
        for pos_wrapper in positions:
            pos = pos_wrapper.get("position", {})
            total_unrealized_pnl += float(pos.get("unrealizedPnl", "0"))

        return {
            "address": address,
            "accountValue": account_value,
            "positionCount": len(positions),
            "unrealizedPnl": total_unrealized_pnl,
        }

    except Exception as e:
        logger.warning("トレーダー情報取得エラー (%s): %s", address[:10] + "...", e)
        return None


async def evaluate_traders(
    config: Config,
    addresses: list[str],
) -> list[dict[str, Any]]:
    """複数アドレスのトレーダー情報を並列取得し、資産額順にソートする。"""
    tasks = [fetch_trader_info(config, addr) for addr in addresses]
    results = await asyncio.gather(*tasks)

    valid = [r for r in results if r is not None and r["accountValue"] > 0]
    valid.sort(key=lambda x: x["accountValue"], reverse=True)

    logger.info(
        "トレーダー評価完了: %d/%d アドレスが有効",
        len(valid),
        len(addresses),
    )
    return valid


def load_tracking_list() -> list[str]:
    """永続化された追跡リストを読み込む。"""
    data = load_json(TRACKING_LIST_PATH, default={"addresses": []})
    addrs = data.get("addresses", [])

    # シードアドレスをマージ（初回起動時）
    seen = set(addrs)
    for seed in SEED_ADDRESSES:
        if seed and seed not in seen:
            addrs.append(seed)
            seen.add(seed)

    return addrs


def save_tracking_list(addresses: list[str]) -> None:
    """追跡リストを永続化する。"""
    save_json(TRACKING_LIST_PATH, {"addresses": addresses})
    logger.debug("追跡リストを保存: %d アドレス", len(addresses))


def add_address(address: str) -> list[str]:
    """追跡リストにアドレスを追加する。"""
    addrs = load_tracking_list()
    if address not in addrs:
        addrs.append(address)
        save_tracking_list(addrs)
        logger.info("追跡リストに追加: %s", address[:10] + "...")
    return addrs


def remove_address(address: str) -> list[str]:
    """追跡リストからアドレスを削除する。"""
    addrs = load_tracking_list()
    if address in addrs:
        addrs.remove(address)
        save_tracking_list(addrs)
        logger.info("追跡リストから削除: %s", address[:10] + "...")
    return addrs


async def run_leaderboard_loop(
    config: Config,
    on_update: Any | None = None,
) -> None:
    """追跡リストのトレーダーを定期的に評価するループ。

    - アクティブなトレーダー（資産額 > 0、ポジションあり）のみを追跡
    - 定期的にトレーダーの状態を確認し、非アクティブなものを警告

    Args:
        config: アプリケーション設定
        on_update: 追跡リスト更新時に呼ばれるコールバック (async callable(addresses))
    """
    logger.info(
        "追跡ループ開始 (間隔: %d秒)",
        config.leaderboard_interval_sec,
    )

    while True:
        try:
            addresses = load_tracking_list()

            if not addresses:
                logger.warning(
                    "追跡リストが空です。tracking_list.json にアドレスを追加するか、"
                    "SEED_ADDRESSES を設定してください。"
                )
            else:
                # トレーダーの状態を評価
                traders = await evaluate_traders(config, addresses)

                # アクティブなトレーダー（ポジションを持っている）をログ出力
                active = [t for t in traders if t["positionCount"] > 0]
                logger.info(
                    "追跡中: %d アドレス | アクティブ: %d | 総資産額: $%,.0f",
                    len(addresses),
                    len(active),
                    sum(t["accountValue"] for t in traders),
                )

                for t in traders[:5]:
                    logger.info(
                        "  %s | 資産: $%,.0f | ポジション: %d | 未実現PnL: $%,.0f",
                        t["address"][:14] + "...",
                        t["accountValue"],
                        t["positionCount"],
                        t["unrealizedPnl"],
                    )

            # コールバック呼び出し
            if on_update is not None and addresses:
                await on_update(addresses)

        except Exception as e:
            logger.exception("追跡ループでエラー: %s", e)

        # 次回評価まで待機
        await asyncio.sleep(config.leaderboard_interval_sec)

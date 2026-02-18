"""
Hyperliquid コピートレーディングBot - メインオーケストレーション

3層（分析層・監視層・実行層）を asyncio で並列実行し、
グレースフルシャットダウンを提供する。
"""

from __future__ import annotations

import asyncio
import signal
import sys

from config import load_config
from executor import CopyTradeExecutor
from leaderboard import load_tracking_list, run_leaderboard_loop
from utils import setup_logger
from watcher import TradeSignal, TradeWatcher

logger = setup_logger("main")

# グローバルシャットダウンイベント
shutdown_event = asyncio.Event()


async def main() -> None:
    """メインエントリーポイント。全層を並列起動する。"""

    logger.info("=" * 60)
    logger.info("🚀 Hyperliquid コピートレーディングBot 起動")
    logger.info("=" * 60)

    # ─── 設定読み込み ───
    try:
        config = load_config()
    except ValueError as e:
        logger.error("設定エラー: %s", e)
        sys.exit(1)

    logger.info("ネットワーク: %s", "テストネット" if config.use_testnet else "メインネット")
    logger.info("アカウント: %s", config.account_address[:10] + "...")
    logger.info("スリッページ許容度: %.2f%%", config.slippage_tolerance * 100)
    logger.info("最小注文額: $%.0f", config.min_order_usd)
    logger.info("リーダーボード上位: %d名", config.leaderboard_top_n)
    logger.info("リーダーボード間隔: %d秒", config.leaderboard_interval_sec)

    # ─── コンポーネント初期化 ───
    signal_queue: asyncio.Queue[TradeSignal] = asyncio.Queue()

    # 監視層
    watcher = TradeWatcher(config, signal_queue)

    # 既存の追跡リストがあれば読み込む
    existing_targets = load_tracking_list()
    if existing_targets:
        watcher.set_targets(existing_targets)
        logger.info("既存の追跡リスト読み込み: %d アドレス", len(existing_targets))

    # 実行層
    executor = CopyTradeExecutor(config)

    # ─── リーダーボード更新コールバック ───
    async def on_leaderboard_update(addresses: list[str]) -> None:
        """追跡リスト更新時に監視層のターゲットを切り替える。"""
        watcher.set_targets(addresses)
        logger.info("監視対象を更新: %d アドレス", len(addresses))

    # ─── タスク群を並列実行 ───
    tasks = [
        asyncio.create_task(
            run_leaderboard_loop(config, on_update=on_leaderboard_update),
            name="leaderboard",
        ),
        asyncio.create_task(
            watcher.run(),
            name="watcher",
        ),
        asyncio.create_task(
            executor.run(signal_queue),
            name="executor",
        ),
    ]

    # ─── シャットダウンハンドラ ───
    def handle_shutdown(sig: int, frame: object) -> None:
        logger.info("シャットダウンシグナル受信 (signal=%d)", sig)
        shutdown_event.set()
        watcher.stop()
        for task in tasks:
            task.cancel()

    signal.signal(signal.SIGINT, handle_shutdown)
    signal.signal(signal.SIGTERM, handle_shutdown)

    logger.info("=" * 60)
    logger.info("全層起動完了 — Ctrl+C でシャットダウン")
    logger.info("=" * 60)

    # 全タスクの完了を待つ
    try:
        await asyncio.gather(*tasks, return_exceptions=True)
    except asyncio.CancelledError:
        pass

    logger.info("🛑 Bot を停止しました")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("KeyboardInterrupt で終了")

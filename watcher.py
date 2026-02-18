"""
監視層：WebSocketリアルタイム監視

ターゲットトレーダーの取引（userFills）をWebSocketで監視し、
トレードシグナルを asyncio.Queue に投入する。
"""

from __future__ import annotations

import asyncio
import json
import time
from dataclasses import dataclass, field
from typing import Any

import websockets
import websockets.exceptions

from config import Config
from utils import setup_logger

logger = setup_logger("watcher")


@dataclass
class TradeSignal:
    """監視層から実行層に渡されるトレードシグナル"""

    target_address: str  # ターゲットのアドレス
    coin: str            # 銘柄 (例: "ETH", "BTC")
    side: str            # "Buy" or "Sell"
    size: float          # 約定サイズ
    price: float         # 約定価格
    fill_hash: str       # fillの一意識別子（重複防止に使用）
    timestamp: float = field(default_factory=time.time)


class TradeWatcher:
    """WebSocketを使ったリアルタイム取引監視クラス。

    複数のターゲットアドレスに対して userFills サブスクリプションを開始し、
    fill発生時にTradeSignalをキューに投入する。
    接続断時は指数バックオフで自動再接続する。
    """

    # 再接続パラメータ
    INITIAL_BACKOFF = 1.0   # 初期待機時間 (秒)
    MAX_BACKOFF = 60.0      # 最大待機時間 (秒)
    BACKOFF_FACTOR = 2.0    # 倍率

    def __init__(
        self,
        config: Config,
        signal_queue: asyncio.Queue[TradeSignal],
    ):
        self.config = config
        self.signal_queue = signal_queue
        self._targets: list[str] = []
        self._ws: Any = None
        self._running = False
        self._backoff = self.INITIAL_BACKOFF

    def set_targets(self, addresses: list[str]) -> None:
        """追跡対象のアドレスリストを更新する。

        WebSocket接続中に呼ばれた場合、次の再接続時に新しいリストが反映される。
        """
        old = set(self._targets)
        new = set(addresses)
        added = new - old
        removed = old - new

        self._targets = list(addresses)

        if added:
            logger.info(
                "監視対象追加: %s",
                [a[:10] + "..." for a in added],
            )
        if removed:
            logger.info(
                "監視対象解除: %s",
                [a[:10] + "..." for a in removed],
            )

    async def _subscribe_all(self, ws: Any) -> None:
        """全ターゲットに対してuserFillsサブスクリプションを送信する。"""
        for address in self._targets:
            sub_msg = {
                "method": "subscribe",
                "subscription": {
                    "type": "userFills",
                    "user": address,
                },
            }
            await ws.send(json.dumps(sub_msg))
            logger.debug("サブスクリプション送信: %s", address[:10] + "...")

        logger.info(
            "%d アドレスの userFills サブスクリプションを開始",
            len(self._targets),
        )

    def _parse_fill(self, raw_data: dict) -> list[TradeSignal]:
        """WebSocketから受信したfillデータをTradeSignalに変換する。

        受信データの構造:
        {
            "channel": "userFills",
            "data": {
                "isSnapshot": bool,
                "user": "0x...",
                "fills": [
                    {
                        "coin": "ETH",
                        "px": "1800.5",
                        "sz": "0.1",
                        "side": "B",  (B=Buy, A=Ask/Sell)
                        "time": 1234567890000,
                        "hash": "0x...",
                        "startPosition": "...",
                        "dir": "Open Long",
                        "closedPnl": "...",
                        "oid": 12345,
                        "crossed": true,
                        "fee": "...",
                        "tid": 67890,
                        ...
                    }
                ]
            }
        }
        """
        signals: list[TradeSignal] = []

        try:
            channel = raw_data.get("channel", "")
            if channel != "userFills":
                return signals

            data = raw_data.get("data", {})

            # スナップショットメッセージは過去データなのでスキップ
            if data.get("isSnapshot", False):
                logger.debug("スナップショットメッセージをスキップ")
                return signals

            user = data.get("user", "")
            fills = data.get("fills", [])

            for fill in fills:
                side_raw = fill.get("side", "")
                side = "Buy" if side_raw == "B" else "Sell"

                signal = TradeSignal(
                    target_address=user,
                    coin=fill.get("coin", ""),
                    side=side,
                    size=float(fill.get("sz", "0")),
                    price=float(fill.get("px", "0")),
                    fill_hash=fill.get("hash", f"{user}_{fill.get('tid', '')}"),
                )
                signals.append(signal)

                logger.info(
                    "📊 シグナル検出: %s | %s %s | サイズ: %.4f | 価格: %.2f",
                    signal.coin,
                    signal.side,
                    signal.target_address[:10] + "...",
                    signal.size,
                    signal.price,
                )

        except (KeyError, ValueError, TypeError) as e:
            logger.warning("fill解析エラー: %s | データ: %s", e, raw_data)

        return signals

    async def _listen(self) -> None:
        """WebSocket接続を開き、メッセージを受信する。"""
        if not self._targets:
            logger.warning("監視対象が0件のため、待機します")
            await asyncio.sleep(10)
            return

        logger.info("WebSocket接続中: %s", self.config.ws_url)

        async with websockets.connect(
            self.config.ws_url,
            ping_interval=20,
            ping_timeout=10,
            close_timeout=5,
        ) as ws:
            self._ws = ws
            self._backoff = self.INITIAL_BACKOFF  # 接続成功でバックオフリセット

            logger.info("✅ WebSocket接続成功")

            # 全ターゲットにサブスクライブ
            await self._subscribe_all(ws)

            # メッセージ受信ループ
            async for message in ws:
                try:
                    raw = json.loads(message)
                    signals = self._parse_fill(raw)
                    for sig in signals:
                        await self.signal_queue.put(sig)
                except json.JSONDecodeError:
                    logger.warning("無効なJSONメッセージ: %s", message[:200])

    async def run(self) -> None:
        """監視ループのメインエントリーポイント。

        切断時は指数バックオフで自動再接続する。
        """
        self._running = True
        logger.info("監視層を起動")

        while self._running:
            try:
                await self._listen()
            except websockets.exceptions.ConnectionClosed as e:
                logger.warning("WebSocket切断 (code=%s): %s", e.code, e.reason)
            except ConnectionError as e:
                logger.warning("接続エラー: %s", e)
            except Exception as e:
                logger.exception("監視中に予期しないエラー: %s", e)

            if not self._running:
                break

            # 指数バックオフで再接続
            logger.info("%.1f秒後に再接続...", self._backoff)
            await asyncio.sleep(self._backoff)
            self._backoff = min(
                self._backoff * self.BACKOFF_FACTOR,
                self.MAX_BACKOFF,
            )

    def stop(self) -> None:
        """監視ループを停止する。"""
        self._running = False
        logger.info("監視層を停止中...")

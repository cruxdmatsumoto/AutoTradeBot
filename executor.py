"""
実行層：コピートレード注文発注

監視層から受信したTradeSignalに基づき、自分のアカウントで注文を実行する。
注文サイズの比率計算、スリッページ検証、重複防止を含む。
"""

from __future__ import annotations

import asyncio
import time
from pathlib import Path
from typing import Any

import httpx
from eth_account import Account
from hyperliquid.exchange import Exchange
from hyperliquid.info import Info

from config import Config
from utils import get_account_value, load_json, save_json, setup_logger
from watcher import TradeSignal

logger = setup_logger("executor")

PROCESSED_FILLS_PATH = Path(__file__).parent / "processed_fills.json"


class CopyTradeExecutor:
    """コピートレード注文の実行エンジン。

    ターゲットの取引シグナルを受け取り、
    自分の資産に合わせたサイズで注文を発注する。
    """

    def __init__(self, config: Config):
        self.config = config

        # 処理済みfillハッシュ（重複防止）
        self._processed: set[str] = set()
        self._load_processed()

        # SDK初期化
        self._account = Account.from_key(config.agent_private_key)
        self._info = Info(config.info_url, skip_ws=True)

        # Exchange SDK（API Agent鍵で認証）
        self._exchange = Exchange(
            self._account,
            config.exchange_url,
            account_address=config.account_address,
        )

        # キャッシュ
        self._my_account_value: float = 0.0
        self._last_value_fetch: float = 0.0
        self._asset_meta: dict[str, Any] = {}  # coin -> meta info

        logger.info(
            "実行層初期化完了 | アドレス: %s",
            config.account_address[:10] + "...",
        )

    def _load_processed(self) -> None:
        """処理済みfillハッシュを読み込む。"""
        data = load_json(PROCESSED_FILLS_PATH, default={"hashes": []})
        self._processed = set(data.get("hashes", []))
        logger.debug("処理済みfill: %d 件", len(self._processed))

    def _save_processed(self) -> None:
        """処理済みfillハッシュを永続化する。

        最新1000件のみ保持する（メモリとディスクの節約）。
        """
        hashes = list(self._processed)[-1000:]
        save_json(PROCESSED_FILLS_PATH, {"hashes": hashes})

    def is_duplicate(self, fill_hash: str) -> bool:
        """このfillが既に処理済みかチェックする。"""
        return fill_hash in self._processed

    def mark_processed(self, fill_hash: str) -> None:
        """fillを処理済みとしてマークする。"""
        self._processed.add(fill_hash)
        self._save_processed()

    async def _refresh_account_value(self) -> float:
        """自分のアカウント総資産額を取得する（5分キャッシュ）。"""
        now = time.time()
        if now - self._last_value_fetch > 300:  # 5分
            self._my_account_value = await get_account_value(self.config)
            self._last_value_fetch = now
            logger.debug("資産額更新: $%.2f", self._my_account_value)
        return self._my_account_value

    async def _get_target_account_value(self, address: str) -> float:
        """ターゲットのアカウント総資産額を取得する。"""
        return await get_account_value(self.config, address=address)

    async def _get_current_mid(self, coin: str) -> float:
        """指定銘柄の現在のmid価格を取得する。"""
        async with httpx.AsyncClient(timeout=10.0) as client:
            resp = await client.post(
                self.config.info_url,
                json={"type": "allMids"},
            )
            resp.raise_for_status()
            mids = resp.json()
        return float(mids.get(coin, "0"))

    async def _get_sz_decimals(self, coin: str) -> int:
        """銘柄のサイズ小数点桁数を取得する。"""
        if not self._asset_meta:
            async with httpx.AsyncClient(timeout=10.0) as client:
                resp = await client.post(
                    self.config.info_url,
                    json={"type": "meta"},
                )
                resp.raise_for_status()
                meta = resp.json()

            for asset in meta.get("universe", []):
                self._asset_meta[asset["name"]] = asset

        asset_info = self._asset_meta.get(coin, {})
        return int(asset_info.get("szDecimals", 3))

    def calculate_order_size(
        self,
        target_size: float,
        my_value: float,
        target_value: float,
    ) -> float:
        """ターゲットと自分の資産比率に基づき注文サイズを計算する。

        Args:
            target_size: ターゲットの約定サイズ
            my_value: 自分の総資産額 (USD)
            target_value: ターゲットの総資産額 (USD)

        Returns:
            自分の注文サイズ
        """
        if target_value <= 0:
            logger.warning("ターゲット資産額が0以下: $%.2f", target_value)
            return 0.0

        ratio = my_value / target_value
        my_size = target_size * ratio

        logger.debug(
            "サイズ計算: ターゲット=%.4f × 比率=%.4f → 自分=%.4f",
            target_size,
            ratio,
            my_size,
        )
        return my_size

    def validate_order(self, size: float, price: float) -> bool:
        """注文が最小注文額を満たしているか検証する。

        Args:
            size: 注文サイズ
            price: 現在価格

        Returns:
            バリデーション結果
        """
        notional = size * price
        if notional < self.config.min_order_usd:
            logger.warning(
                "⚠️ 最小注文額未達: $%.2f < $%.2f",
                notional,
                self.config.min_order_usd,
            )
            return False
        return True

    def check_slippage(self, target_px: float, current_mid: float) -> bool:
        """スリッページが許容範囲内か検証する。

        Args:
            target_px: ターゲットの約定価格
            current_mid: 現在のmid価格

        Returns:
            スリッページが許容範囲内ならTrue
        """
        if target_px <= 0 or current_mid <= 0:
            return False

        slippage = abs(current_mid - target_px) / target_px

        if slippage > self.config.slippage_tolerance:
            logger.warning(
                "⚠️ スリッページ超過: %.4f%% > %.4f%%",
                slippage * 100,
                self.config.slippage_tolerance * 100,
            )
            return False

        logger.debug("スリッページOK: %.4f%%", slippage * 100)
        return True

    async def execute_copy_trade(self, signal: TradeSignal) -> dict | None:
        """トレードシグナルに基づきコピートレード注文を発注する。

        バリデーション → サイズ計算 → スリッページ確認 → IOC注文

        Args:
            signal: 監視層から受信したTradeSignal

        Returns:
            注文結果の辞書。スキップ時はNone。
        """
        # 1. 重複チェック
        if self.is_duplicate(signal.fill_hash):
            logger.debug("重複fill: %s", signal.fill_hash[:20])
            return None

        logger.info(
            "🔄 コピートレード開始: %s %s (ターゲット: %s)",
            signal.side,
            signal.coin,
            signal.target_address[:10] + "...",
        )

        try:
            # 2. 現在のmid価格を取得
            current_mid = await self._get_current_mid(signal.coin)
            if current_mid <= 0:
                logger.error("mid価格が取得できません: %s", signal.coin)
                self.mark_processed(signal.fill_hash)
                return None

            # 3. スリッページ確認
            if not self.check_slippage(signal.price, current_mid):
                logger.info("❌ スリッページ超過のためスキップ")
                self.mark_processed(signal.fill_hash)
                return None

            # 4. 資産比率計算
            my_value = await self._refresh_account_value()
            target_value = await self._get_target_account_value(signal.target_address)

            my_size = self.calculate_order_size(
                signal.size, my_value, target_value
            )

            # 5. サイズの丸め
            sz_decimals = await self._get_sz_decimals(signal.coin)
            my_size = round(my_size, sz_decimals)

            # 6. 最小注文額チェック
            if not self.validate_order(my_size, current_mid):
                logger.info("❌ 最小注文額未達のためスキップ")
                self.mark_processed(signal.fill_hash)
                return None

            # 7. IOC成行注文を発注
            is_buy = signal.side == "Buy"

            # スリッページを考慮した指値（IOCなので実質成行）
            slippage_mult = 1.005 if is_buy else 0.995
            limit_px = round(current_mid * slippage_mult, 6)

            result = self._exchange.order(
                signal.coin,
                is_buy,
                my_size,
                limit_px,
                order_type={"limit": {"tif": "Ioc"}},
            )

            # 8. 処理済みとしてマーク
            self.mark_processed(signal.fill_hash)

            logger.info(
                "✅ 注文実行完了: %s %s | サイズ: %.4f | 指値: %.2f | 結果: %s",
                signal.side,
                signal.coin,
                my_size,
                limit_px,
                result,
            )

            return result

        except Exception as e:
            logger.exception(
                "注文実行エラー: %s %s | %s",
                signal.side,
                signal.coin,
                e,
            )
            # エラーでも重複防止のためマーク
            self.mark_processed(signal.fill_hash)
            return None

    async def run(self, signal_queue: asyncio.Queue[TradeSignal]) -> None:
        """シグナルキューからトレードシグナルを消費し続けるワーカー。

        Args:
            signal_queue: 監視層からのシグナルキュー
        """
        logger.info("実行層ワーカー起動 | シグナル待機中...")

        while True:
            try:
                signal = await signal_queue.get()
                await self.execute_copy_trade(signal)
                signal_queue.task_done()
            except asyncio.CancelledError:
                logger.info("実行層ワーカー停止")
                break
            except Exception as e:
                logger.exception("ワーカーで予期しないエラー: %s", e)
                await asyncio.sleep(1)

"""
ユーティリティモジュール

ロギング設定、JSON永続化ヘルパー、資産額取得などの共通機能を提供する。
"""

from __future__ import annotations

import json
import logging
import sys
from pathlib import Path
from typing import Any

import httpx

from config import Config

# ---------------------------------------------------------------------------
# ロギング設定
# ---------------------------------------------------------------------------

LOG_DIR = Path(__file__).parent / "logs"
LOG_DIR.mkdir(exist_ok=True)


def setup_logger(name: str, level: int = logging.INFO) -> logging.Logger:
    """ファイル+コンソール出力のロガーを返す。"""
    logger = logging.getLogger(name)
    if logger.handlers:
        return logger

    logger.setLevel(level)
    fmt = logging.Formatter(
        "%(asctime)s | %(name)-14s | %(levelname)-7s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    # コンソールハンドラ
    sh = logging.StreamHandler(sys.stdout)
    sh.setFormatter(fmt)
    logger.addHandler(sh)

    # ファイルハンドラ
    fh = logging.FileHandler(LOG_DIR / f"{name}.log", encoding="utf-8")
    fh.setFormatter(fmt)
    logger.addHandler(fh)

    return logger


# ---------------------------------------------------------------------------
# JSON 永続化
# ---------------------------------------------------------------------------


def load_json(path: Path, default: Any = None) -> Any:
    """JSONファイルを読み込む。ファイルが存在しない場合は default を返す。"""
    if not path.exists():
        return default if default is not None else {}
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def save_json(path: Path, data: Any) -> None:
    """データをJSONファイルに書き込む。"""
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)


# ---------------------------------------------------------------------------
# 資産額取得
# ---------------------------------------------------------------------------


async def get_account_value(config: Config, address: str | None = None) -> float:
    """指定アドレスの総資産額（USD）を取得する。

    Args:
        config: アプリケーション設定
        address: 取得対象のアドレス。Noneの場合は自分のアドレスを使用。

    Returns:
        総資産額 (USD)

    Raises:
        httpx.HTTPStatusError: API呼び出しに失敗した場合
    """
    addr = address or config.account_address
    async with httpx.AsyncClient() as client:
        resp = await client.post(
            config.info_url,
            json={"type": "clearinghouseState", "user": addr},
        )
        resp.raise_for_status()
        data = resp.json()

    # marginSummary.accountValue に総資産額が入っている
    margin_summary = data.get("marginSummary", {})
    return float(margin_summary.get("accountValue", "0"))


async def get_user_state(config: Config, address: str | None = None) -> dict:
    """指定アドレスの完全なユーザー状態を取得する。

    Args:
        config: アプリケーション設定
        address: 取得対象のアドレス。Noneの場合は自分のアドレスを使用。

    Returns:
        ユーザー状態の辞書
    """
    addr = address or config.account_address
    async with httpx.AsyncClient() as client:
        resp = await client.post(
            config.info_url,
            json={"type": "clearinghouseState", "user": addr},
        )
        resp.raise_for_status()
        return resp.json()


async def get_meta(config: Config) -> dict:
    """取引所メタデータ（アセット情報、szDecimalsなど）を取得する。"""
    async with httpx.AsyncClient() as client:
        resp = await client.post(
            config.info_url,
            json={"type": "meta"},
        )
        resp.raise_for_status()
        return resp.json()

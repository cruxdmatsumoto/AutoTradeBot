"""
トレーダー追跡リスト管理ツール

使い方:
  python scrape_leaderboard.py add 0xABC...         アドレスを追加
  python scrape_leaderboard.py remove 0xABC...      アドレスを削除
  python scrape_leaderboard.py list                  現在の追跡リストを表示
  python scrape_leaderboard.py check                 全アドレスの残高を確認
  python scrape_leaderboard.py check 0xABC...        特定アドレスの残高を確認

Hyperliquid の公式 info API にはリーダーボードエンドポイントがないため、
https://app.hyperliquid.xyz/leaderboard で上位トレーダーのアドレスを確認し、
このツールで追跡リストに追加してください。
"""

import asyncio
import sys
from pathlib import Path

import httpx

from utils import load_json, save_json

TRACKING_FILE = Path(__file__).parent / "tracking_list.json"
MAINNET_API = "https://api.hyperliquid.xyz/info"


def load_addresses() -> list[str]:
    data = load_json(TRACKING_FILE, default={"addresses": []})
    return data.get("addresses", [])


def save_addresses(addresses: list[str]) -> None:
    save_json(TRACKING_FILE, {"addresses": addresses})


def cmd_add(address: str) -> None:
    addrs = load_addresses()
    if address in addrs:
        print(f"既に登録済み: {address}")
    else:
        addrs.append(address)
        save_addresses(addrs)
        print(f"追加しました: {address}")
    print(f"合計: {len(addrs)} アドレス")


def cmd_remove(address: str) -> None:
    addrs = load_addresses()
    if address in addrs:
        addrs.remove(address)
        save_addresses(addrs)
        print(f"削除しました: {address}")
    else:
        print(f"見つかりません: {address}")
    print(f"合計: {len(addrs)} アドレス")


def cmd_list() -> None:
    addrs = load_addresses()
    if not addrs:
        print("追跡リストは空です。")
        print("追加方法: python scrape_leaderboard.py add 0xABC...")
        return
    print(f"=== 追跡リスト ({len(addrs)} アドレス) ===\n")
    for i, addr in enumerate(addrs, 1):
        print(f"  {i:>2}. {addr}")


async def cmd_check(address: str | None = None) -> None:
    addresses = [address] if address else load_addresses()
    if not addresses:
        print("追跡リストは空です。")
        return

    print(f"=== チェック中 ({len(addresses)} アドレス) ===\n")

    async with httpx.AsyncClient(timeout=15) as client:
        for addr in addresses:
            try:
                r = await client.post(
                    MAINNET_API,
                    json={"type": "clearinghouseState", "user": addr},
                )
                if r.status_code != 200:
                    print(f"  {addr[:14]}... | ERROR: {r.status_code}")
                    continue

                data = r.json()
                ms = data.get("marginSummary", {})
                acc_val = float(ms.get("accountValue", "0"))
                positions = data.get("assetPositions", [])

                upnl = sum(
                    float(p.get("position", {}).get("unrealizedPnl", "0"))
                    for p in positions
                )
                pnl_str = f"+${upnl:,.0f}" if upnl >= 0 else f"-${abs(upnl):,.0f}"

                print(
                    f"  {addr[:14]}... | "
                    f"${acc_val:>12,.0f} | "
                    f"{len(positions):>2} pos | "
                    f"uPnL: {pnl_str}"
                )

                # ポジション詳細
                for p in positions[:3]:
                    pos = p.get("position", {})
                    coin = pos.get("coin", "?")
                    szi = float(pos.get("szi", "0"))
                    direction = "LONG" if szi > 0 else "SHORT"
                    entry = pos.get("entryPx", "?")
                    pupnl = float(pos.get("unrealizedPnl", "0"))
                    print(
                        f"      {coin:>8s} {direction:>5s} | "
                        f"sz: {abs(szi):.4f} | "
                        f"entry: {entry} | "
                        f"uPnL: ${pupnl:,.0f}"
                    )
                if len(positions) > 3:
                    print(f"      ... +{len(positions) - 3} more")

            except Exception as e:
                print(f"  {addr[:14]}... | ERROR: {e}")
            print()


def main() -> None:
    if len(sys.argv) < 2:
        print(__doc__)
        return

    cmd = sys.argv[1].lower()

    if cmd == "add" and len(sys.argv) >= 3:
        cmd_add(sys.argv[2])
    elif cmd == "remove" and len(sys.argv) >= 3:
        cmd_remove(sys.argv[2])
    elif cmd == "list":
        cmd_list()
    elif cmd == "check":
        addr = sys.argv[2] if len(sys.argv) >= 3 else None
        asyncio.run(cmd_check(addr))
    else:
        print(__doc__)


if __name__ == "__main__":
    main()

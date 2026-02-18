"""
テストスクリプト

Hyperliquid API の各種テストを実行する。

使い方:
    python test_ws.py                    # WebSocket監視テスト (デフォルトアドレス)
    python test_ws.py 0xABCD...          # WebSocket監視テスト (指定アドレス)
    python test_ws.py --leaderboard      # トレーダー情報取得テスト
    python test_ws.py --connectivity     # 基本疎通テスト
"""

from __future__ import annotations

import asyncio
import json
import sys

import httpx

# デフォルトの監視対象（活発なトレーダー）
DEFAULT_TARGET = "0xf3f496c9486be5924a93d67e98298733bb32fdca"

API_URL = "https://api.hyperliquid.xyz/info"
WS_URL = "wss://api.hyperliquid.xyz/ws"


async def test_connectivity() -> None:
    """基本疎通テスト: allMids と meta を取得"""
    print("[Connectivity Test] Hyperliquid API 疎通確認")
    print("=" * 60)

    async with httpx.AsyncClient(timeout=15.0) as client:
        # allMids テスト
        r = await client.post(API_URL, json={"type": "allMids"})
        r.raise_for_status()
        mids = r.json()
        print(f"[OK] allMids: {len(mids)} coins")

        # いくつかの主要通貨を表示
        for coin in ["BTC", "ETH", "SOL", "HYPE"]:
            if coin in mids:
                print(f"  {coin}: ${float(mids[coin]):,.2f}")

        # meta テスト
        r2 = await client.post(API_URL, json={"type": "meta"})
        r2.raise_for_status()
        meta = r2.json()
        universe = meta.get("universe", [])
        print(f"\n[OK] meta: {len(universe)} perp assets")

        # clearinghouseState テスト (ゼロアドレス)
        r3 = await client.post(
            API_URL,
            json={
                "type": "clearinghouseState",
                "user": "0x0000000000000000000000000000000000000000",
            },
        )
        r3.raise_for_status()
        state = r3.json()
        ms = state.get("marginSummary", {})
        print(f"\n[OK] clearinghouseState:")
        print(f"  accountValue: ${float(ms.get('accountValue', '0')):,.2f}")

    print("\n" + "=" * 60)
    print("[PASS] 全ての疎通テスト成功!")


async def test_trader_info() -> None:
    """トレーダー情報取得テスト"""
    print("[Trader Info Test] トレーダー情報取得テスト")
    print("=" * 60)

    test_addresses = [
        DEFAULT_TARGET,
    ]

    async with httpx.AsyncClient(timeout=15.0) as client:
        for addr in test_addresses:
            print(f"\n--- {addr[:14]}... ---")

            r = await client.post(
                API_URL,
                json={"type": "clearinghouseState", "user": addr},
            )

            if r.status_code != 200:
                print(f"  [ERROR] Status: {r.status_code}")
                continue

            state = r.json()
            ms = state.get("marginSummary", {})
            positions = state.get("assetPositions", [])
            account_value = float(ms.get("accountValue", "0"))

            print(f"  Account Value: ${account_value:,.2f}")
            print(f"  Positions: {len(positions)}")

            for p in positions[:5]:
                pos = p.get("position", {})
                coin = pos.get("coin", "?")
                szi = float(pos.get("szi", "0"))
                entry_px = pos.get("entryPx", "?")
                upnl = float(pos.get("unrealizedPnl", "0"))
                direction = "LONG" if szi > 0 else "SHORT"
                print(
                    f"    {coin:>8s} | {direction} | "
                    f"Size: {abs(szi):.4f} | "
                    f"Entry: {entry_px} | "
                    f"uPnL: ${upnl:,.2f}"
                )

            if len(positions) > 5:
                print(f"    ... +{len(positions) - 5} more")

    print("\n" + "=" * 60)
    print("[PASS] トレーダー情報テスト完了!")


async def test_websocket(target_address: str) -> None:
    """WebSocket userFills 監視テスト"""
    import websockets

    print(f"[WebSocket Test] userFills 監視テスト")
    print(f"  URL: {WS_URL}")
    print(f"  Target: {target_address}")
    print("=" * 60)
    print("メッセージ待機中... (Ctrl+C で終了)")
    print()

    async with websockets.connect(
        WS_URL,
        ping_interval=20,
        ping_timeout=10,
    ) as ws:
        # userFills サブスクリプション
        sub_msg = {
            "method": "subscribe",
            "subscription": {
                "type": "userFills",
                "user": target_address,
            },
        }
        await ws.send(json.dumps(sub_msg))
        print("[OK] userFills subscription sent")

        msg_count = 0
        async for message in ws:
            msg_count += 1
            try:
                data = json.loads(message)
                channel = data.get("channel", "unknown")

                if channel == "subscriptionResponse":
                    print(f"[{msg_count}] Subscription confirmed")
                elif channel == "userFills":
                    fill_data = data.get("data", {})
                    is_snapshot = fill_data.get("isSnapshot", False)
                    fills = fill_data.get("fills", [])
                    tag = "SNAPSHOT" if is_snapshot else "REALTIME"
                    print(f"\n[{msg_count}] {tag} userFills ({len(fills)} fills)")
                    for f in fills[:5]:
                        side = "BUY " if f.get("side") == "B" else "SELL"
                        print(
                            f"  {side} | {f.get('coin', '?'):>8s} "
                            f"| sz: {f.get('sz', '?'):>12s} "
                            f"| px: {f.get('px', '?'):>12s} "
                            f"| dir: {f.get('dir', '?')}"
                        )
                    if len(fills) > 5:
                        print(f"  ... +{len(fills) - 5} more")
                else:
                    print(f"[{msg_count}] channel={channel}")

            except json.JSONDecodeError:
                print(f"[WARN] Invalid JSON: {message[:100]}")


if __name__ == "__main__":
    target = sys.argv[1] if len(sys.argv) > 1 else DEFAULT_TARGET

    try:
        if target == "--leaderboard":
            asyncio.run(test_trader_info())
        elif target == "--connectivity":
            asyncio.run(test_connectivity())
        else:
            asyncio.run(test_websocket(target))
    except KeyboardInterrupt:
        print("\n[STOP] テスト終了")

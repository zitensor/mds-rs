#!/usr/bin/env python3
"""连 mds-rs 验证 binance 深度数据的正确性。

检查项：
  1. 能收到 DEPTH 全量快照（修复前完全收不到）
  2. bids 降序 / asks 升序
  3. bid1 < ask1（盘口不交叉——档位错乱时必然违反）
  4. 能收到 DIFF 增量
"""
import asyncio
import json
import sys

import websockets


async def main(port, symbol):
    uri = f"ws://127.0.0.1:{port}/"
    async with websockets.connect(uri) as ws:
        await ws.send(json.dumps({
            "symbol": symbol,
            "orderBook": True,
            "bookDiff": False,   # 要 DEPTH 全量
            "bookLevel": 10,
            "ticker": True,
            "trades": True,
        }))
        await ws.send(json.dumps({
            "symbol": symbol,
            "orderBook": True,
            "bookDiff": True,    # 也要 DIFF
        }))

        seen = {}
        checks, fails = [], []

        def check(cond, name, detail=""):
            (checks if cond else fails).append(f"{name} {detail}".strip())

        deadline = asyncio.get_event_loop().time() + 20
        depth_validated = 0

        while asyncio.get_event_loop().time() < deadline:
            try:
                raw = await asyncio.wait_for(ws.recv(), timeout=5)
            except asyncio.TimeoutError:
                break
            msg = json.loads(raw)
            dt = msg.get("dataType", "")
            seen[dt] = seen.get(dt, 0) + 1

            if dt == "DEPTH" and depth_validated < 3:
                bids = msg.get("bids") or []
                asks = msg.get("asks") or []
                if bids and asks:
                    depth_validated += 1
                    bp = [float(b[0]) for b in bids]
                    ap = [float(a[0]) for a in asks]
                    check(bp == sorted(bp, reverse=True),
                          f"DEPTH#{depth_validated} bids 降序", str(bp[:3]))
                    check(ap == sorted(ap),
                          f"DEPTH#{depth_validated} asks 升序", str(ap[:3]))
                    check(bp[0] < ap[0],
                          f"DEPTH#{depth_validated} 盘口不交叉",
                          f"bid1={bp[0]} ask1={ap[0]}")

            if depth_validated >= 3 and seen.get("DIFF", 0) > 0:
                break

        print("收到的消息类型:", json.dumps(seen))
        check(seen.get("DEPTH", 0) > 0, "收到 DEPTH 全量快照",
              f"{seen.get('DEPTH', 0)} 条")
        check(seen.get("DIFF", 0) > 0, "收到 DIFF 增量",
              f"{seen.get('DIFF', 0)} 条")

        print()
        for c in checks:
            print(f"  PASS  {c}")
        for f in fails:
            print(f"  FAIL  {f}")
        print(f"\n{len(checks)}/{len(checks) + len(fails)} checks passed")
        return not fails


if __name__ == "__main__":
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 17510
    symbol = sys.argv[2] if len(sys.argv) > 2 else "BTCUSDT"
    try:
        ok = asyncio.run(main(port, symbol))
    except Exception as e:
        print(f"ERROR: {type(e).__name__}: {e}")
        sys.exit(1)
    sys.exit(0 if ok else 1)

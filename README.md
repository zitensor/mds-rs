# MDS-RS - Market Data Service (Rust)

高性能多交易所市场数据服务 Rust 实现，100% 兼容 Infrastructure Python 版本协议。

## 支持的交易所

- Binance (Spot / USDT-M Swap / Coin-M Futures)
- OKX (Spot / Swap)
- Bybit (Spot / Linear / Inverse)
- KuCoin (Spot / Futures)
- Bit.com (Spot / Futures)

## 编译

```bash
cargo build --release
```

产物: `target/release/mds-rs` (约 6MB 单二进制)

`GET /status` 提供交易所行情 WebSocket、策略连接数与最近行情时间。指标使用原子变量
更新，不扫描订单簿，也不会由监控请求触发交易所 API。

## 使用

```bash
# Binance 永续合约
./mds-rs -e binance -p 8765 -t swap

# OKX 永续合约
./mds-rs -e okx -p 8766 -t swap

# Bybit Linear
./mds-rs -e bybit -p 8767 -t linear

# KuCoin 合约
./mds-rs -e kucoin -p 8768 -t fut

# Bit.com Futures
./mds-rs -e bit -p 8769 -t futures

# 使用 Nacos 配置
./mds-rs --ncs MDS_BYBIT_LINEAR_7510
```

## CLI 参数

| 参数 | 说明 | 默认值 |
|------|------|--------|
| `-e, --exchange` | 交易所: binance, okx, bybit, kucoin, bit | 必填 |
| `-p, --port` | 监听端口 | 必填 |
| `-t, --product_type` | 产品类型: spot, swap, linear, inverse, fut, futures | spot |
| `-s, --symbols` | 初始订阅 symbols (逗号分隔) | 空 |
| `-l, --log` | 日志文件路径 | logs/mds.log |
| `--sim` | 模拟盘 (testnet) 模式 | false |
| `--ip_index` | 出站 IP 索引 | 0 |
| `--ncs, --config_nacos` | Nacos 配置 dataId | 空 |
| `--nacos-addr` | Nacos 服务地址 | http://127.0.0.1:8848 |

## 协议兼容性

客户端连接方式与 Python 版本完全一致，无需任何修改：

```python
import websockets, json, asyncio

async def main():
    async with websockets.connect("ws://127.0.0.1:8765") as ws:
        await ws.send(json.dumps({
            "symbol": "BTCUSDT",
            "ticker": True,
            "trades": False,
            "orderBook": False
        }))
        async for msg in ws:
            print(json.loads(msg))

asyncio.run(main())
```

## Docker 部署

```bash
docker build -t mds-rs .
docker run -d --name mds-binance mds-rs -e binance -p 8765 -t swap
```

## systemd 部署

```ini
[Unit]
Description=MDS Binance (Rust)
After=network.target

[Service]
Type=simple
User=ec2-user
ExecStart=/usr/local/bin/mds -e binance -p 8765 -t swap
Restart=always
RestartSec=5

[Install]
WantedBy=multi-user.target
```

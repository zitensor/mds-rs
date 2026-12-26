/// All exchange WebSocket and REST URLs from infrastructure/utils/constants.py

// Binance
pub const WSS_API_SPOT_BINANCE: &str = "wss://stream.binance.com:9443";
pub const WSS_API_SWAP_BINANCE: &str = "wss://fstream.binance.com";
pub const WSS_API_FUT_BINANCE: &str = "wss://dstream.binance.com";
pub const REST_API_SPOT_BINANCE: &str = "https://api.binance.com";
pub const REST_API_SWAP_BINANCE: &str = "https://fapi.binance.com";
pub const REST_API_FUT_BINANCE: &str = "https://dapi.binance.com";

pub const SIMULATED_WSS_API_SPOT_BINANCE: &str = "wss://stream.testnet.binance.vision";
pub const SIMULATED_WSS_API_UM_BINANCE: &str = "wss://stream.binancefuture.com";
pub const SIMULATED_WSS_API_CM_BINANCE: &str = "wss://dstream.binancefuture.com";
pub const SIMULATED_REST_API_SPOT_BINANCE: &str = "https://testnet.binance.vision";
pub const SIMULATED_REST_API_UM_BINANCE: &str = "https://testnet.binancefuture.com";

// OKX
pub const WSS_API_OKEX_PUB: &str = "wss://ws.okx.com:8443/ws/v5/public";
pub const WSS_API_OKEX_KLINE: &str = "wss://ws.okx.com:8443/ws/v5/business";
pub const SIMULATED_WSS_API_OKEX_PUB: &str = "wss://wspap.okx.com:8443/ws/v5/public?brokerId=9999";
pub const SIMULATED_WSS_API_OKEX_KLINE: &str = "wss://wspap.okx.com:8443/ws/v5/business?brokerId=9999";

// Bybit
pub const WSS_API_BYBIT_SPOT: &str = "wss://stream.bybit.com/v5/public/spot";
pub const WSS_API_BYBIT_LINEAR: &str = "wss://stream.bybit.com/v5/public/linear";
pub const WSS_API_BYBIT_INVERSE: &str = "wss://stream.bybit.com/v5/public/inverse";
// Bybit Demo Trading only exposes a private stream on stream-demo.bybit.com.
// Its public market data is explicitly the mainnet stream, so simulated MDS
// must not use the separate Testnet market.
pub const SIMULATED_WSS_API_BYBIT_SPOT: &str = WSS_API_BYBIT_SPOT;
pub const SIMULATED_WSS_API_BYBIT_LINEAR: &str = WSS_API_BYBIT_LINEAR;
pub const SIMULATED_WSS_API_BYBIT_INVERSE: &str = WSS_API_BYBIT_INVERSE;
pub const REST_API_BYBIT: &str = "https://api.bybit.com";
pub const SIMULATED_REST_API_BYBIT: &str = "https://api-demo.bybit.com";

// KuCoin
pub const REST_API_FUT_KUCOIN: &str = "https://api-futures.kucoin.com";
pub const REST_API_SPOT_KUCOIN: &str = "https://api.kucoin.com";

// Bit.com
pub const WSS_API_SPOT_BIT: &str = "wss://spot-ws.bit.com";
pub const WSS_API_FUTURES_BIT: &str = "wss://ws.bit.com";
pub const SIMULATED_WSS_API_SPOT_BIT: &str = "wss://betaspot-ws.bitexch.dev";
pub const SIMULATED_WSS_API_FUTURES_BIT: &str = "wss://betaws.bitexch.dev";
pub const REST_API_SPOT_BIT: &str = "https://spot-api.bit.com";
pub const REST_API_FUTURES_BIT: &str = "https://api.bit.com";
pub const SIMULATED_REST_API_SPOT_BIT: &str = "https://betaspot-api.bitexch.dev";
pub const SIMULATED_REST_API_FUTURES_BIT: &str = "https://betaapi.bitexch.dev";

// Supported exchanges
pub const EX_NAME_BINANCE: &str = "BINANCE";
pub const EX_NAME_OKX: &str = "OKEX";
pub const EX_NAME_BYBIT: &str = "BYBIT";
pub const EX_NAME_KUCOIN: &str = "KUCOIN";
pub const EX_NAME_BIT: &str = "BIT";

pub const SUPPORTED_EXCHANGES: &[&str] = &[
    EX_NAME_BINANCE,
    EX_NAME_OKX,
    EX_NAME_BYBIT,
    EX_NAME_KUCOIN,
    EX_NAME_BIT,
];

/// Fetch config from Nacos.
pub async fn fetch_nacos_config(
    data_id: &str,
    nacos_addr: &str,
) -> Option<serde_json::Value> {
    let url = format!(
        "{}/nacos/v1/cs/configs?dataId={}&group=DEFAULT_GROUP",
        nacos_addr, data_id
    );
    match reqwest::get(&url).await {
        Ok(resp) => match resp.json::<serde_json::Value>().await {
            Ok(v) => Some(v),
            Err(e) => {
                tracing::error!("Failed to parse nacos config: {}", e);
                None
            }
        },
        Err(e) => {
            tracing::error!("Failed to fetch nacos config: {}", e);
            None
        }
    }
}

/// [mds-test] 布尔型环境变量开关：值为 1 / true / yes / on（不分大小写）时为真，未设置或其他值为假。
pub fn env_flag(name: &str) -> bool {
    std::env::var(name).map(|v| flag_value(&v)).unwrap_or(false)
}

fn flag_value(value: &str) -> bool {
    matches!(value.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on")
}

#[cfg(test)]
mod env_flag_tests {
    use super::flag_value;

    #[test]
    fn flag_value_accepts_common_truthy_spellings_only() {
        for v in ["1", "true", "TRUE", " yes ", "On"] {
            assert!(flag_value(v), "{v:?} should be true");
        }
        for v in ["", "0", "false", "no", "off", "2", "enable"] {
            assert!(!flag_value(v), "{v:?} should be false");
        }
    }
}

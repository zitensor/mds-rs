use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use tokio::net::TcpStream;
use tokio_tungstenite::{
    connect_async, tungstenite::Message, MaybeTlsStream, WebSocketStream,
};
use tracing::{error, info, warn};

pub type WsStream = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// Rust equivalent of infrastructure/TradingUtils/websocketClient.py
pub struct BaseWebsocketClient {
    url: String,
    allow_reconnect: bool,
    retry_seconds: u64,
    ws: Option<WsStream>,
}

/// 文本帧 -> 业务值。
///
/// 无法解析成 JSON 的文本（OKX 的保活应答就是纯文本 `pong`）返回 `Null`，
/// 表示"收到了但无需处理"；调用方只把 `None` 当作断线。
/// 这两者一旦混淆，每次 ping 都会被误判成断线。
fn parse_text_frame(text: &str) -> Value {
    serde_json::from_str(text).unwrap_or(Value::Null)
}

impl BaseWebsocketClient {
    pub fn new(url: &str, allow_reconnect: bool, retry_seconds: u64) -> Self {
        Self {
            url: url.to_string(),
            allow_reconnect,
            retry_seconds,
            ws: None,
        }
    }

    pub fn set_url(&mut self, url: String) {
        self.url = url;
    }

    pub fn url(&self) -> &str {
        &self.url
    }

    pub async fn connect(&mut self) -> bool {
        loop {
            info!("Connecting to {}", self.url);
            match connect_async(&self.url).await {
                Ok((stream, _)) => {
                    info!("Connected to {}", self.url);
                    self.ws = Some(stream);
                    return true;
                }
                Err(e) => {
                    error!("Failed to connect to {}: {}", self.url, e);
                    if !self.allow_reconnect {
                        return false;
                    }
                    warn!("Reconnecting in {}s", self.retry_seconds);
                    tokio::time::sleep(Duration::from_secs(self.retry_seconds)).await;
                }
            }
        }
    }

    pub async fn send_json(&mut self, msg: &Value) -> bool {
        if let Some(ws) = &mut self.ws {
            let text = msg.to_string();
            if let Err(e) = ws.send(Message::Text(text)).await {
                error!("Send error: {}", e);
                return false;
            }
            true
        } else {
            false
        }
    }

    pub async fn send_text(&mut self, text: &str) -> bool {
        if let Some(ws) = &mut self.ws {
            if let Err(e) = ws.send(Message::Text(text.to_string())).await {
                error!("Send text error: {}", e);
                return false;
            }
            true
        } else {
            false
        }
    }

    /// Read next message. Returns None if disconnected.
    /// 读下一帧。
    ///
    /// 返回值语义（三态，别再压缩成两态）：
    ///   - `None`     连接已断，调用方应重连
    ///   - `Null`     收到但无需处理（保活应答、无法解析的文本）
    ///   - `Some(v)`  业务 JSON
    ///
    /// 之前无法解析的文本走 `.ok()` 变成 `None`，与"连接断开"撞成同一个值：
    /// OKX 的保活应答是**纯文本 `pong`**（不是 JSON），于是每次 ping 完就被
    /// 误判成断线 —— 实测 okx MDS 每 30s 重连一次（连上 25s 发 ping，收到 pong
    /// 立刻 break，再等 5s 退避），行情每半分钟断一次口子。
    pub async fn recv(&mut self) -> Option<Value> {
        if let Some(ws) = &mut self.ws {
            match ws.next().await {
                Some(Ok(Message::Text(text))) => Some(parse_text_frame(&text)),
                Some(Ok(Message::Binary(data))) => {
                    // Try zlib decompress
                    use flate2::read::DeflateDecoder;
                    use std::io::Read;
                    let mut decoder = DeflateDecoder::new(&data[..]);
                    let mut decompressed = String::new();
                    if decoder.read_to_string(&mut decompressed).is_ok() {
                        Some(parse_text_frame(&decompressed))
                    } else {
                        // Try raw JSON
                        Some(serde_json::from_slice(&data).unwrap_or(Value::Null))
                    }
                }
                Some(Ok(Message::Close(_))) => {
                    info!("WebSocket closed by server");
                    None
                }
                Some(Ok(_)) => Some(Value::Null),
                Some(Err(e)) => {
                    warn!("WebSocket receive error: {}", e);
                    None
                }
                None => None,
            }
        } else {
            None
        }
    }

    pub async fn disconnect(&mut self) {
        if let Some(mut ws) = self.ws.take() {
            let _ = ws.close(None).await;
        }
    }

    pub fn is_connected(&self) -> bool {
        self.ws.is_some()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// OKX 的保活应答是纯文本 `pong`，不是 JSON。
    ///
    /// 曾经这里走 `serde_json::from_str(..).ok()`，解析失败得到 `None` ——
    /// 而 `None` 在各 adapter 里的语义是"连接已断"。结果 okx MDS 每 30s 重连
    /// 一次（连上 25s 发 ping，收到 pong 立即 break，再 5s 退避），
    /// 行情每半分钟断一个口子，而 Pod 一直是 Running、零重启、零 ERROR。
    #[test]
    fn pong_is_not_treated_as_disconnect() {
        assert_eq!(parse_text_frame("pong"), Value::Null);
    }

    #[test]
    fn business_json_is_parsed() {
        let v = parse_text_frame(r#"{"arg":{"channel":"tickers"},"data":[{"last":"1"}]}"#);
        assert_eq!(v["arg"]["channel"], "tickers");
    }

    #[test]
    fn malformed_text_is_ignored_not_fatal() {
        // 任何非 JSON 文本都只该被忽略，而不是把连接判死
        for s in ["", "ping", "not json at all", "{broken"] {
            assert_eq!(parse_text_frame(s), Value::Null, "input {s:?}");
        }
    }
}

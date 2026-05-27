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
    pub async fn recv(&mut self) -> Option<Value> {
        if let Some(ws) = &mut self.ws {
            match ws.next().await {
                Some(Ok(Message::Text(text))) => {
                    serde_json::from_str(&text).ok()
                }
                Some(Ok(Message::Binary(data))) => {
                    // Try zlib decompress
                    use flate2::read::DeflateDecoder;
                    use std::io::Read;
                    let mut decoder = DeflateDecoder::new(&data[..]);
                    let mut decompressed = String::new();
                    if decoder.read_to_string(&mut decompressed).is_ok() {
                        serde_json::from_str(&decompressed).ok()
                    } else {
                        // Try raw JSON
                        serde_json::from_slice(&data).ok()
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

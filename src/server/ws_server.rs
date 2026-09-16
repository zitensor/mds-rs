use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use axum::{
    extract::{
        ws::{Message, WebSocket},
        Query, State, WebSocketUpgrade,
    },
    response::Response,
    routing::get,
    Router,
};
use dashmap::DashMap;
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use tokio::sync::mpsc;
use tracing::{debug, info, warn};

use crate::metrics::ServiceMetrics;

#[derive(Debug, Clone)]
pub struct ClientMessage {
    pub connection_id: String,
    pub data: String,
}

type MessageCallback = mpsc::UnboundedSender<ClientMessage>;
type ConnectionCloseCallback = mpsc::UnboundedSender<String>;

#[derive(Clone)]
pub struct WsServer {
    inner: Arc<WsServerInner>,
}

struct WsServerInner {
    connections: DashMap<String, mpsc::UnboundedSender<Message>>,
    connection_counter: AtomicU64,
    message_tx: MessageCallback,
    close_tx: ConnectionCloseCallback,
    metrics: Arc<ServiceMetrics>,
}

#[derive(Deserialize)]
struct WsQuery {
    session: Option<String>,
}

impl WsServer {
    pub fn new(
        message_tx: mpsc::UnboundedSender<ClientMessage>,
        close_tx: mpsc::UnboundedSender<String>,
    ) -> Self {
        Self::new_with_metrics(message_tx, close_tx, Arc::new(ServiceMetrics::default()))
    }

    pub fn new_with_metrics(
        message_tx: mpsc::UnboundedSender<ClientMessage>,
        close_tx: mpsc::UnboundedSender<String>,
        metrics: Arc<ServiceMetrics>,
    ) -> Self {
        Self {
            inner: Arc::new(WsServerInner {
                connections: DashMap::new(),
                connection_counter: AtomicU64::new(1),
                message_tx,
                close_tx,
                metrics,
            }),
        }
    }

    pub fn router(&self) -> Router {
        Router::new()
            .route("/", get(ws_handler))
            .route("/healthz", get(healthz_handler))
            .route("/status", get(status_handler))
            .with_state(self.clone())
    }

    pub async fn send_message_to_client(
        &self,
        connection_id: &str,
        message: serde_json::Value,
    ) -> bool {
        if let Some(tx) = self.inner.connections.get(connection_id) {
            let msg = Message::Text(message.to_string());
            if tx.send(msg).is_err() {
                warn!("Failed to send to client {}", connection_id);
                self.close_connection(connection_id).await;
                return false;
            }
            true
        } else {
            debug!("No connection {} when sending", connection_id);
            false
        }
    }

    pub async fn send_message_to_all(&self, message: serde_json::Value) {
        let msg_str = message.to_string();
        let conn_ids: Vec<String> = self.inner.connections.iter().map(|e| e.key().clone()).collect();
        for conn_id in conn_ids {
            if let Some(tx) = self.inner.connections.get(&conn_id) {
                let msg = Message::Text(msg_str.clone());
                if tx.send(msg).is_err() {
                    warn!("Broadcast failed to client {}", conn_id);
                }
            }
        }
    }

    async fn close_connection(&self, connection_id: &str) {
        if self.inner.connections.remove(connection_id).is_some() {
            let _ = self.inner.close_tx.send(connection_id.to_string());
        }
    }

    pub fn connection_count(&self) -> usize {
        self.inner.connections.len()
    }
}

async fn healthz_handler() -> &'static str {
    "OK"
}

async fn status_handler(State(server): State<WsServer>) -> axum::Json<crate::metrics::StatusSnapshot> {
    axum::Json(server.inner.metrics.snapshot(server.connection_count()))
}

async fn ws_handler(
    ws: WebSocketUpgrade,
    Query(query): Query<WsQuery>,
    State(server): State<WsServer>,
) -> Response {
    ws.on_upgrade(move |socket| handle_socket(socket, query, server))
}

async fn handle_socket(socket: WebSocket, query: WsQuery, server: WsServer) {
    let connection_id = if let Some(session) = query.session {
        info!("Client reconnecting with session: {}", session);
        session
    } else {
        let id = server
            .inner
            .connection_counter
            .fetch_add(1, Ordering::Relaxed);
        let cid = id.to_string();
        info!("New client connected, connection_id: {}", cid);
        cid
    };

    let (mut ws_sink, mut ws_stream) = socket.split();
    let (tx, mut rx) = mpsc::unbounded_channel::<Message>();

    server.inner.connections.insert(connection_id.clone(), tx);

    // Outbound task: forward messages from channel to websocket
    let conn_id_out = connection_id.clone();
    let send_task = tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            if ws_sink.send(msg).await.is_err() {
                debug!("WebSocket send error for {}", conn_id_out);
                break;
            }
        }
    });

    // Inbound task: read from websocket
    let server_clone = server.clone();
    let conn_id_in = connection_id.clone();
    loop {
        match ws_stream.next().await {
            Some(Ok(Message::Text(text))) => {
                debug!("Received from {}: {}", conn_id_in, text);
                let _ = server_clone.inner.message_tx.send(ClientMessage {
                    connection_id: conn_id_in.clone(),
                    data: text,
                });
            }
            Some(Ok(Message::Close(_))) => {
                info!("Client {} sent close", conn_id_in);
                break;
            }
            Some(Ok(_)) => {}
            Some(Err(e)) => {
                warn!("WebSocket error from {}: {}", conn_id_in, e);
                break;
            }
            None => break,
        }
    }

    send_task.abort();
    server.close_connection(&connection_id).await;
    info!("Connection closed: {}", connection_id);
}

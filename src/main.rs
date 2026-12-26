#![allow(dead_code)]

mod config;
mod exchange;
mod orderbook;
mod metrics;
mod protocol;
mod server;
mod subscription;
mod ticker_aggregator;

use std::sync::Arc;

use clap::Parser;
use tokio::sync::mpsc;
use tracing::{error, info};
use tracing_subscriber::{fmt, prelude::*, EnvFilter};

use crate::config::{env_flag, SUPPORTED_EXCHANGES};
use crate::exchange::ExchangeContext;
use crate::server::ws_server::ClientMessage;
use crate::server::WsServer;
use crate::metrics::ServiceMetrics;
use crate::subscription::SubscriptionManager;
use crate::ticker_aggregator::{create_ticker_channel, TickerAggregator};

/// 内部标记：symbol 已在订阅中，只需给新订阅者补推一次当前全量深度。
/// 用前缀复用现有的 new_symbol 通道，避免为此单独加一条链路。
/// 前缀含空格，不可能与真实 symbol 冲突。
const RESEND_DEPTH_PREFIX: &str = "@resend depth@";

#[derive(Parser, Debug)]
#[command(name = "mds-rs", about = "Market Data Service (Rust)")]
struct Args {
    /// Exchange: binance, okx, okex, bybit, kucoin, bit
    #[arg(short = 'e', long)]
    exchange: Option<String>,

    /// Listen port
    #[arg(short = 'p', long)]
    port: Option<u16>,

    /// Product type: spot, swap, linear, inverse, fut, futures
    #[arg(short = 't', long = "product_type", alias = "pt")]
    product_type: Option<String>,

    /// Initial symbols (comma-separated)
    #[arg(short = 's', long, default_value = "")]
    symbols: String,

    /// Log file path
    #[arg(short = 'l', long, default_value = "logs/mds.log")]
    log: String,

    /// Simulated (testnet) mode
    #[arg(long = "sim", alias = "simulated", default_value_t = false)]
    simulated: bool,

    /// IP index for outbound connections
    #[arg(long = "ip_index", alias = "ii", default_value = "0")]
    ip_index: String,

    /// Nacos config data ID
    #[arg(long = "config_nacos", alias = "ncs", default_value = "")]
    config_nacos: String,

    /// Nacos server address
    #[arg(long, default_value = "http://127.0.0.1:8848")]
    nacos_addr: String,
}

#[tokio::main]
async fn main() {
    let args = Args::parse();

    // Setup logging
    setup_logging(&args.log);

    // Resolve config (Nacos overrides CLI)
    let (exchange, port, product_type, symbols, simulated) = resolve_config(&args).await;

    let exchange_upper = exchange.to_uppercase();
    if !SUPPORTED_EXCHANGES.contains(&exchange_upper.as_str()) {
        error!("Unsupported exchange: {}. Supported: {:?}", exchange, SUPPORTED_EXCHANGES);
        std::process::exit(1);
    }

    info!("==================================================");
    info!("Market Data Service (Rust) starting");
    info!("Exchange: {}", exchange_upper);
    info!("Product: {}", product_type);
    info!("Port: {}", port);
    info!("Simulated: {}", simulated);
    info!("==================================================");

    // Create channels
    let (msg_tx, mut msg_rx) = mpsc::unbounded_channel::<ClientMessage>();
    let (close_tx, mut close_rx) = mpsc::unbounded_channel::<String>();
    let (ticker_tx, ticker_rx) = create_ticker_channel();
    let (new_symbol_tx, new_symbol_rx) = mpsc::unbounded_channel::<String>();

    // Create WS server
    let metrics = Arc::new(ServiceMetrics::default());
    let ws_server = WsServer::new_with_metrics(msg_tx, close_tx, metrics.clone());
    let sub_mgr = SubscriptionManager::new(ws_server.clone());

    // Start ticker aggregator
    let agg = TickerAggregator::new(ticker_rx, sub_mgr.clone(), metrics.clone());
    tokio::spawn(async move { agg.run().await });

    // Create exchange context
    let ctx = ExchangeContext {
        sub_mgr: sub_mgr.clone(),
        ticker_tx,
        product: product_type.clone(),
        simulated,
        metrics,
    };

    // Start exchange service
    start_exchange_service(&exchange_upper, ctx, &symbols, new_symbol_rx).await;

    // Handle connection close events
    let sub_mgr_close = sub_mgr.clone();
    tokio::spawn(async move {
        while let Some(conn_id) = close_rx.recv().await {
            sub_mgr_close.connection_close(&conn_id).await;
        }
    });

    // Handle client messages (subscription requests)
    let sub_mgr_msg = sub_mgr.clone();
    tokio::spawn(async move {
        while let Some(client_msg) = msg_rx.recv().await {
            handle_client_message(&sub_mgr_msg, &client_msg, &new_symbol_tx).await;
        }
    });

    // Start HTTP/WS server
    let app = ws_server.router();
    let addr = format!("0.0.0.0:{}", port);
    info!("WebSocket server listening on ws://{}", addr);

    let listener = tokio::net::TcpListener::bind(&addr).await.unwrap();
    // [mds-test] MDS_TCP_NODELAY=1：对客户端连接关闭 Nagle，小报文不再等对端 ACK。不设置时行为不变。
    if env_flag("MDS_TCP_NODELAY") {
        info!("MDS_TCP_NODELAY is set: TCP_NODELAY enabled on client connections");
        axum::serve(listener, app).tcp_nodelay(true).await.unwrap();
    } else {
        axum::serve(listener, app).await.unwrap();
    }
}

async fn handle_client_message(
    sub_mgr: &SubscriptionManager,
    msg: &ClientMessage,
    new_symbol_tx: &mpsc::UnboundedSender<String>,
) {
    let data: serde_json::Value = match serde_json::from_str(&msg.data) {
        Ok(v) => v,
        Err(e) => {
            error!("Invalid JSON from {}: {}", msg.connection_id, e);
            return;
        }
    };

    info!("Client request from {}: {:?}", msg.connection_id, data);

    let request: protocol::ClientSubscribeRequest = match serde_json::from_value(data) {
        Ok(r) => r,
        Err(e) => {
            error!("Failed to parse subscription from {}: {}", msg.connection_id, e);
            return;
        }
    };

    let normalized = request.normalize();
    let symbol = normalized.symbol.clone();
    let wants_book = normalized.order_book;
    let is_first = sub_mgr.apply_for_resource(&msg.connection_id, normalized).await;

    if is_first {
        info!("First subscriber for {}, subscribing on exchange", symbol);
        let _ = new_symbol_tx.send(symbol);
    } else if wants_book {
        // symbol 已在订阅中，交易所侧不会再推快照。
        // 对齐 binanceDataWSS.py:479-485：立即把当前全量深度推给新订阅者，
        // 否则它只能收到 DIFF，永远拿不到基准盘口。
        info!("Existing symbol {}, resending current depth to new subscriber", symbol);
        let _ = new_symbol_tx.send(format!("{}{}", RESEND_DEPTH_PREFIX, symbol));
    }
}

async fn start_exchange_service(
    exchange: &str,
    ctx: ExchangeContext,
    symbols: &str,
    mut new_symbol_rx: mpsc::UnboundedReceiver<String>,
) {
    let symbol_list: Vec<String> = if symbols.is_empty() {
        vec![]
    } else {
        symbols.split(',').map(|s| s.trim().to_uppercase()).collect()
    };

    match exchange {
        "BINANCE" => {
            let svc = Arc::new(exchange::binance::BinanceDataService::new(ctx));
            if !symbol_list.is_empty() {
                svc.subscribe_symbols(symbol_list).await;
            }
            let svc_clone = svc.clone();
            tokio::spawn(async move {
                while let Some(sym) = new_symbol_rx.recv().await {
                    match sym.strip_prefix(RESEND_DEPTH_PREFIX) {
                        // 已订阅 symbol 的新订阅者：补推一次当前全量深度
                        Some(existing) => svc_clone.resend_depth(existing).await,
                        None => svc_clone.subscribe_symbols(vec![sym]).await,
                    }
                }
            });
            svc.start().await;
        }
        "OKEX" | "OKX" => {
            let svc = Arc::new(exchange::okx::OkxDataService::new(ctx));
            if !symbol_list.is_empty() {
                svc.subscribe_symbols(symbol_list).await;
            }
            let svc_clone = svc.clone();
            tokio::spawn(async move {
                while let Some(sym) = new_symbol_rx.recv().await {
                    // 其他交易所暂未实现补推深度，跳过该标记避免订阅到伪 symbol
                    if sym.starts_with(RESEND_DEPTH_PREFIX) {
                        continue;
                    }
                    svc_clone.subscribe_symbols(vec![sym]).await;
                }
            });
            svc.start().await;
        }
        "BYBIT" => {
            let svc = Arc::new(exchange::bybit::BybitDataService::new(ctx));
            if !symbol_list.is_empty() {
                svc.subscribe_symbols(symbol_list).await;
            }
            let svc_clone = svc.clone();
            tokio::spawn(async move {
                while let Some(sym) = new_symbol_rx.recv().await {
                    // 其他交易所暂未实现补推深度，跳过该标记避免订阅到伪 symbol
                    if sym.starts_with(RESEND_DEPTH_PREFIX) {
                        continue;
                    }
                    svc_clone.subscribe_symbols(vec![sym]).await;
                }
            });
            svc.start().await;
        }
        "KUCOIN" => {
            let svc = Arc::new(exchange::kucoin::KucoinDataService::new(ctx));
            if !symbol_list.is_empty() {
                svc.subscribe_symbols(symbol_list).await;
            }
            let svc_clone = svc.clone();
            tokio::spawn(async move {
                while let Some(sym) = new_symbol_rx.recv().await {
                    // 其他交易所暂未实现补推深度，跳过该标记避免订阅到伪 symbol
                    if sym.starts_with(RESEND_DEPTH_PREFIX) {
                        continue;
                    }
                    svc_clone.subscribe_symbols(vec![sym]).await;
                }
            });
            svc.start().await;
        }
        "BIT" => {
            let svc = Arc::new(exchange::bit::BitDataService::new(ctx));
            if !symbol_list.is_empty() {
                svc.subscribe_symbols(symbol_list).await;
            }
            let svc_clone = svc.clone();
            tokio::spawn(async move {
                while let Some(sym) = new_symbol_rx.recv().await {
                    // 其他交易所暂未实现补推深度，跳过该标记避免订阅到伪 symbol
                    if sym.starts_with(RESEND_DEPTH_PREFIX) {
                        continue;
                    }
                    svc_clone.subscribe_symbols(vec![sym]).await;
                }
            });
            svc.start().await;
        }
        _ => {
            error!("Unknown exchange: {}", exchange);
            std::process::exit(1);
        }
    }
}

async fn resolve_config(args: &Args) -> (String, u16, String, String, bool) {
    let mut exchange = args.exchange.clone().unwrap_or_default();
    let mut port = args.port.unwrap_or(0);
    let mut product_type = args.product_type.clone().unwrap_or("spot".to_string());
    let mut symbols = args.symbols.clone();
    let mut simulated = args.simulated;

    if !args.config_nacos.is_empty() {
        info!("Fetching config from Nacos: {}", args.config_nacos);
        if let Some(cfg) = config::fetch_nacos_config(&args.config_nacos, &args.nacos_addr).await {
            if let Some(v) = cfg.get("exchange").and_then(|v| v.as_str()) {
                exchange = v.to_string();
            }
            if let Some(v) = cfg.get("port").and_then(|v| v.as_u64()) {
                port = v as u16;
            }
            if let Some(v) = cfg.get("product_type").and_then(|v| v.as_str()) {
                product_type = v.to_string();
            }
            if let Some(v) = cfg.get("symbols").and_then(|v| v.as_str()) {
                symbols = v.to_string();
            }
            if let Some(v) = cfg.get("simulated").and_then(|v| v.as_bool()) {
                simulated = v;
            }
            info!("Nacos config applied: exchange={}, port={}, product={}", exchange, port, product_type);
        } else {
            error!("Failed to get Nacos config: {}", args.config_nacos);
            std::process::exit(1);
        }
    }

    if exchange.is_empty() {
        error!("-e/--exchange is required");
        std::process::exit(1);
    }
    if port == 0 {
        error!("-p/--port is required");
        std::process::exit(1);
    }

    (exchange, port, product_type, symbols, simulated)
}

fn setup_logging(log_file: &str) {
    let env_filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info"));

    let log_dir = std::path::Path::new(log_file).parent().unwrap_or(std::path::Path::new("logs"));
    std::fs::create_dir_all(log_dir).ok();

    let file_appender = tracing_appender::rolling::daily(
        log_dir,
        std::path::Path::new(log_file).file_name().unwrap_or_default(),
    );
    let (non_blocking, _guard) = tracing_appender::non_blocking(file_appender);

    // Leak the guard so it lives for the entire program
    Box::leak(Box::new(_guard));

    tracing_subscriber::registry()
        .with(env_filter)
        .with(fmt::layer().with_writer(std::io::stdout))
        .with(fmt::layer().with_writer(non_blocking).with_ansi(false))
        .init();
}

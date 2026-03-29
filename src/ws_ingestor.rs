use anyhow::{Result, anyhow};
use crossbeam_channel::Sender;
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::Value;
/// ws_ingestor.rs — Bybit V5 WebSocket ingestion.
///
/// Spawns one tokio task per topic stream. Each task deserialises raw frames
/// and sends typed events on a crossbeam channel to the calculation loop.
/// The ingestion loop NEVER blocks on computation.
use std::sync::Arc;
use tokio::time::{Duration, interval};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::{debug, info, warn};

use crate::types::{
    BookLevel, Liquidation, Orderbook, RawLiquidation, RawOrderbook, RawTrade, Timestamp, Trade,
};

// ─── Bybit V5 endpoints ───────────────────────────────────────────────────────

const BYBIT_WS_PUBLIC: &str = "wss://stream.bybit.com/v5/public/linear";

// ─── Inbound event enum ───────────────────────────────────────────────────────

#[derive(Debug, Clone)]
pub enum MarketEvent {
    Trade(Trade),
    Book(Orderbook),
    Liquidation(Liquidation),
}

// ─── Bybit envelope ───────────────────────────────────────────────────────────

#[derive(Debug, Deserialize)]
struct Envelope {
    topic: Option<String>,
    #[serde(rename = "type")]
    kind: Option<String>,
    ts: Option<Timestamp>,
    data: Option<Value>,
}

// ─── WsIngestor ───────────────────────────────────────────────────────────────

pub struct WsIngestor {
    pub tx: Sender<MarketEvent>,
}

impl WsIngestor {
    pub fn new(tx: Sender<MarketEvent>) -> Self {
        Self { tx }
    }

    /// Spawn the ingestor.  Runs forever; reconnects on disconnect.
    pub fn spawn(self: Arc<Self>) {
        let tx = self.tx.clone();

        tokio::spawn(async move {
            loop {
                match run_ws_loop(tx.clone()).await {
                    Ok(_) => info!("WS loop exited cleanly, reconnecting…"),
                    Err(e) => warn!("WS error: {e}, reconnecting in 1s…"),
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        });
    }
}

async fn run_ws_loop(tx: Sender<MarketEvent>) -> Result<()> {
    info!("Connecting to {}", BYBIT_WS_PUBLIC);
    let (ws_stream, _) = connect_async(BYBIT_WS_PUBLIC)
        .await
        .map_err(|e| anyhow!("WS connect failed: {e}"))?;
    info!("WebSocket connected");

    let (mut sink, mut stream) = ws_stream.split();

    // Subscribe to all three topics
    let subscribe_msg = serde_json::json!({
        "op": "subscribe",
        "args": [
            "publicTrade.BTCUSDT",
            "orderbook.50.BTCUSDT",
            "allLiquidation.BTCUSDT",
        ]
    });
    sink.send(Message::Text(subscribe_msg.to_string())).await?;
    info!("Subscribed to publicTrade, orderbook.50, allLiquidation");

    // Heartbeat — Bybit requires ping every 20 s
    let mut ping_interval = interval(Duration::from_secs(20));

    // L2 book state (we keep a local copy and apply deltas)
    let mut book_state = LocalBook::default();

    loop {
        tokio::select! {
            msg = stream.next() => {
                match msg {
                    Some(Ok(Message::Text(text))) => {
                        if let Err(e) = process_message(&text, &tx, &mut book_state) {
                            debug!("parse error: {e}  raw={}", &text[..text.len().min(120)]);
                        }
                    }
                    Some(Ok(Message::Ping(d))) => {
                        sink.send(Message::Pong(d)).await.ok();
                    }
                    Some(Err(e)) => return Err(anyhow!("WS stream error: {e}")),
                    None         => return Err(anyhow!("WS stream closed")),
                    _            => {}
                }
            }
            _ = ping_interval.tick() => {
                let ping = serde_json::json!({"op":"ping"});
                sink.send(Message::Text(ping.to_string())).await?;
            }
        }
    }
}

// ─── Frame routing ────────────────────────────────────────────────────────────

fn process_message(text: &str, tx: &Sender<MarketEvent>, book_state: &mut LocalBook) -> Result<()> {
    let env: Envelope = serde_json::from_str(text)?;

    let topic = match &env.topic {
        Some(t) => t.as_str(),
        None => return Ok(()), // pong, subscription ack etc.
    };
    let data = match env.data {
        Some(d) => d,
        None => return Ok(()),
    };
    let ts = env.ts.unwrap_or(0);

    if topic.starts_with("publicTrade") {
        // data is an array of trade objects
        let trades: Vec<RawTrade> = serde_json::from_value(data)?;
        for raw in trades {
            tx.try_send(MarketEvent::Trade(Trade::from(raw))).ok();
        }
    } else if topic.starts_with("orderbook") {
        let raw: RawOrderbook = serde_json::from_value(data)?;
        let is_snapshot = env.kind.as_deref() == Some("snapshot");
        let book = book_state.apply(raw, ts, is_snapshot);
        tx.try_send(MarketEvent::Book(book)).ok();
    } else if topic.starts_with("allLiquidation") {
        // data is a single liquidation object
        let raw: RawLiquidation = serde_json::from_value(data)?;
        tx.try_send(MarketEvent::Liquidation(Liquidation::from(raw)))
            .ok();
    }

    Ok(())
}

// ─── Local L2 book (incremental snapshot + delta, no external crates) ────────
//
// Prices are stored as integer keys (price × 10) so BTreeMap gives us
// sorted iteration without ordered_float.  Bid side uses negated keys
// so the natural ascending iterator gives us descending price order.

#[derive(Default)]
struct LocalBook {
    // negated price_tick → qty  (iterates highest-bid-first)
    bids: std::collections::BTreeMap<i64, f64>,
    // price_tick → qty  (iterates lowest-ask-first)
    asks: std::collections::BTreeMap<i64, f64>,
}

impl LocalBook {
    fn apply(&mut self, raw: RawOrderbook, ts: Timestamp, is_snapshot: bool) -> Orderbook {
        if is_snapshot {
            self.bids.clear();
            self.asks.clear();
        }

        for entry in &raw.bids {
            let price = entry[0].parse::<f64>().unwrap_or(0.0);
            let qty = entry[1].parse::<f64>().unwrap_or(0.0);
            // negate price key so BTreeMap iterates descending
            let key = -(price * 10.0) as i64;
            if qty == 0.0 {
                self.bids.remove(&key);
            } else {
                self.bids.insert(key, qty);
            }
        }

        for entry in &raw.asks {
            let price = entry[0].parse::<f64>().unwrap_or(0.0);
            let qty = entry[1].parse::<f64>().unwrap_or(0.0);
            let key = (price * 10.0) as i64;
            if qty == 0.0 {
                self.asks.remove(&key);
            } else {
                self.asks.insert(key, qty);
            }
        }

        // Build typed snapshot (first 20 levels each side)
        let bids: Vec<BookLevel> = self
            .bids
            .iter()
            .take(20)
            .map(|(k, v)| BookLevel {
                price: (-k) as f64 / 10.0,
                qty: *v,
            })
            .collect();

        let asks: Vec<BookLevel> = self
            .asks
            .iter()
            .take(20)
            .map(|(k, v)| BookLevel {
                price: *k as f64 / 10.0,
                qty: *v,
            })
            .collect();

        Orderbook { ts, bids, asks }
    }
}

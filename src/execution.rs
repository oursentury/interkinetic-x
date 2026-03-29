use crate::physics::TICK_SIZE;
use crate::types::{OrderSide, Orderbook, Price, Qty, Signal};
/// execution.rs — Order placement & paper trading.
///
/// The executor receives Signal events from the state machine and either:
///   a) Simulates fill in paper-trade mode, or
///   b) Hits the Bybit REST API (v5/order/create) in live mode.
///
/// PostOnly (Maker) rule is enforced here.
use anyhow::Result;
use std::time::{SystemTime, UNIX_EPOCH};
use tracing::{error, info, warn};

// ─── Configuration ────────────────────────────────────────────────────────────

#[derive(Clone)]
pub struct ExecutionConfig {
    pub paper_mode: bool,
    pub api_key: String,
    pub api_secret: String,
    pub base_url: String,
    pub symbol: String,
    pub order_qty: Qty,   // fixed BTC qty per trade
    pub post_offset: f64, // ticks inside spread for PostOnly
    pub fill_timeout_ms: u64,
}

impl Default for ExecutionConfig {
    fn default() -> Self {
        Self {
            paper_mode: true,
            api_key: String::new(),
            api_secret: String::new(),
            base_url: "https://api-testnet.bybit.com".into(),
            symbol: "BTCUSDT".into(),
            order_qty: 0.001,
            post_offset: 1.0,
            fill_timeout_ms: 500,
        }
    }
}

// ─── Fill receipt ─────────────────────────────────────────────────────────────

#[derive(Debug, Clone)]
pub struct FillReceipt {
    pub order_id: String,
    pub fill_price: Price,
    pub qty: Qty,
    pub ts_ms: u64,
}

// ─── Trade log entry ──────────────────────────────────────────────────────────

#[derive(Debug, Clone)]
pub struct TradeRecord {
    pub id: String,
    pub side: OrderSide,
    pub entry_price: Price,
    pub exit_price: Option<Price>,
    pub qty: Qty,
    pub pnl_usdt: Option<f64>,
    pub trigger: String,
    pub entered_at: u64,
    pub exited_at: Option<u64>,
}

// ─── PaperBook ────────────────────────────────────────────────────────────────

/// Tracks open paper position.
pub struct PaperBook {
    pub position: Option<OpenPosition>,
    pub trades: Vec<TradeRecord>,
    pub realized_pnl: f64,
    pub trade_count: u64,
}

#[derive(Debug, Clone)]
pub struct OpenPosition {
    pub side: OrderSide,
    pub entry_price: Price,
    pub qty: Qty,
    pub trade_id: String,
    pub trigger: String,
    pub entered_at: u64,
}

impl PaperBook {
    pub fn new() -> Self {
        Self {
            position: None,
            trades: Vec::new(),
            realized_pnl: 0.0,
            trade_count: 0,
        }
    }

    pub fn open(
        &mut self,
        side: OrderSide,
        price: Price,
        qty: Qty,
        trigger: &str,
        now_ms: u64,
    ) -> FillReceipt {
        let id = format!("paper-{}", now_ms);
        self.position = Some(OpenPosition {
            side: side.clone(),
            entry_price: price,
            qty,
            trade_id: id.clone(),
            trigger: trigger.to_string(),
            entered_at: now_ms,
        });
        info!(
            "[PAPER] OPEN {:?} {:.4} BTC @ {:.1}  trigger={}",
            side, qty, price, trigger
        );
        FillReceipt {
            order_id: id,
            fill_price: price,
            qty,
            ts_ms: now_ms,
        }
    }

    pub fn close(&mut self, exit_price: Price, now_ms: u64) {
        if let Some(pos) = self.position.take() {
            let pnl = match pos.side {
                OrderSide::Buy => (exit_price - pos.entry_price) * pos.qty,
                OrderSide::Sell => (pos.entry_price - exit_price) * pos.qty,
            };
            // Subtract fees: maker 0.01% per side
            let fees = pos.entry_price * pos.qty * 0.0002;
            let net_pnl = pnl - fees;
            self.realized_pnl += net_pnl;
            self.trade_count += 1;

            let emoji = if net_pnl >= 0.0 { "✅" } else { "❌" };
            info!(
                "[PAPER] CLOSE {:?} @ {:.1}  pnl={:+.4} USDT (net) {}",
                pos.side, exit_price, net_pnl, emoji
            );
            info!(
                "[PAPER] Cumulative PnL: {:+.4} USDT  trades={}",
                self.realized_pnl, self.trade_count
            );

            self.trades.push(TradeRecord {
                id: pos.trade_id,
                side: pos.side,
                entry_price: pos.entry_price,
                exit_price: Some(exit_price),
                qty: pos.qty,
                pnl_usdt: Some(net_pnl),
                trigger: pos.trigger,
                entered_at: pos.entered_at,
                exited_at: Some(now_ms),
            });
        }
    }

    pub fn has_position(&self) -> bool {
        self.position.is_some()
    }
}

// ─── Execution layer ─────────────────────────────────────────────────────────

pub struct Executor {
    pub config: ExecutionConfig,
    pub paper_book: PaperBook,
    pub http: reqwest::Client,
}

impl Executor {
    pub fn new(config: ExecutionConfig) -> Self {
        Self {
            config,
            paper_book: PaperBook::new(),
            http: reqwest::Client::new(),
        }
    }

    /// Compute the actual limit price from the live book and signal side.
    /// PostOnly rule: place 1 tick inside the spread.
    pub fn compute_limit_price(&self, side: &OrderSide, book: &Orderbook) -> Option<Price> {
        let offset = self.config.post_offset * TICK_SIZE;
        match side {
            // Buy: post at best_bid + offset (passive, maker)
            OrderSide::Buy => book.best_bid().map(|b| round_tick(b + offset, TICK_SIZE)),
            // Sell: post at best_ask - offset (passive, maker)
            OrderSide::Sell => book.best_ask().map(|a| round_tick(a - offset, TICK_SIZE)),
        }
    }

    /// Place a new order (paper or live).
    pub async fn place_order(
        &mut self,
        sig: &Signal,
        book: &Orderbook,
        now_ms: u64,
    ) -> Result<FillReceipt> {
        let price = self
            .compute_limit_price(&sig.side, book)
            .unwrap_or(sig.limit_price);

        if self.config.paper_mode {
            // In paper mode: assume instant fill at the computed price.
            let receipt = self.paper_book.open(
                sig.side.clone(),
                price,
                self.config.order_qty,
                &format!("{:?}", sig.kind),
                now_ms,
            );
            let mut receipt = receipt;
            receipt.order_id = sig.order_id.clone();
            return Ok(receipt);
        }

        // ── Live mode ──────────────────────────────────────────────────────
        self.place_live_order(
            &sig.side,
            price,
            self.config.order_qty,
            Some(&sig.order_id.as_str()),
            now_ms,
        )
        .await
    }

    /// Close the open position.
    pub async fn close_position(&mut self, book: &Orderbook, now_ms: u64) -> Result<()> {
        if self.config.paper_mode {
            let exit_price = book.mid().unwrap_or(0.0);
            self.paper_book.close(exit_price, now_ms);
            return Ok(());
        }

        // Live: place reduce-only market order
        if let Some(pos) = &self.paper_book.position {
            let close_side = pos.side.opposite();
            let mid = book.mid().unwrap_or(0.0);
            self.place_live_order(&close_side, mid, pos.qty, None, now_ms)
                .await?;
        }
        Ok(())
    }

    // ─── Live REST ────────────────────────────────────────────────────────

    async fn place_live_order(
        &self,
        side: &OrderSide,
        price: Price,
        qty: Qty,
        order_link_id: Option<&str>,
        now_ms: u64,
    ) -> Result<FillReceipt> {
        let timestamp = now_ms.to_string();
        let recv_window = "5000";

        let body = serde_json::json!({
            "category":    "linear",
            "symbol":      self.config.symbol,
            "side":        side.as_str(),
            "orderType":   "Limit",
            "qty":         format!("{:.3}", qty),
            "price":       format!("{:.1}", price),
            "timeInForce": "PostOnly",
            "orderLinkId": order_link_id,
        });

        let body_str = body.to_string();
        let sign_payload = format!(
            "{}{}{}{}",
            timestamp, self.config.api_key, recv_window, &body_str
        );

        use hmac::{Hmac, Mac};
        use sha2::Sha256;
        type HmacSha256 = Hmac<Sha256>;
        let mut mac = HmacSha256::new_from_slice(self.config.api_secret.as_bytes())?;
        mac.update(sign_payload.as_bytes());
        let signature = hex::encode(mac.finalize().into_bytes());

        let resp = self
            .http
            .post(format!("{}/v5/order/create", self.config.base_url))
            .header("X-BAPI-API-KEY", &self.config.api_key)
            .header("X-BAPI-SIGN", &signature)
            .header("X-BAPI-TIMESTAMP", &timestamp)
            .header("X-BAPI-RECV-WINDOW", recv_window)
            .header("Content-Type", "application/json")
            .body(body_str)
            .send()
            .await?;

        let json: serde_json::Value = resp.json().await?;
        let order_id = json["result"]["orderId"]
            .as_str()
            .unwrap_or("unknown")
            .to_string();

        info!(
            "[LIVE] Order placed id={} side={:?} price={:.1} qty={}",
            order_id, side, price, qty
        );

        Ok(FillReceipt {
            order_id,
            fill_price: price,
            qty,
            ts_ms: now_ms,
        })
    }

    pub async fn cancel_order(&self, order_id: &str, now_ms: u64) -> Result<()> {
        if self.config.paper_mode {
            info!("[PAPER] CANCEL order {}", order_id);
            return Ok(());
        }

        let timestamp = now_ms.to_string();
        let recv_window = "5000";
        let body = serde_json::json!({
            "category": "linear",
            "symbol":   self.config.symbol,
            "orderId":  order_id,
        });
        let body_str = body.to_string();
        let sign_payload = format!(
            "{}{}{}{}",
            timestamp, self.config.api_key, recv_window, &body_str
        );

        use hmac::{Hmac, Mac};
        use sha2::Sha256;
        type HmacSha256 = Hmac<Sha256>;
        let mut mac = HmacSha256::new_from_slice(self.config.api_secret.as_bytes())?;
        mac.update(sign_payload.as_bytes());
        let signature = hex::encode(mac.finalize().into_bytes());

        self.http
            .post(format!("{}/v5/order/cancel", self.config.base_url))
            .header("X-BAPI-API-KEY", &self.config.api_key)
            .header("X-BAPI-SIGN", &signature)
            .header("X-BAPI-TIMESTAMP", &timestamp)
            .header("X-BAPI-RECV-WINDOW", recv_window)
            .header("Content-Type", "application/json")
            .body(body_str)
            .send()
            .await?;

        info!("[LIVE] CANCEL order {}", order_id);
        Ok(())
    }
}

// ─── Helpers ──────────────────────────────────────────────────────────────────

pub fn round_tick(price: f64, tick: f64) -> f64 {
    (price / tick).round() * tick
}

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

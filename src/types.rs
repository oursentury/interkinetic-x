use serde::Deserialize;
/// types.rs — All domain types for the Kinetic-MFT engine.
/// Everything the state machine, physics engine, and execution layer share.
use std::collections::VecDeque;
use std::time::{Duration, Instant};

// ─── Timestamps & IDs ────────────────────────────────────────────────────────

pub type Price = f64; // USD price of BTC
pub type Qty = f64; // BTC quantity
pub type Timestamp = u64; // Unix ms

// ─── Raw WebSocket Messages ───────────────────────────────────────────────────

/// publicTrade.BTCUSDT tick
#[derive(Debug, Clone, Deserialize)]
pub struct RawTrade {
    #[serde(rename = "T")]
    pub ts: Timestamp,
    #[serde(rename = "p")]
    pub price: String,
    #[serde(rename = "v")]
    pub qty: String,
    #[serde(rename = "S")]
    pub side: String, // "Buy" | "Sell"
    #[serde(rename = "i")]
    pub id: String,
    #[serde(rename = "BT")]
    pub block_trade: bool,
}

impl RawTrade {
    pub fn price_f64(&self) -> f64 {
        self.price.parse().unwrap_or(0.0)
    }
    pub fn qty_f64(&self) -> f64 {
        self.qty.parse().unwrap_or(0.0)
    }
    pub fn is_buy(&self) -> bool {
        self.side == "Buy"
    }
}

/// orderbook.50ms.BTCUSDT snapshot / delta entry
#[derive(Debug, Clone, Deserialize)]
pub struct RawOrderbook {
    #[serde(rename = "b")]
    pub bids: Vec<[String; 2]>,
    #[serde(rename = "a")]
    pub asks: Vec<[String; 2]>,
}

/// allLiquidation.BTCUSDT
#[derive(Debug, Clone, Deserialize)]
pub struct RawLiquidation {
    #[serde(rename = "T")]
    pub ts: Timestamp,
    #[serde(rename = "s")]
    pub symbol: String,
    #[serde(rename = "S")]
    pub side: String,
    #[serde(rename = "v")]
    pub qty: String,
    #[serde(rename = "p")]
    pub price: String,
}

impl RawLiquidation {
    pub fn qty_f64(&self) -> f64 {
        self.qty.parse().unwrap_or(0.0)
    }
    pub fn price_f64(&self) -> f64 {
        self.price.parse().unwrap_or(0.0)
    }
}

// ─── Parsed / Normalised Events ───────────────────────────────────────────────

#[derive(Debug, Clone)]
pub struct Trade {
    pub ts: Timestamp,
    pub price: Price,
    pub qty: Qty,
    pub is_buy: bool,
    pub id: String,
}

impl From<RawTrade> for Trade {
    fn from(r: RawTrade) -> Self {
        Self {
            ts: r.ts,
            price: r.price_f64(),
            qty: r.qty_f64(),
            is_buy: r.is_buy(),
            id: r.id,
        }
    }
}

#[derive(Debug, Clone)]
pub struct BookLevel {
    pub price: Price,
    pub qty: Qty,
}

#[derive(Debug, Clone, Default)]
pub struct Orderbook {
    pub ts: Timestamp,
    pub bids: Vec<BookLevel>, // sorted desc
    pub asks: Vec<BookLevel>, // sorted asc
}

impl Orderbook {
    pub fn best_bid(&self) -> Option<Price> {
        self.bids.first().map(|l| l.price)
    }
    pub fn best_ask(&self) -> Option<Price> {
        self.asks.first().map(|l| l.price)
    }
    pub fn mid(&self) -> Option<Price> {
        match (self.best_bid(), self.best_ask()) {
            (Some(b), Some(a)) => Some((b + a) / 2.0),
            _ => None,
        }
    }

    /// Sum of qty within `tick_depth` price levels on bid or ask.
    pub fn maker_density(&self, tick_depth: usize, ask_side: bool) -> Qty {
        let levels = if ask_side { &self.asks } else { &self.bids };
        let sum: Qty = levels.iter().take(tick_depth).map(|l| l.qty).sum();
        // Normalise -0.0 → 0.0 (artefact of negated BTreeMap keys)
        if sum == 0.0 { 0.0 } else { sum }
    }
}

#[derive(Debug, Clone)]
pub struct Liquidation {
    pub ts: Timestamp,
    pub side: String,
    pub qty: Qty,
    pub price: Price,
}

impl From<RawLiquidation> for Liquidation {
    fn from(r: RawLiquidation) -> Self {
        Self {
            ts: r.ts,
            side: r.side.clone(),
            qty: r.qty_f64(),
            price: r.price_f64(),
        }
    }
}

// ─── The Physics Struct ───────────────────────────────────────────────────────

/// The heart of the engine — all "kinetic" measurements at a moment in time.
#[derive(Debug, Clone, Default)]
pub struct Physics {
    /// BTC/s hitting the matching engine right now (100 ms window)
    pub taker_velocity: f64,

    /// Friction Ratio: total taker volume / delta price ticks.
    /// High F → absorption wall. Low F → vacuum.
    pub friction_ratio: f64,

    /// Sum of limit order qty within 10 ticks of best bid/ask.
    pub maker_density_bid: f64,
    pub maker_density_ask: f64,

    /// Peak taker_velocity recorded in the last 5 s window.
    pub velocity_peak: f64,

    /// Directional: net buy minus net sell BTC in the 100 ms window.
    pub delta: f64,

    /// Price at which the absorption "Wall" was identified.
    pub wall_price: Option<Price>,

    /// Side of the aggressor that created the wall. true = buy spike.
    pub wall_is_buy: bool,

    /// Live best bid/ask snapshotted from the orderbook.
    pub best_bid: Option<Price>,
    pub best_ask: Option<Price>,

    /// Most recent trade price.
    pub last_price: Price,

    /// Number of velocity observations seen — used to gate spike detection
    /// (sigma is unreliable until enough samples exist).
    pub vel_n: u64,

    /// Current taker_velocity expressed in standard deviations above mean.
    /// Positive = above average aggression. Used for spike detection.
    pub vel_sigma: f64,

    /// Vacuum analysis results: (vacuum_exists, target_price_beyond_vacuum)
    /// for the ask side (bullish vacuum) and bid side (bearish vacuum).
    pub vacuum_ask: (bool, Option<Price>),
    pub vacuum_bid: (bool, Option<Price>),

    pub computed_at: u64, // unix ms
}

// ─── State Machine ────────────────────────────────────────────────────────────

#[derive(Debug, Clone, PartialEq)]
pub enum EngineState {
    /// No active setup — watching the stream.
    Idle,

    /// V_t has spiked to >3σ and price is stalling against a Wall.
    Impact {
        wall_price: Price,
        spike_qty: Qty,
        is_buy: bool,
        entered_at: u64,
    },

    /// V_t has decayed to <50% of V_peak; Wall has NOT been broken.
    /// We are committed to entering on the opposite side.
    Decay {
        wall_price: Price,
        velocity_at_peak: f64,
        is_buy: bool, // direction of original spike
        entered_at: u64,
    },

    /// Order placed; waiting for fill or timeout.
    Execute {
        order_id: String,
        side: OrderSide,
        limit_price: Price,
        placed_at: u64,
        trigger: TriggerKind,
    },

    /// Position is open; watching F for exit.
    InPosition {
        side: OrderSide,
        entry_price: Price,
        qty: Qty,
        entered_at: u64,
        trigger: TriggerKind,
    },
}

impl EngineState {
    pub fn name(&self) -> &'static str {
        match self {
            EngineState::Idle => "IDLE",
            EngineState::Impact { .. } => "IMPACT",
            EngineState::Decay { .. } => "DECAY",
            EngineState::Execute { .. } => "EXECUTE",
            EngineState::InPosition { .. } => "IN_POSITION",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OrderSide {
    Buy,
    Sell,
}

impl OrderSide {
    pub fn as_str(&self) -> &'static str {
        match self {
            OrderSide::Buy => "Buy",
            OrderSide::Sell => "Sell",
        }
    }
    pub fn opposite(&self) -> Self {
        match self {
            OrderSide::Buy => OrderSide::Sell,
            OrderSide::Sell => OrderSide::Buy,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TriggerKind {
    AbsorptionReversion,
    LiquidationAftermath,
    VacuumTarget,
}

// ─── Rolling Buffers ─────────────────────────────────────────────────────────

/// A time-windowed ring buffer of trades.
pub struct TradeBuffer {
    pub window_ms: u64,
    pub buf: VecDeque<Trade>,
}

impl TradeBuffer {
    pub fn new(window_ms: u64) -> Self {
        Self {
            window_ms,
            buf: VecDeque::with_capacity(512),
        }
    }

    pub fn push(&mut self, t: Trade) {
        self.buf.push_back(t);
        self.evict();
    }

    fn evict(&mut self) {
        if let Some(newest) = self.buf.back().map(|t| t.ts) {
            let cutoff = newest.saturating_sub(self.window_ms);
            while self.buf.front().map_or(false, |t| t.ts < cutoff) {
                self.buf.pop_front();
            }
        }
    }

    pub fn total_buy_qty(&self) -> f64 {
        self.buf.iter().filter(|t| t.is_buy).map(|t| t.qty).sum()
    }
    pub fn total_sell_qty(&self) -> f64 {
        self.buf.iter().filter(|t| !t.is_buy).map(|t| t.qty).sum()
    }
    pub fn total_qty(&self) -> f64 {
        self.buf.iter().map(|t| t.qty).sum()
    }

    pub fn price_delta_ticks(&self, tick_size: f64) -> f64 {
        let first = self.buf.front().map(|t| t.price).unwrap_or(0.0);
        let last = self.buf.back().map(|t| t.price).unwrap_or(0.0);
        if tick_size <= 0.0 || first <= 0.0 {
            return 1.0;
        }
        ((last - first).abs() / tick_size).max(1.0)
    }
}

/// Lightweight liquidation buffer — tracks recent liquidations and their silence.
pub struct LiquidationBuffer {
    pub buf: VecDeque<Liquidation>,
    pub window_ms: u64,
    pub last_seen: Option<Instant>,
}

impl LiquidationBuffer {
    pub fn new() -> Self {
        Self {
            buf: VecDeque::with_capacity(64),
            window_ms: 5_000,
            last_seen: None,
        }
    }

    pub fn push(&mut self, l: Liquidation) {
        self.last_seen = Some(Instant::now());
        self.buf.push_back(l);
        let cutoff_ts = self
            .buf
            .back()
            .map(|x| x.ts)
            .unwrap_or(0)
            .saturating_sub(self.window_ms);
        while self.buf.front().map_or(false, |x| x.ts < cutoff_ts) {
            self.buf.pop_front();
        }
    }

    /// true if we have seen recent liquidations AND they've gone silent for >=200ms.
    pub fn is_exhausted(&self) -> bool {
        if self.buf.is_empty() {
            return false;
        }
        match self.last_seen {
            Some(t) => t.elapsed() >= Duration::from_millis(200),
            None => false,
        }
    }

    pub fn total_qty(&self) -> f64 {
        self.buf.iter().map(|l| l.qty).sum()
    }
}

// ─── Stats: online mean + variance (Welford) ─────────────────────────────────

#[derive(Debug, Default, Clone)]
pub struct WelfordStats {
    pub n: u64,
    pub mean: f64,
    pub m2: f64,
}

impl WelfordStats {
    pub fn update(&mut self, x: f64) {
        self.n += 1;
        let delta = x - self.mean;
        self.mean += delta / self.n as f64;
        let delta2 = x - self.mean;
        self.m2 += delta * delta2;
    }

    pub fn variance(&self) -> f64 {
        if self.n < 2 {
            0.0
        } else {
            self.m2 / (self.n - 1) as f64
        }
    }

    pub fn std_dev(&self) -> f64 {
        self.variance().sqrt()
    }

    /// Returns how many σ above mean `x` is.
    pub fn sigma_of(&self, x: f64) -> f64 {
        let s = self.std_dev();
        if s < 1e-9 {
            return 0.0;
        }
        (x - self.mean) / s
    }
}

// ─── Signals ─────────────────────────────────────────────────────────────────

#[derive(Debug, Clone)]
pub struct Signal {
    pub kind: TriggerKind,
    pub side: OrderSide,
    pub limit_price: Price,
    pub reason: String,
    pub order_id: String,
    pub ts: u64,
}

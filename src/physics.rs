use crate::types::{Orderbook, Physics, Price, Qty, TradeBuffer, WelfordStats};
/// physics.rs — The "Kinetic" computation layer.
///
/// Takes raw trade / book buffers and produces a Physics snapshot every tick.
/// No I/O here — pure deterministic maths.
use std::collections::VecDeque;

// ─── Constants ────────────────────────────────────────────────────────────────

/// BTC-USDT perp tick size
pub const TICK_SIZE: f64 = 0.1;

/// How many ticks from best bid/ask to measure Maker Density
const DENSITY_TICK_DEPTH: usize = 10;

/// How many ticks define a "vacuum"
const VACUUM_TICK_DEPTH: usize = 20;

/// Velocity window: 100 ms
const VELOCITY_WINDOW_MS: u64 = 100;

/// Friction window: 1000 ms
const FRICTION_WINDOW_MS: u64 = 1_000;

/// Peak velocity rolling window: 5 000 ms
const PEAK_WINDOW_MS: u64 = 5_000;

/// Spike threshold: sigma multiplier for V_t spike detection
const SPIKE_SIGMA: f64 = 3.0;

/// Decay threshold: V_t must drop to this fraction of V_peak to trigger DECAY
pub const DECAY_FRACTION: f64 = 0.50;

/// Minimum taker qty to classify as a "large" order for vacuum trigger
pub const VACUUM_TAKER_MIN_QTY: f64 = 2.0;

/// Maximum Maker Density for a vacuum to be declared
const VACUUM_DENSITY_MAX: f64 = 1.0;

// ─── PhysicsEngine ───────────────────────────────────────────────────────────

pub struct PhysicsEngine {
    /// 100 ms window — velocity measurement
    pub vel_buf: TradeBuffer,
    /// 1 s window — friction measurement
    pub fric_buf: TradeBuffer,
    /// 5 s window — peak tracking
    pub peak_buf: TradeBuffer,

    /// Online stats for taker_velocity (feeds sigma detection)
    pub vel_stats: WelfordStats,

    /// Rolling peak V_t observed in the last 5 s
    pub velocity_peak: f64,

    /// Snapshot of the current orderbook
    pub book: Orderbook,

    /// Most recent price seen
    pub last_price: Price,
}

impl PhysicsEngine {
    pub fn new() -> Self {
        Self {
            vel_buf: TradeBuffer::new(VELOCITY_WINDOW_MS),
            fric_buf: TradeBuffer::new(FRICTION_WINDOW_MS),
            peak_buf: TradeBuffer::new(PEAK_WINDOW_MS),
            vel_stats: WelfordStats::default(),
            velocity_peak: 0.0,
            book: Orderbook::default(),
            last_price: 0.0,
        }
    }

    // ─── Feed methods ──────────────────────────────────────────────────────

    pub fn on_trade(&mut self, t: crate::types::Trade) {
        self.last_price = t.price;
        self.vel_buf.push(t.clone());
        self.fric_buf.push(t.clone());
        self.peak_buf.push(t);
    }

    pub fn on_book(&mut self, b: Orderbook) {
        self.book = b;
    }

    // ─── Compute Physics snapshot ─────────────────────────────────────────

    pub fn compute(&mut self, now_ms: u64) -> Physics {
        // Taker Velocity: total BTC in 100 ms window → BTC/s
        let vel_qty = self.vel_buf.total_qty();
        let taker_velocity = vel_qty / (VELOCITY_WINDOW_MS as f64 / 1_000.0);

        // Update online stats for sigma detection
        self.vel_stats.update(taker_velocity);

        // Update 5-second peak
        let peak_qty = self.peak_buf.total_qty();
        let peak_v = peak_qty / (PEAK_WINDOW_MS as f64 / 1_000.0);
        if taker_velocity > self.velocity_peak || self.velocity_peak == 0.0 {
            self.velocity_peak = taker_velocity;
        } else {
            // Decay peak if the 5s rolling qty supports a lower value
            self.velocity_peak = self.velocity_peak.max(taker_velocity).min(peak_v * 1.5);
        }

        // Friction Ratio: total qty / abs(price delta in ticks) over 1 s
        let fric_qty = self.fric_buf.total_qty();
        let price_ticks = self.fric_buf.price_delta_ticks(TICK_SIZE);
        let friction_ratio = fric_qty / price_ticks;

        // Delta (directional pressure in 100 ms)
        let delta = self.vel_buf.total_buy_qty() - self.vel_buf.total_sell_qty();

        // Maker Density (both sides, DENSITY_TICK_DEPTH levels)
        let maker_density_bid = self.book.maker_density(DENSITY_TICK_DEPTH, false);
        let maker_density_ask = self.book.maker_density(DENSITY_TICK_DEPTH, true);

        // Pre-compute sigma and vacuum so state machine needs no engine reference
        let vel_sigma = self.vel_stats.sigma_of(taker_velocity);
        let vel_n = self.vel_stats.n;
        let vacuum_ask = self.vacuum_analysis(true);
        let vacuum_bid = self.vacuum_analysis(false);

        Physics {
            taker_velocity,
            friction_ratio,
            maker_density_bid,
            maker_density_ask,
            velocity_peak: self.velocity_peak,
            delta,
            wall_price: None,
            wall_is_buy: false,
            best_bid: self.book.best_bid(),
            best_ask: self.book.best_ask(),
            last_price: self.last_price,
            vel_n,
            vel_sigma,
            vacuum_ask,
            vacuum_bid,
            computed_at: now_ms,
        }
    }

    // vacuum_analysis is now private — called only from compute() above
    fn vacuum_analysis(&self, ask_side: bool) -> (bool, Option<Price>) {
        let levels = if ask_side {
            &self.book.asks
        } else {
            &self.book.bids
        };
        let vacuum_density: Qty = levels.iter().take(VACUUM_TICK_DEPTH).map(|l| l.qty).sum();
        if vacuum_density >= VACUUM_DENSITY_MAX {
            return (false, None);
        }
        let target = levels
            .iter()
            .skip(VACUUM_TICK_DEPTH)
            .find(|l| l.qty >= 1.0)
            .map(|l| l.price);
        (true, target)
    }
}

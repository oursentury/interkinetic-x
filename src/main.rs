mod execution;
mod logger;
mod physics;
mod state_machine;
/// main.rs — Kinetic-MFT Execution Engine
///
/// Architecture:
///   ┌─────────────────┐      channel       ┌───────────────────────────┐
///   │  WsIngestor     │ ─MarketEvent──────▶ │  Calc Loop (tokio::spawn) │
///   │  (tokio::spawn) │                     │  PhysicsEngine            │
///   └─────────────────┘                     │  StateMachine             │
///                                           │  Executor                 │
///                                           └───────────────────────────┘
///
/// The ingestion loop NEVER blocks on computation.
/// The calculation loop processes events sequentially — no lock contention.
mod types;
mod ws_ingestor;

use anyhow::Result;
use crossbeam_channel::{Receiver, bounded};
use std::sync::Arc;
use tracing::{debug, error, info, warn};
use tracing_subscriber::{EnvFilter, fmt};

use execution::{ExecutionConfig, Executor, now_ms};
use physics::PhysicsEngine;
use state_machine::{MachineConfig, MachineOutput, StateMachine};
use types::{LiquidationBuffer, Orderbook};
use ws_ingestor::{MarketEvent, WsIngestor};

// ─── Entry point ──────────────────────────────────────────────────────────────

#[tokio::main]
async fn main() -> Result<()> {
    // Logging: KINETIC_LOG=debug cargo run
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_env("KINETIC_LOG").unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .with_target(false)
        .with_thread_ids(false)
        .compact()
        .init();

    // Initialise footprint file logger
    logger::init("footprint.log");

    info!("╔══════════════════════════════════════════╗");
    info!("║   Kinetic-MFT  BTC Execution Engine      ║");
    info!("║   Path-of-Least-Resistance  v0.1.0        ║");
    info!("╚══════════════════════════════════════════╝");

    // ── Config ────────────────────────────────────────────────────────────
    let exec_config = ExecutionConfig {
        paper_mode: true, // ← set false for live
        api_key: std::env::var("BYBIT_KEY").unwrap_or_default(),
        api_secret: std::env::var("BYBIT_SECRET").unwrap_or_default(),
        base_url: std::env::var("BYBIT_URL").unwrap_or("https://api-testnet.bybit.com".into()),
        symbol: "BTCUSDT".into(),
        order_qty: 0.001,
        post_offset: 1.0,
        fill_timeout_ms: 500,
    };

    let machine_config = MachineConfig::default();

    // ── Channel: ingestor → calc loop ─────────────────────────────────────
    // Bounded 4096 — drops oldest if calc loop falls behind
    let (tx, rx) = bounded::<MarketEvent>(4096);

    // ── Spawn WebSocket ingestor ──────────────────────────────────────────
    let ingestor = Arc::new(WsIngestor::new(tx));
    ingestor.clone().spawn();
    info!("WebSocket ingestor spawned");

    // ── Spawn calculation loop ────────────────────────────────────────────
    tokio::spawn(async move {
        if let Err(e) = calc_loop(rx, exec_config, machine_config).await {
            error!("Calc loop terminated: {e}");
        }
    });

    // Park main — ctrl+C to exit
    info!("Engine running.  CTRL+C to stop.");
    tokio::signal::ctrl_c().await?;
    info!("Shutdown signal received. Bye.");
    Ok(())
}

// ─── Calculation loop ─────────────────────────────────────────────────────────

async fn calc_loop(
    rx: Receiver<MarketEvent>,
    exec_config: ExecutionConfig,
    machine_config: MachineConfig,
) -> Result<()> {
    let mut physics = PhysicsEngine::new();
    let mut machine = StateMachine::new(machine_config);
    let mut executor = Executor::new(exec_config);
    let mut liq_buf = LiquidationBuffer::new();
    let mut book = Orderbook::default();
    // Gate: do not tick the state machine until the first book snapshot arrives.
    // Without this, physics runs with empty bids/asks and best_bid/ask = null.
    let mut book_ready = false;

    // Physics recompute every 10 events (tune for CPU vs latency)
    let mut event_count: u64 = 0;
    const PHYSICS_EVERY: u64 = 3; // recompute every N trade events
    // Throttle PHYSICS log records to once every 500ms to avoid flooding footprint.log
    let mut last_physics_log: u64 = 0;
    const PHYSICS_LOG_INTERVAL_MS: u64 = 500;

    loop {
        // Non-blocking drain with a 1ms yield to avoid spinning
        let event = match rx.recv_timeout(std::time::Duration::from_millis(1)) {
            Ok(e) => e,
            Err(crossbeam_channel::RecvTimeoutError::Timeout) => {
                // Heartbeat tick — only run if book is live
                if book_ready {
                    let now = now_ms();
                    let p = compute_and_augment(&mut physics, now);
                    let actions = machine.tick(&p, &liq_buf, now);
                    dispatch_actions(actions, &mut machine, &mut executor, &book, now).await;
                }
                continue;
            }
            Err(_) => break,
        };

        match event {
            MarketEvent::Trade(t) => {
                physics.on_trade(t);
                event_count += 1;
                // Don't tick state machine until we have a live book snapshot
                if !book_ready { continue; }
                if event_count % PHYSICS_EVERY == 0 {
                    let now = now_ms();
                    let p = compute_and_augment(&mut physics, now);
                    debug!(
                        "V_t={:.3} F={:.3} D_bid={:.2} D_ask={:.2} Vp={:.3} δ={:+.3}",
                        p.taker_velocity,
                        p.friction_ratio,
                        p.maker_density_bid,
                        p.maker_density_ask,
                        p.velocity_peak,
                        p.delta
                    );
                    if now.saturating_sub(last_physics_log) >= PHYSICS_LOG_INTERVAL_MS {
                        logger::log_physics(&p, machine.state.name());
                        last_physics_log = now;
                    }
                    let actions = machine.tick(&p, &liq_buf, now);
                    dispatch_actions(actions, &mut machine, &mut executor, &book, now).await;
                }
            }
            MarketEvent::Book(b) => {
                if !book_ready {
                    info!("📖 First orderbook snapshot received — engine is live");
                    book_ready = true;
                }
                book = b.clone();
                physics.on_book(b);
            }
            MarketEvent::Liquidation(l) => {
                info!(
                    "⚡ Liquidation: {:?} side={} qty={:.4} @ {:.1}",
                    l.ts, l.side, l.qty, l.price
                );
                liq_buf.push(l);
            }
        }
    }

    info!(
        "Calc loop exited. Final PnL: {:+.4} USDT  Trades: {}",
        executor.paper_book.realized_pnl, executor.paper_book.trade_count
    );
    Ok(())
}

// ─── Action dispatcher ────────────────────────────────────────────────────────

async fn dispatch_actions(
    actions: Vec<MachineOutput>,
    machine: &mut StateMachine,
    executor: &mut Executor,
    book: &Orderbook,
    now_ms: u64,
) {
    for action in actions {
        match action {
            MachineOutput::PlaceOrder(sig) => {
                logger::log_signal(&sig.kind, &sig.side, sig.limit_price, &sig.reason);
                match executor.place_order(&sig, book, now_ms).await {
                    Ok(receipt) => {
                        info!(
                            "Order placed: {} @ {:.1}",
                            receipt.order_id, receipt.fill_price
                        );
                        logger::log_fill(
                            &receipt.order_id,
                            &sig.side,
                            receipt.fill_price,
                            receipt.qty,
                            &sig.kind,
                        );
                        // In paper mode fills are instant; notify state machine
                        if executor.config.paper_mode {
                            machine.on_fill(
                                &receipt.order_id,
                                receipt.fill_price,
                                receipt.qty,
                                now_ms,
                            );
                        }
                    }
                    Err(e) => {
                        error!("Order placement failed: {e}");
                        logger::log_error(&format!("Order placement failed: {e}"));
                        machine.state = types::EngineState::Idle;
                    }
                }
            }
            MachineOutput::CancelOrder(order_id) => {
                logger::log_cancel(&order_id, "timeout or price moved");
                if let Err(e) = executor.cancel_order(&order_id, now_ms).await {
                    warn!("Cancel failed for {order_id}: {e}");
                }
            }
            MachineOutput::ClosePosition => {
                // Capture position details before closing for the exit log
                let (side, entry, qty, entered_at) = if let types::EngineState::InPosition {
                    ref side,
                    entry_price,
                    qty,
                    entered_at,
                    ..
                } = machine.state
                {
                    (side.clone(), entry_price, qty, entered_at)
                } else {
                    // fallback if state already transitioned
                    if let Some(pos) = &executor.paper_book.position {
                        (pos.side.clone(), pos.entry_price, pos.qty, pos.entered_at)
                    } else {
                        (types::OrderSide::Buy, 0.0, 0.0, 0)
                    }
                };
                let exit_price = book.mid().unwrap_or(0.0);
                let pnl = match side {
                    types::OrderSide::Buy => (exit_price - entry) * qty,
                    types::OrderSide::Sell => (entry - exit_price) * qty,
                } - entry * qty * 0.0002;
                logger::log_exit(
                    &side,
                    entry,
                    exit_price,
                    qty,
                    pnl,
                    now_ms.saturating_sub(entered_at),
                    "state machine exit",
                );
                if let Err(e) = executor.close_position(book, now_ms).await {
                    error!("Close position failed: {e}");
                    logger::log_error(&format!("Close position failed: {e}"));
                }
            }
            MachineOutput::StateChanged { from, to } => {
                info!("State: {} → {}", from, to);
                logger::log_state(from, to);
            }
            MachineOutput::None => {}
        }
    }
}

// ─── Physics helpers ──────────────────────────────────────────────────────────

fn compute_and_augment(engine: &mut PhysicsEngine, now: u64) -> types::Physics {
    let mut p = engine.compute(now);

    // Skip wall detection if book is not yet populated
    if p.best_bid.is_none() || p.best_ask.is_none() {
        return p;
    }

    // Derive wall_price from the orderbook: the most dense level near best bid/ask
    // is the "Wall" — where we expect absorption to occur.
    if let Some(ask) = engine.book.best_ask() {
        // Find densest ask level in top 10
        if let Some(dense_ask) = engine.book.asks.iter().take(10).max_by(|a, b| {
            a.qty
                .partial_cmp(&b.qty)
                .unwrap_or(std::cmp::Ordering::Equal)
        }) {
            if dense_ask.qty > 2.0 {
                p.wall_price = Some(dense_ask.price);
                p.wall_is_buy = false; // resistance above
            }
        }
    }
    if let Some(bid) = engine.book.best_bid() {
        if let Some(dense_bid) = engine.book.bids.iter().take(10).max_by(|a, b| {
            a.qty
                .partial_cmp(&b.qty)
                .unwrap_or(std::cmp::Ordering::Equal)
        }) {
            if dense_bid.qty > p.wall_price.map(|_| 2.0).unwrap_or(0.0) {
                p.wall_price = Some(dense_bid.price);
                p.wall_is_buy = true; // support below
            }
        }
    }

    p
}

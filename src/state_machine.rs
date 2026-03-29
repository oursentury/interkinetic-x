use crate::physics::{DECAY_FRACTION, VACUUM_TAKER_MIN_QTY};
use crate::types::{EngineState, LiquidationBuffer, OrderSide, Physics, Signal, TriggerKind};
/// state_machine.rs — Deterministic IDLE → IMPACT → DECAY → EXECUTE → IN_POSITION
///
/// This is the core logic kernel. All transitions are pure functions on
/// (current_state, physics_snapshot, liquidation_buffer).
/// No I/O — the caller handles side-effects (order placement, cancellation).
use tracing::{debug, info, warn};

/// Configuration knobs (tune without touching logic)
pub struct MachineConfig {
    /// Min time in IMPACT before evaluating decay (ms)
    pub min_impact_ms: u64,
    /// Order cancel timeout if unfilled (ms)
    pub order_timeout_ms: u64,
    /// Min liquidation qty to qualify as a liquidation event
    pub min_liq_qty: f64,
    /// Friction ratio band (lo, hi) for "efficiency restored" exit.
    pub friction_exit_band: (f64, f64),
    /// Trade qty (BTC) for paper / live orders
    pub order_qty: f64,
    /// Maker-only: how many ticks inside the book to post
    pub post_offset_ticks: f64,
    pub tick_size: f64,
    /// Minimum ms a position must be held before exit conditions are evaluated.
    /// Prevents instant-exit when friction_ratio happens to be ~1.0 on entry.
    pub min_position_hold_ms: u64,
    /// Minimum ticks of price movement required before friction exit is valid.
    /// Guards against exiting before the trade has had any chance to work.
    pub min_exit_ticks: f64,
}

impl Default for MachineConfig {
    fn default() -> Self {
        Self {
            min_impact_ms: 150,
            order_timeout_ms: 500,
            min_liq_qty: 0.5,
            friction_exit_band: (0.8, 1.2),
            order_qty: 0.001,
            post_offset_ticks: 1.0,
            tick_size: 0.1,
            min_position_hold_ms: 2_000, // hold at least 2 s before checking exit
            min_exit_ticks: 100.0,       // price must move ≥5 ticks before friction exit
        }
    }
}

/// The outcome of a single state-machine tick.
#[derive(Debug)]
pub enum MachineOutput {
    /// No action required.
    None,
    /// Request order placement.
    PlaceOrder(Signal),
    /// Cancel the current open order.
    CancelOrder(String),
    /// Close the current position.
    ClosePosition,
    /// Log only — state changed.
    StateChanged {
        from: &'static str,
        to: &'static str,
    },
}

pub struct StateMachine {
    pub state: EngineState,
    pub config: MachineConfig,
}

impl StateMachine {
    pub fn new(config: MachineConfig) -> Self {
        Self {
            state: EngineState::Idle,
            config,
        }
    }

    // ─── Main tick ────────────────────────────────────────────────────────

    /// Called every time a new Physics snapshot is computed.
    /// Returns a (possibly empty) list of actions for the caller to execute.
    pub fn tick(
        &mut self,
        p: &Physics,
        liq: &LiquidationBuffer,
        now_ms: u64,
    ) -> Vec<MachineOutput> {
        let mut out = Vec::new();

        // Clone state name before mutable borrow
        let prev_name = self.state.name();

        match &self.state.clone() {
            // ── IDLE ──────────────────────────────────────────────────────
            EngineState::Idle => {
                // Trigger 1: Absorption Spike
                if let Some(sig) = self.check_absorption_spike(p, now_ms) {
                    info!(
                        "IDLE→IMPACT wall={:.1} spike_qty={:.3} buy={}",
                        p.wall_price.unwrap_or(0.0),
                        sig.0,
                        sig.1
                    );
                    self.state = EngineState::Impact {
                        wall_price: p.wall_price.unwrap_or(p.computed_at as f64),
                        spike_qty: p.taker_velocity,
                        is_buy: sig.1,
                        entered_at: now_ms,
                    };
                    out.push(MachineOutput::StateChanged {
                        from: "IDLE",
                        to: "IMPACT",
                    });
                    return out;
                }

                // Trigger 2: Liquidation Aftermath
                if let Some(sig) = self.check_liquidation_aftermath(p, liq, now_ms) {
                    info!(
                        "IDLE→EXECUTE (LiquidationAftermath) side={:?} price={:.1}",
                        sig.side, sig.limit_price
                    );
                    let order_id = format!("mft-liq-{}", now_ms);
                    self.state = EngineState::Execute {
                        order_id: order_id.clone(),
                        side: sig.side.clone(),
                        limit_price: sig.limit_price,
                        placed_at: now_ms,
                        trigger: TriggerKind::LiquidationAftermath,
                    };
                    out.push(MachineOutput::PlaceOrder(sig));
                    out.push(MachineOutput::StateChanged {
                        from: "IDLE",
                        to: "EXECUTE",
                    });
                    return out;
                }

                // Trigger 3: Vacuum Target
                if let Some(sig) = self.check_vacuum_target(p, now_ms) {
                    info!(
                        "IDLE→EXECUTE (VacuumTarget) side={:?} price={:.1}",
                        sig.side, sig.limit_price
                    );
                    let order_id = format!("mft-vac-{}", now_ms);
                    self.state = EngineState::Execute {
                        order_id: order_id.clone(),
                        side: sig.side.clone(),
                        limit_price: sig.limit_price,
                        placed_at: now_ms,
                        trigger: TriggerKind::VacuumTarget,
                    };
                    out.push(MachineOutput::PlaceOrder(sig));
                    out.push(MachineOutput::StateChanged {
                        from: "IDLE",
                        to: "EXECUTE",
                    });
                    return out;
                }
            }

            // ── IMPACT ────────────────────────────────────────────────────
            EngineState::Impact {
                wall_price,
                spike_qty: _,
                is_buy,
                entered_at,
            } => {
                let wall_price = *wall_price;
                let is_buy = *is_buy;
                let entered_at = *entered_at;

                // Guard: wait minimum dwell time
                if now_ms.saturating_sub(entered_at) < self.config.min_impact_ms {
                    return out;
                }

                // Check if wall has been BROKEN — abort, go Idle
                if self.wall_broken(p, wall_price, is_buy) {
                    warn!("IMPACT→IDLE wall broken! wall={:.1}", wall_price);
                    self.state = EngineState::Idle;
                    out.push(MachineOutput::StateChanged {
                        from: "IMPACT",
                        to: "IDLE",
                    });
                    return out;
                }

                // Check for DECAY: V_t has fallen to <50% of its peak (engine lost momentum)
                let decayed =
                    p.velocity_peak > 1e-9 && p.taker_velocity < p.velocity_peak * DECAY_FRACTION;

                if decayed {
                    info!(
                        "IMPACT→DECAY v={:.3} v_peak={:.3} wall={:.1}",
                        p.taker_velocity, p.velocity_peak, wall_price
                    );
                    self.state = EngineState::Decay {
                        wall_price,
                        velocity_at_peak: p.velocity_peak,
                        is_buy,
                        entered_at: now_ms,
                    };
                    out.push(MachineOutput::StateChanged {
                        from: "IMPACT",
                        to: "DECAY",
                    });
                }
            }

            // ── DECAY ─────────────────────────────────────────────────────
            EngineState::Decay {
                wall_price,
                velocity_at_peak: _,
                is_buy,
                entered_at: _,
            } => {
                let wall_price = *wall_price;
                let is_buy = *is_buy;

                // Wall broken → abort
                if self.wall_broken(p, wall_price, is_buy) {
                    warn!(
                        "DECAY→IDLE wall broken during decay! wall={:.1}",
                        wall_price
                    );
                    self.state = EngineState::Idle;
                    out.push(MachineOutput::StateChanged {
                        from: "DECAY",
                        to: "IDLE",
                    });
                    return out;
                }

                // Build the signal: opposite side of the spike
                let counter_side = if is_buy {
                    OrderSide::Sell
                } else {
                    OrderSide::Buy
                };
                let limit_price = self.maker_entry_price(&counter_side, p);
                let order_id = format!("mft-vac-{}", now_ms);
                let sig = Signal {
                    kind: TriggerKind::AbsorptionReversion,
                    side: counter_side.clone(),
                    limit_price,
                    reason: format!(
                        "Absorption wall={:.1} V_t={:.3} decayed",
                        wall_price, p.taker_velocity
                    ),
                    ts: p.computed_at,
                    order_id: order_id.clone(),
                };

                let order_id = format!("mft-abs-{}", now_ms);
                info!(
                    "DECAY→EXECUTE (Absorption) side={:?} price={:.1}",
                    counter_side, limit_price
                );
                self.state = EngineState::Execute {
                    order_id: order_id.clone(),
                    side: counter_side,
                    limit_price,
                    placed_at: now_ms,
                    trigger: TriggerKind::AbsorptionReversion,
                };
                out.push(MachineOutput::PlaceOrder(sig));
                out.push(MachineOutput::StateChanged {
                    from: "DECAY",
                    to: "EXECUTE",
                });
            }

            // ── EXECUTE ───────────────────────────────────────────────────
            EngineState::Execute {
                order_id,
                side,
                limit_price,
                placed_at,
                trigger,
            } => {
                let order_id = order_id.clone();
                let side = side.clone();
                let limit_price = *limit_price;
                let placed_at = *placed_at;
                let trigger = trigger.clone();

                // Timeout → cancel
                let elapsed = now_ms.saturating_sub(placed_at);
                if elapsed > self.config.order_timeout_ms {
                    warn!(
                        "EXECUTE→IDLE order {} timed out after {}ms",
                        order_id, elapsed
                    );
                    self.state = EngineState::Idle;
                    out.push(MachineOutput::CancelOrder(order_id));
                    out.push(MachineOutput::StateChanged {
                        from: "EXECUTE",
                        to: "IDLE",
                    });
                    return out;
                }

                // NOTE: Fill detection happens externally via on_fill().
                // If the book has moved the best price past our limit, cancel.
                if self.price_moved_away(p, &side, limit_price) {
                    warn!(
                        "EXECUTE→IDLE price moved away from limit {:.1}",
                        limit_price
                    );
                    self.state = EngineState::Idle;
                    out.push(MachineOutput::CancelOrder(order_id));
                    out.push(MachineOutput::StateChanged {
                        from: "EXECUTE",
                        to: "IDLE",
                    });
                }
            }

            // ── IN_POSITION ───────────────────────────────────────────────
            EngineState::InPosition {
                side,
                entry_price,
                qty,
                entered_at,
                trigger,
            } => {
                let side = side.clone();
                let entry_price = *entry_price;
                let qty = *qty;
                let entered_at = *entered_at;
                let trigger = trigger.clone();

                // Must hold minimum time before any exit is evaluated
                let held_ms = now_ms.saturating_sub(entered_at);
                if held_ms < self.config.min_position_hold_ms {
                    return out;
                }

                // Must have seen meaningful price movement before friction exit fires
                let price_move_ticks = if p.last_price > 0.0 && entry_price > 0.0 {
                    ((p.last_price - entry_price).abs() / self.config.tick_size).floor()
                } else {
                    0.0
                };

                // Exit condition 1: Friction Ratio returns to equilibrium AND price has moved
                let (f_lo, f_hi) = self.config.friction_exit_band;
                let friction_restored = p.friction_ratio > f_lo
                    && p.friction_ratio < f_hi
                    && price_move_ticks >= self.config.min_exit_ticks;

                // Exit condition 2: Counter-spike regardless of hold time (hard stop)
                let counter_spike = self.is_counter_spike(p, &side);

                if friction_restored || counter_spike {
                    let reason = if counter_spike {
                        format!("counter-spike V_t={:.2}", p.taker_velocity)
                    } else {
                        format!(
                            "friction restored F={:.2} move={:.0}t",
                            p.friction_ratio, price_move_ticks
                        )
                    };
                    info!(
                        "IN_POSITION→IDLE exit ({}) entry={:.1} now={:.1} held={}ms",
                        reason, entry_price, p.last_price, held_ms
                    );
                    self.state = EngineState::Idle;
                    out.push(MachineOutput::ClosePosition);
                    out.push(MachineOutput::StateChanged {
                        from: "IN_POSITION",
                        to: "IDLE",
                    });
                }
            }
        }

        // Log if state changed
        if self.state.name() != prev_name {
            debug!("State transition {} → {}", prev_name, self.state.name());
        }

        out
    }

    // ─── Called externally when WS confirms order fill ────────────────────

    pub fn on_fill(&mut self, order_id: &str, fill_price: f64, qty: f64, now_ms: u64) {
        if let EngineState::Execute {
            order_id: oid,
            side,
            trigger,
            ..
        } = &self.state
        {
            if oid == order_id {
                info!("Order {} filled @ {:.1} qty={}", order_id, fill_price, qty);
                self.state = EngineState::InPosition {
                    side: side.clone(),
                    entry_price: fill_price,
                    qty,
                    entered_at: now_ms,
                    trigger: trigger.clone(),
                };
            }
        }
    }

    // ─── Private helpers ──────────────────────────────────────────────────

    fn check_absorption_spike(&self, p: &Physics, _now_ms: u64) -> Option<(f64, bool)> {
        // Book must be live and enough samples for sigma to be meaningful
        p.best_bid?;
        p.best_ask?;
        let wall = p.wall_price?;
        if p.vel_n < 20 {
            return None;
        }
        // Use pre-computed vel_sigma: ≥3σ above mean = genuine spike.
        // AND friction must be high (volume not translating to price movement → wall).
        let is_spike = p.vel_sigma >= 3.0 && p.friction_ratio > 3.0;
        if is_spike {
            let is_buy = p.delta > 0.0;
            Some((wall, is_buy))
        } else {
            None
        }
    }

    fn check_liquidation_aftermath(
        &self,
        p: &Physics,
        liq: &LiquidationBuffer,
        _now_ms: u64,
    ) -> Option<Signal> {
        if !liq.is_exhausted() {
            return None;
        }
        if liq.total_qty() < self.config.min_liq_qty {
            return None;
        }

        // Price velocity halted (low taker velocity)
        if p.taker_velocity > 3.0 {
            return None;
        }

        // Most recent liq direction
        let liq_was_buy = liq.buf.back().map(|l| l.side == "Buy").unwrap_or(false);
        // Snap-back is opposite to the liquidation direction
        let snap_side = if liq_was_buy {
            OrderSide::Sell
        } else {
            OrderSide::Buy
        };
        let limit_price = self.maker_entry_price(&snap_side, p);

        // Guard: book must be live
        if limit_price <= 0.0 {
            return None;
        }

        let order_id = format!("mft-vac-{}", _now_ms);
        Some(Signal {
            kind: TriggerKind::LiquidationAftermath,
            side: snap_side,
            limit_price,
            reason: format!("Liq exhausted {:.3} BTC, snap-back", liq.total_qty()),
            ts: p.computed_at,
            order_id: order_id.clone(),
        })
    }

    fn check_vacuum_target(&self, p: &Physics, _now_ms: u64) -> Option<Signal> {
        // Book must be live
        p.best_bid?;
        p.best_ask?;

        // Need meaningful taker velocity to confirm aggression into the vacuum
        if p.taker_velocity < VACUUM_TAKER_MIN_QTY {
            return None;
        }

        // Use pre-computed vacuum fields from Physics (set by PhysicsEngine::compute)
        let ask_side = p.delta > 0.0;
        let (vacuum_exists, target_price) = if ask_side { p.vacuum_ask } else { p.vacuum_bid };

        if !vacuum_exists {
            return None;
        }

        // Place at the far-end dense cluster; fall back to 1-tick inside spread
        let side = if ask_side {
            OrderSide::Buy
        } else {
            OrderSide::Sell
        };
        let limit_price = target_price.unwrap_or_else(|| self.maker_entry_price(&side, p));

        if limit_price <= 0.0 {
            return None;
        }

        let order_id = format!("mft-vac-{}", _now_ms);

        Some(Signal {
            kind: TriggerKind::VacuumTarget,
            side,
            limit_price,
            reason: format!(
                "Vacuum V_t={:.3} target={:.1}",
                p.taker_velocity, limit_price
            ),
            ts: p.computed_at,
            order_id: order_id.clone(),
        })
    }

    /// PostOnly maker entry price: 1 tick inside the spread.
    /// Returns 0.0 only if the book has no data yet — caller must guard against this.
    fn maker_entry_price(&self, side: &OrderSide, p: &Physics) -> f64 {
        let offset = self.config.post_offset_ticks * self.config.tick_size;
        match side {
            // Buy: post at best_bid + 1 tick (passive, inside spread, maker)
            OrderSide::Buy => p.best_bid.map(|b| b + offset).unwrap_or(0.0),
            // Sell: post at best_ask - 1 tick
            OrderSide::Sell => p.best_ask.map(|a| a - offset).unwrap_or(0.0),
        }
    }

    fn wall_broken(&self, p: &Physics, wall: f64, is_buy_spike: bool) -> bool {
        if p.last_price <= 0.0 {
            return false;
        }
        let slop = self.config.tick_size * 3.0; // 3 ticks grace
        if is_buy_spike {
            // Wall is on the ask side; broken if price traded above it
            p.last_price > wall + slop
        } else {
            // Wall is on the bid side; broken if price traded below it
            p.last_price < wall - slop
        }
    }

    fn price_moved_away(&self, p: &Physics, side: &OrderSide, limit: f64) -> bool {
        // Cancel if the best price has moved more than 5 ticks beyond our limit,
        // meaning our PostOnly order can no longer fill passively.
        let threshold = self.config.tick_size * 5.0;
        match side {
            // We posted a buy limit; if best_ask has risen far above our limit, cancel
            OrderSide::Buy => p.best_ask.map(|a| a > limit + threshold).unwrap_or(false),
            // We posted a sell limit; if best_bid has fallen far below our limit, cancel
            OrderSide::Sell => p.best_bid.map(|b| b < limit - threshold).unwrap_or(false),
        }
    }

    fn is_counter_spike(&self, p: &Physics, side: &OrderSide) -> bool {
        // A counter-spike is a V_t spike in the opposite direction to our position.
        match side {
            OrderSide::Buy => p.delta < -5.0 && p.taker_velocity > 10.0,
            OrderSide::Sell => p.delta > 5.0 && p.taker_velocity > 10.0,
        }
    }
}

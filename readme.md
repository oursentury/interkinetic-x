# Kinetic-MFT — BTC Execution Engine
 
> *"Is the current Taker Force sufficient to move the current Maker Mass?  
> If the answer is NO, and the Force is fading — we trade."*
 
---
 
## Architecture
 
```
┌──────────────────────────────────────────────────────────────────┐
│  Bybit V5 WebSocket                                              │
│  ┌─────────────────┐  ┌──────────────────┐  ┌────────────────┐  │
│  │ publicTrade     │  │ orderbook.50ms   │  │ allLiquidation │  │
│  │ BTCUSDT         │  │ BTCUSDT          │  │ BTCUSDT        │  │
│  └────────┬────────┘  └────────┬─────────┘  └───────┬────────┘  │
└───────────┼────────────────────┼────────────────────┼───────────┘
            │                    │                    │
            └────────────────────▼────────────────────┘
                          MarketEvent enum
                      crossbeam_channel (bounded 4096)
                    (ingestion loop NEVER blocks on calc)
                                 │
                     ┌───────────▼────────────┐
                     │   Calc Loop            │
                     │  ┌──────────────────┐  │
                     │  │  PhysicsEngine   │  │
                     │  │  ──────────────  │  │
                     │  │  vel_buf  100ms  │  │  → Taker_Velocity (V_t)
                     │  │  fric_buf 1000ms │  │  → Friction_Ratio (F)
                     │  │  peak_buf 5000ms │  │  → Velocity_Peak  (V_p)
                     │  │  WelfordStats    │  │  → sigma detection
                     │  │  Orderbook state │  │  → Maker_Density  (D_m)
                     │  └──────────────────┘  │
                     │  ┌──────────────────┐  │
                     │  │  StateMachine    │  │
                     │  │  ──────────────  │  │
                     │  │  IDLE            │  │
                     │  │   → IMPACT       │  │  V_t > 3σ + Wall detected
                     │  │   → DECAY        │  │  V_t < 50% V_p, Wall held
                     │  │   → EXECUTE      │  │  PostOnly limit placed
                     │  │   → IN_POSITION  │  │  Filled, watching exit
                     │  └──────────────────┘  │
                     │  ┌──────────────────┐  │
                     │  │  Executor        │  │
                     │  │  ──────────────  │  │
                     │  │  Paper / Live    │  │
                     │  │  PostOnly only   │  │
                     │  │  PnL tracking    │  │
                     │  └──────────────────┘  │
                     └────────────────────────┘
```
 
---
 
## The Three Triggers
 
### Trigger 1 — Absorption Reversion
```
V_t spikes to >3σ  ──▶  [IMPACT]  Price stalls at Wall
                                         │
                         V_t drops <50% V_p (DECAY)
                         Wall has NOT been broken
                                         │
                         PostOnly Limit: OPPOSITE side of spike
```
*Logic:* The matching engine failed to clear inventory at peak force.  
The Wall has won. Least resistance is now the other direction.
 
### Trigger 2 — Liquidation Aftermath
```
allLiquidation stream fires  ──▶  track forced volume
                                         │
                         Stream goes silent >200ms
                         Taker velocity halts
                                         │
                         PostOnly Limit: snap-back to nearest D_m cluster
```
*Logic:* Forced force is exhausted. Engine seeks nearest efficient price.
 
### Trigger 3 — Vacuum Target
```
D_m (next 20 ticks) < 1.0 BTC  ──▶  vacuum detected
                                         │
                         Taker order >2.0 BTC enters stream
                                         │
                         Do NOT chase. PostOnly at far end of vacuum
                         where next dense D_m cluster resides
```
*Logic:* Engine must skip these levels. We wait at the destination.
 
---
 
## Physics Variables
 
| Variable | Formula | Window |
|----------|---------|--------|
| `Taker_Velocity V_t` | Σ taker qty / 0.1s | 100ms |
| `Friction_Ratio F` | Σ taker qty / Δ price ticks | 1s |
| `Maker_Density D_m` | Σ limit qty in next 10 ticks | live book |
| `Velocity_Peak V_p` | max(V_t) | 5s rolling |
| `Delta δ` | buy_qty - sell_qty | 100ms |
 
**Spike detection:** Welford online σ — no warm-up data required.  
Spike threshold configurable: default `3σ`.
 
---
 
## Setup
 
### Prerequisites
```bash
# Rust stable (1.75+)
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
```
 
### Build
```bash
cd kinetic-mft
cargo build --release
```
 
### Run (Paper Mode — no keys needed)
```bash
KINETIC_LOG=info cargo run --release
```
 
### Run (Live — Bybit Testnet)
```bash
BYBIT_KEY=xxx \
BYBIT_SECRET=yyy \
BYBIT_URL=https://api-testnet.bybit.com \
KINETIC_LOG=info \
cargo run --release
```
 
### Run (Live — Bybit Mainnet)
```bash
BYBIT_KEY=xxx \
BYBIT_SECRET=yyy \
BYBIT_URL=https://api.bybit.com \
KINETIC_LOG=info \
cargo run --release
```
 
> **Important:** Set `paper_mode: false` in `main.rs` for live trading.
 
---
 
## Configuration
 
All tuning knobs are in `MachineConfig` (`state_machine.rs`) and  
`ExecutionConfig` (`execution.rs`). No recompile needed if you expose  
these via a TOML config (left as an exercise).
 
| Knob | Default | Description |
|------|---------|-------------|
| `min_impact_ms` | 150 | Min dwell in IMPACT before evaluating decay |
| `order_timeout_ms` | 500 | Cancel unfilled order after this many ms |
| `exit_friction_ratio` | 1.0 | F target for "efficiency restored" exit |
| `order_qty` | 0.001 BTC | Position size per trade |
| `post_offset_ticks` | 1 | Ticks inside spread for PostOnly |
| `SPIKE_SIGMA` | 3.0 | σ threshold for velocity spike |
| `DECAY_FRACTION` | 0.50 | V_t must fall to this × V_peak for DECAY |
| `VACUUM_DENSITY_MAX` | 1.0 BTC | Below this → vacuum declared |
| `VACUUM_TAKER_MIN_QTY` | 2.0 BTC | Min taker size to trigger vacuum entry |
 
---
 
## File Map
 
```
src/
├── main.rs           — tokio runtime, channel wiring, calc loop
├── types.rs          — all domain types: trades, book, physics, state
├── physics.rs        — PhysicsEngine: V_t, F, D_m, Welford stats
├── state_machine.rs  — deterministic IDLE→IMPACT→DECAY→EXECUTE→IN_POSITION
├── ws_ingestor.rs    — Bybit V5 WS: publicTrade, orderbook, allLiquidation
└── execution.rs      — paper / live order placement, PnL tracking
```
 
---
 
## Exit Rules
 
1. **Friction Restored:** `F` returns to `0.8 – 1.2` range (market re-balanced).
2. **Counter-spike:** Taker force in the opposite direction exceeds threshold.
3. **Order timeout:** PostOnly limit unfilled after `order_timeout_ms` → cancel.
4. **Wall broken:** During IMPACT/DECAY, if price crosses the Wall → abort.
 
---
 
## Anti-Fee Protocol
 
- **All entries PostOnly.** If the order would cross the spread, it is rejected.
- Maker fee on Bybit Linear: **-0.01%** (rebate). Taker: +0.055%.
- A PostOnly that gets cancelled costs zero. A taker entry on a bad setup is fatal.
- Position size (0.001 BTC) keeps per-trade risk at ~$0.10/tick at current prices.
 
---
 
## Latency Profile
 
```
WS frame arrival
       │
  parse (serde_json)          ~5–15 µs
       │
  channel send (crossbeam)    ~1 µs
       │
  physics compute             ~2–5 µs  (Welford, ring buffer scan)
       │
  state machine tick          ~1 µs
       │
  REST order (PostOnly)       ~20–50 ms  (network RTT)
```
 
Total tick-to-trade (decision): **<100 µs** local.  
Network to fill: depends on co-location. Use Bybit's Singapore endpoint for
~3–8 ms from SG VPS.
 
---
 
## Known Limitations / Next Steps
 
- [ ] Proper incremental L2 book (snapshot + delta merging) — current impl
      uses the raw 50ms snapshot directly.
- [ ] `wall_broken` and `price_moved_away` in `state_machine.rs` need
      `physics.last_price` threading through — currently stubs.
- [ ] Lead-lag Spot confirmation (spec §5) — requires a second WS connection
      to `spot.publicTrade.BTCUSDT`.
- [ ] TOML config file instead of compile-time constants.
- [ ] Prometheus metrics endpoint for V_t, F, D_m live monitoring.
- [ ] Backtesting harness: replay saved WS frames through the same engine.

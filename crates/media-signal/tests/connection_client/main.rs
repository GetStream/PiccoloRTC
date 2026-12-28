//! Connection management and reconnection tests for the async `Client`, on paused Tokio time.
//!
//! - `parity`: one table of scenarios run against both this client (Android, native) and the
//!   sans-IO engine (iOS), with the exact dial times both must produce.
//! - `scenarios`: behaviour only the async client has (cancellation, threads, join errors).

mod parity;
mod scenarios;
#[path = "../connection_engine/sim.rs"]
#[allow(dead_code)]
mod sim;
mod world;

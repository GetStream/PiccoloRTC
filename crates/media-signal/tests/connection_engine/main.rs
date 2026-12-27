//! Connection management and reconnection tests for the sans-IO `SignalEngine`.
//!
//! Everything runs on a virtual clock against a simulated host and SFU (`sim`), which checks
//! the engine's invariants after every single step.
//!
//! - `scenarios`: one test per behaviour, with exact timings.
//! - `matrix`: every reachable connection state crossed with every input.
//! - `chaos`: long random sequences of inputs, reproducible by seed.

mod chaos;
mod matrix;
mod scenarios;
mod sim;

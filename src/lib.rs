//! Ruche core, as a hexagonal monolith.
//!
//! Dependencies only point inward:
//!
//! ```text
//! main -> adapters -> app -> domain
//! ```
//!
//! - [`domain`] holds pure types and rules. No I/O, no external crates.
//! - [`app`] orchestrates use cases through ports declared inward.
//! - [`adapters`] implements those ports (HTTP, SQLite, harnesses, sources).
//!
//! `tests/architecture.rs` enforces the rule for the two inner layers.

pub mod adapters;
pub mod app;
pub mod domain;

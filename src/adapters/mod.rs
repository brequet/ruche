//! Driven and driving adapters: HTTP API, SQLite store, sources, harnesses.
//!
//! This is the only layer allowed to talk to the outside world.

pub mod cli;
pub mod lockfile;
pub mod shell;
pub mod sqlite;

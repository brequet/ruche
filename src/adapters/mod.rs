//! Driven and driving adapters: HTTP API, SQLite store, sources, harnesses.
//!
//! This is the only layer allowed to talk to the outside world.

pub mod api;
pub mod cli;
pub mod daemon;
pub mod http;
pub mod http_client;
pub mod lockfile;
pub mod opencode;
pub mod preview;
pub mod shell;
pub mod sources;
pub mod sqlite;
mod subprocess;
#[cfg(test)]
mod test_support;
mod workspace;

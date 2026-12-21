//! Driven and driving adapters: HTTP API, SQLite store, sources, harnesses.
//!
//! This is the only layer allowed to talk to the outside world.

pub mod api;
pub mod api_store;
pub mod cli;
pub(crate) mod control;
pub mod daemon;
pub mod http;
pub mod http_client;
pub(crate) mod loader;
pub mod lockfile;
pub mod opencode;
pub mod preview;
pub mod shell;
pub mod sources;
pub mod sqlite;
mod subprocess;
#[cfg(test)]
mod test_support;
mod transcript;
mod workspace;

pub use loader::LoadError;

//! `axum` HTTP server for the Daemon.

use std::sync::{Arc, Mutex};

use axum::Router;

use crate::app::StorePort;

/// Thread-safe handle to a synchronous [`StorePort`].
pub type SharedStore<S> = Arc<Mutex<S>>;

/// Build the HTTP API router backed by `store`.
pub fn router<S>(store: SharedStore<S>) -> Router
where
    S: StorePort + Send + 'static,
{
    let _ = store;
    Router::new()
}

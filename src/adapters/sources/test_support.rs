//! In-process HTTP server for Source tests.
//!
//! Every Source test talks to a mock `axum` server bound to an ephemeral
//! loopback port. No test ever reaches a real external system.

use std::net::{TcpListener, TcpStream};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use axum::Router;

/// A mock server running on its own thread and Tokio runtime.
pub(crate) struct MockServer {
    base_url: String,
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
    join: Option<JoinHandle<()>>,
}

impl MockServer {
    /// Serve `router` on `127.0.0.1:0` until the value is dropped.
    pub(crate) fn start(router: Router) -> Self {
        let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind the mock server");
        listener
            .set_nonblocking(true)
            .expect("make the mock listener non-blocking");
        let port = listener
            .local_addr()
            .expect("read the mock listener address")
            .port();
        let base_url = format!("http://127.0.0.1:{port}");
        let (shutdown, shutdown_rx) = tokio::sync::oneshot::channel();
        let join = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("build the mock server runtime");
            runtime.block_on(async move {
                let listener = tokio::net::TcpListener::from_std(listener)
                    .expect("register the mock listener");
                let _ = axum::serve(listener, router)
                    .with_graceful_shutdown(async move {
                        let _ = shutdown_rx.await;
                    })
                    .await;
            });
        });
        wait_until_listening(port);
        Self {
            base_url,
            shutdown: Some(shutdown),
            join: Some(join),
        }
    }

    /// The `http://127.0.0.1:<port>` base URL clients should target.
    pub(crate) fn base_url(&self) -> &str {
        &self.base_url
    }
}

impl Drop for MockServer {
    fn drop(&mut self) {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
        if let Some(join) = self.join.take() {
            let _ = join.join();
        }
    }
}

/// Wait until the server thread has registered its listener.
fn wait_until_listening(port: u16) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while TcpStream::connect(("127.0.0.1", port)).is_err() {
        assert!(
            Instant::now() < deadline,
            "the mock server did not start listening on port {port}"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[cfg(test)]
mod tests {
    use axum::routing::get;

    use super::*;

    #[test]
    fn serves_a_router_on_an_ephemeral_loopback_port() {
        let server = MockServer::start(axum::Router::new().route("/", get(|| async { "ok" })));

        assert!(server.base_url().starts_with("http://127.0.0.1:"));
        let body = reqwest::blocking::get(format!("{}/", server.base_url()))
            .expect("reach the mock server")
            .text()
            .expect("read the mock response");
        assert_eq!(body, "ok");
    }
}

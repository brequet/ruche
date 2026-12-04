//! `ruche` binary entry point.
//!
//! Kept deliberately thin: parse arguments, build adapters, wire them to
//! [`ruche::app`]. Business decisions belong in the inner layers.

fn main() {
    println!("ruche {}", env!("CARGO_PKG_VERSION"));
}

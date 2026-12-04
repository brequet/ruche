# List the available recipes.
default:
    @just --list

# Everything CI runs. Must pass before any commit.
verify:
    cargo fmt --check
    cargo clippy --all-targets -- -D warnings
    cargo test --all-targets
    cargo test --doc

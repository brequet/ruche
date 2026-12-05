# Ruche

Single-binary, hexagonal orchestrator for agentic engineering playbooks.
Rust 2024, one Cargo package, three layers.

## Commands

- `nix develop` — dev shell: Rust 1.95, clippy, rustfmt, just, C compiler.
- `just verify` — the gate: fmt check, clippy, tests, doctests.
- `cargo test --test architecture` — layering guard only.
- `cargo run -- schema [--target playbook|config]` — print a JSON Schema.
- `cargo run -- validate <paths...>` — check Playbooks and `config.yaml`
  offline; exits non-zero on failure.
- `cargo run -- preview [--config config.yaml] <playbooks...>` — poll Sources
  once and print each Candidate's decision read-only, without starting Runs.

The toolchain is pinned in `rust-toolchain.toml`; the flake reads it.
With direnv + nix-direnv (already enabled), `.envrc` loads the shell on `cd`;
run `direnv allow` once per clone.
Enable the hooks once per clone: `git config core.hooksPath .githooks`.
The pre-commit hook checks formatting only; `just verify` remains the full gate.

## Layout

| Path | Role |
|---|---|
| `src/domain/` | Pure types, invariants, state machines. No I/O. |
| `src/app/` | Use cases; orchestrates the domain through ports. |
| `src/adapters/` | HTTP API, SQLite, sources, harnesses. All I/O. |
| `src/main.rs` | Wiring only: parse args, build adapters, start the app. |
| `tests/architecture.rs` | Fails if an inner layer imports outward. |

Dependencies point inward: `main -> adapters -> app -> domain`.

## Invariants

- `domain` and `app` never import `crate::adapters` or an I/O crate
  (`axum`, `sqlx`, `rusqlite`, `reqwest`). The architecture test enforces it.
- One Cargo package, one deliverable binary. Do not split crates in v1.
- `unsafe` is forbidden. `unwrap` is denied in production code; tests may use
  unwrap, expect and panic. Prefer typed errors with context.
- No business logic in `main.rs`; no I/O in `domain`.
- SQLite is owned by the daemon alone; clients go through the HTTP API.
- Secrets are read from the environment by reference; never log or commit one.
- Playbook config: `$ENV_VAR` only. Hooks and shell runners: environment
  variables only, never `{{...}}`. Agent prompts: validated `{{...}}` only.
- Parse, don't validate: an invalid Playbook must not exist in memory.

## Vocabulary

`GLOSSARY.md` is canonical. Use `Playbook`, `Run`, `Source`, `Candidate`,
`ResourceKey`, `StateFingerprint`, `Hydration`, `Harness`, `Workspace`,
`Correlation`, `Attempt`, `Cooldown`. The command is `ruche`, state lives in
`.ruche/`, the daemon URL is `$RUCHE_URL`.

## Working rules

- Run `just verify` before concluding a change; fix lints, do not silence them.
- New dependencies: mature, widely known crates only (stable, LLM-friendly).
- Keep modules deep: small public interfaces, implementation hidden.
- Do not create empty placeholder directories.

## Sub-agent delegation

One dedicated git worktree per parallel implementer, never a shared checkout.
Never use `--no-verify`: hooks and `just verify` are the gate. Report
out-of-scope findings instead of patching symptoms in the wrong layer. Merge
implementer branches sequentially, run `just verify` after each, then remove
the worktrees.

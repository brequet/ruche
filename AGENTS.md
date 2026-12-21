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
- `cargo run -- serve [--config config.yaml] [--playbooks playbooks]
  [--state-dir .ruche] [--port 7420]` — start the Daemon, sole owner of
  `.ruche/`.
- `cargo run -- link [--from <FROM>] <RESOURCE_KEY> <RESOURCE_KEY>` — record
  a Correlation between two resource keys. With `--from`, or with
  `$RUCHE_RESOURCE_KEY` set, only the linked key is positional.
- `cargo run -- runs [--resource <RESOURCE_KEY>] [--playbook <NAME>]` — list
  Runs recorded by the Daemon.
- `cargo run -- run-summary <RUN_ID>` — print one Run in detail.
- `cargo run -- run <PLAYBOOK> --resource <RESOURCE_KEY> [--json]` — start a
  Run of one Playbook against one ResourceKey on demand.
- `cargo run -- cancel <RUN_ID> [--json]` — cancel an active Run.
- `cargo run -- reset-budget <PLAYBOOK> --resource <RESOURCE_KEY> [--json]` —
  reset one resource's Run budget for a Playbook.
- `cargo run -- reload [--json]` — reload Playbooks from the Daemon's
  Playbooks directory.
- `cargo run -- preview [--config config.yaml] [--state-dir .ruche]
  [--show-prompt] <playbooks...>` — poll Sources once and print each
  Candidate's decision read-only, without starting Runs.

`link`, `runs`, `run-summary`, `run`, `cancel`, `reset-budget` and `reload` are
CLI clients:
they call the Daemon API through `$RUCHE_URL` and fail fast when it is down.
`schema` and `validate` run without a Daemon. `preview` asks a reachable
Daemon for its canonical state directory (`GET /api/state`): it reads history
over the API when that directory matches `--state-dir`, and otherwise reads
the selected directory offline, including committed WAL data, without
mutating it. On SIGINT/SIGTERM, `serve` cancels an in-flight Harness Run;
shell hooks and `runner: shell` bodies still finish or reach their shell
timeout. On Unix, SIGHUP reloads Playbooks without stopping the Daemon.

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

## Configuration

`config.yaml` (published by `ruche schema --target config`) declares the
agent identity, the Sources, the local repositories and the global limits.
String values such as the persona, URLs, tokens, repository paths and the
default shell may reference the environment as `$NAME` or `${NAME:-default}`;
references are resolved at load time and a missing variable fails the load.
A Jira Cloud Source authenticates over HTTP Basic with the account email and
an API token, so it sets `email` and `token` separately:

```yaml
sources:
  jira:
    url: "https://your-domain.atlassian.net"
    email: "$JIRA_EMAIL"
    token: "$JIRA_API_TOKEN"
    poll_interval: 60s
```

The token is never logged. `identity.persona` is required. In v1 the Daemon
runs one Run at a time: `limits.max_concurrent_runs` must be `1` (any other
value is rejected when the configuration is parsed), while
`limits.max_runs_per_resource` defaults to `10` and is enforced by the trigger
policy.

Shell steps, including hooks, always run as `<interpreter> -c <script>` inside
the Run's Workspace. `limits.default_shell` defaults to `sh`, which is present
on Unix. Windows does not provide a POSIX shell by default, so a Windows
deployment must set `limits.default_shell` to a real interpreter, for example
`powershell.exe` (Windows PowerShell 5.1) or `pwsh` when PowerShell 7 is
installed, and write every hook and `runner: shell` body in that interpreter's
syntax. A Playbook may override the interpreter with `shell_interpreter`.
Agent prompts are rendered by Ruche and stay interpreter-independent.

## Invariants

- `domain` and `app` never import `crate::adapters` or an I/O crate
  (`axum`, `sqlx`, `rusqlite`, `reqwest`, `tokio`, `process_wrap`). The
  architecture test enforces it.
- One Cargo package, one deliverable binary. Do not split crates in v1.
- `unsafe` is forbidden. `unwrap` is denied in production code; tests may use
  unwrap, expect and panic. Prefer typed errors with context.
- No business logic in `main.rs`; no I/O in `domain`.
- SQLite is owned by the daemon alone; clients go through the HTTP API.
- Secrets are read from the environment by reference; never log or commit one.
- Playbook config: `$ENV_VAR` only. Hooks and shell runners: environment
  variables only, never `{{...}}`. Agent prompts: validated `{{...}}` only.
- Parse, don't validate: an invalid Playbook must not exist in memory.
- A Run whose Harness is stopped by Daemon shutdown is recorded as
  `Interrupted`, not `Cancelled`: a stop is retryable, while `Cancelled` is
  reserved for a human decision (`POST /api/runs/:id/cancel`). The stop reason
  lives on the `CancellationToken` and the first reason wins.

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

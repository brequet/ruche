# Ruche

Ruche is a single-binary, hexagonal Playbook orchestrator for agentic
engineering. It polls read-only Sources, turns each observed resource into a
Candidate, decides from the ResourceKey and StateFingerprint whether to start a
Run, and drives that Run through an `opencode` Harness or a deterministic
`shell` Runner. The Daemon (`ruche serve`) owns `.ruche/` and its SQLite state;
CLI clients call it over `$RUCHE_URL`.

## Architecture

Dependencies point inward: `main -> adapters -> app -> domain`.

- `src/domain/` — pure types, invariants, trigger policy and templates. No I/O.
- `src/app/` — use cases: orchestration, Hydration, and the Ports the inner
  layers own.
- `src/adapters/` — all I/O: HTTP API, SQLite, Sources, Harness and shell
  Adapters, Workspace preparation, CLI.
- `src/main.rs` — wiring only: parse arguments, build Adapters, start the app.
- `tests/architecture.rs` — fails if an inner layer imports outward.

## Prerequisites

- Rust 1.95.0, pinned in `rust-toolchain.toml`. Either:
  - Nix: `nix develop` loads the dev shell with Rust 1.95.0, clippy, rustfmt,
    just and the C compiler. With direnv + nix-direnv, run `direnv allow` once
    per clone.
  - rustup: the pinned toolchain and its components are installed from
    `rust-toolchain.toml` on the first `cargo` command.
- `opencode` on `PATH` for Playbooks with `runner: opencode`. Playbooks with
  `runner: shell` need an interpreter (`sh` by default; on Windows set
  `limits.default_shell`, for example `powershell.exe` or `pwsh`).
- A C compiler for the bundled SQLite build (included in the Nix dev shell).

## Build and install

```sh
git clone git@github.com:brequet/ruche.git
cd ruche
nix develop          # or use rustup
cargo build --release
# binary: target/release/ruche, or install it on PATH:
cargo install --path .
```

Enable the formatting pre-commit hook once per clone:

```sh
git config core.hooksPath .githooks
```

`just verify` runs formatting, clippy, tests and doctests. GitHub Actions CI
runs the same checks on Ubuntu plus a `cargo check --all-targets` on Windows.

## Quickstart

Build and install first so `ruche` is on `PATH`. Create `config.yaml`:

```yaml
identity:
  persona: ruche-bot

limits:
  max_concurrent_runs: 1
```

Create `playbooks/triage.md`:

```markdown
---
name: triage
runner: opencode
on:
  - source: cron
    schedule: "0 * * * *"
max_attempts: 2
cooldown: 1h
timeout: 30m
---
# Triage

You are {{persona}}. Review open work and summarize the next actions.

{{context.hydrated}}
```

Cron schedules are evaluated in UTC. `{{...}}` placeholders are validated and
allowed only in `runner: opencode` prompts; Hooks and `runner: shell` bodies
read `$EVENT_*` and `$RUCHE_*` environment variables only. Sources (Jira and
GitLab) and `repos` are optional; see [`examples/config.yaml`](examples/config.yaml)
and [`examples/playbooks/`](examples/playbooks/) for a full Jira + GitLab
setup with `$ENV_VAR` secret references.

Check the files offline:

```sh
ruche validate config.yaml playbooks/
```

Poll Sources once and inspect the decision and rendered prompt, read-only:

```sh
ruche preview --config config.yaml --show-prompt playbooks/triage.md
```

Start the Daemon:

```sh
ruche serve --config config.yaml --playbooks playbooks --state-dir .ruche --port 7420
```

The Daemon binds `127.0.0.1:7420` (change it with `--port`), logs the URL it
listens on, and injects that URL into every Run as `$RUCHE_URL`. It is the
sole owner of `.ruche/`: SQLite, the Daemon lock and per-Run Workspaces under
`.ruche/runs/<run_id>/`. `.ruche/` is gitignored; never commit it, and let only
the Daemon write it. Stop the Daemon with `Ctrl+C` (`SIGINT`) or `SIGTERM`: an
in-flight Harness Run is recorded as `Interrupted`.

## CLI cheat sheet

| Command | Purpose |
|---|---|
| `ruche schema [--target playbook\|config]` | Print the JSON Schema of Playbook frontmatter or `config.yaml`. Offline. |
| `ruche validate <paths...>` | Check Playbook files and `config.yaml` offline; exits non-zero on failure. |
| `ruche preview [--config config.yaml] [--state-dir .ruche] [--show-prompt] <playbooks...>` | Poll Sources once and print each Candidate's decision read-only, without starting Runs or writing `.ruche/`. Reads live history when a reachable Daemon owns the same state directory, otherwise reads the selected directory offline. |
| `ruche serve [--config config.yaml] [--playbooks playbooks] [--state-dir .ruche] [--port 7420]` | Start the Daemon: poll Sources, run Playbooks and serve the loopback HTTP API. |
| `ruche link [--from <FROM>] [--json] <RESOURCE_KEY> <RESOURCE_KEY>` | Record a Correlation between two ResourceKeys. With `--from` or `$RUCHE_RESOURCE_KEY`, only the linked key is positional. |
| `ruche runs [--resource <RESOURCE_KEY>] [--playbook <NAME>] [--json]` | List Runs stored by the Daemon. |
| `ruche run-summary [--json] [--transcript] <RUN_ID>` | Print one Run in detail, including its Harness session and usage; `--transcript` adds the bounded Run transcript. |
| `ruche run <PLAYBOOK> --resource <RESOURCE_KEY> [--json]` | Start a Run of one Playbook against one ResourceKey on demand. |
| `ruche cancel <RUN_ID> [--json]` | Cancel an active Run; it ends `Cancelled` and is not retried. |
| `ruche reset-budget <PLAYBOOK> --resource <RESOURCE_KEY> [--json]` | Reset one resource's Run budget and consecutive-interruption streak for a Playbook. |
| `ruche reload [--json]` | Re-read and validate Playbooks from the Daemon's Playbooks directory. |

`link`, `runs`, `run-summary`, `run`, `cancel`, `reset-budget` and `reload` are
CLI clients:
they call the Daemon HTTP API through `$RUCHE_URL` (default
`http://127.0.0.1:7420`) and fail fast when the Daemon is down. On Unix,
`SIGHUP` makes the running Daemon reload its Playbooks without stopping.

## Documentation

- [`GLOSSARY.md`](GLOSSARY.md) — canonical product and architecture vocabulary.
- [`SECURITY.md`](SECURITY.md) — trust boundaries, enforced controls and
  operator obligations.
- [`AGENTS.md`](AGENTS.md) — contributor rules and invariants.

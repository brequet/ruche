# Glossary

Canonical vocabulary for Ruche. Code identifiers, docs, commits and UI use
these terms. A word listed under *Avoid* must not be introduced as a synonym.

## Product

### ruche
The product and the command-line binary. Lowercase in code and commands
(`ruche link`, `$RUCHE_URL`); "Ruche" is fine at the start of a sentence.
Avoid: factory, sam-factory, planche, board.

### `.ruche/`
Runtime directory at the project root: SQLite database, daemon lock, per-run
workspaces. Gitignored and daemon-owned; never committed.
Avoid: `.factory/`, `data/`, `state/`.

### `$RUCHE_URL`
Base URL of the local daemon, injected into every Run by the daemon. CLI
subcommands use it to reach the API; defaults to `http://127.0.0.1:<port>`.
Avoid: `$FACTORY_URL`, `$RUCHE_HOST`.

## Orchestration

### Playbook
A Markdown file with YAML frontmatter declaring when a Run fires and what it
does: source and typed predicates, runner, hooks, limits, prompt or shell
script. One file, one Playbook, one `name`.
Avoid: recipe, recette, workflow, flow, job definition.

### Run
One execution of a Playbook against one resource. A Run owns its state machine
and ends in exactly one terminal state. Identified by `run_id`.
Avoid: job, task, execution, invocation.

### Source
Read-only adapter that observes an external system (Jira, GitLab, cron) and
returns Candidates. It never writes to that system.
Avoid: connector, integration, provider, plugin, trigger source.

### Candidate
One resource observed by a Source during a poll: ResourceKey, StateFingerprint,
reasons, payload and hydrated context. Not a Run; the core decides whether to
start one. Exception: `$EVENT_*` is the stable external payload name in hook
and shell environments, and `{{event.*}}` in agent prompts; do not use `event`
anywhere else in Rust code.
Avoid: event, item, record.

### ResourceKey
Canonical, source-owned identity of a resource: `jira:SAM-123`,
`gitlab:mr:sam!42`, `cron:<playbook>`. Never hand-templated in a Playbook.
Avoid: concurrency key, external id, ref.

### StateFingerprint
Hash of the observed state that matters for triggering. Same fingerprint plus
a successful Run means skip; a new fingerprint starts a fresh Attempt count.
Avoid: updated_at cursor, version, etag, hash (alone).

### Hydration
Deterministic pre-fetch of context (past Runs, linked resources, ticket
history) injected into an agent prompt before the Harness starts. Done by the
orchestrator, never delegated to the agent.
Avoid: enrichment, context injection, RAG.

### Harness
The agent runtime that executes a prompt: OpenCode first, then possibly Codex
or Claude Code. Hidden behind the execution port.
Avoid: agent runtime, engine, backend.

### Runner
The execution mode declared by a Playbook: `opencode` (a Harness) or `shell`
(deterministic, no LLM).
Avoid: executor, driver.

### Hook
Optional shell command in Playbook frontmatter, run around the main step:
`before`, `after_success`, `after_failure`. Receives environment variables
only.
Avoid: callback, middleware, lifecycle script.

### Workspace
Isolated directory for one Run, by default `.ruche/runs/<run_id>/`. Ruche does
not manage git worktrees in v1.
Avoid: worktree, sandbox, checkout.

### Correlation
Durable link between resources across systems, typically one Jira key to
several merge requests across repositories.
Avoid: mapping, link table, relation.

### Attempt
One try of a Playbook for a given ResourceKey and StateFingerprint, bounded by
`max_attempts`. A new fingerprint resets the count.
Avoid: retry (as a noun), try, iteration.

### Cooldown
Minimum delay before the same ResourceKey may start another Run; bounds polling
pressure and bot-to-bot loops.
Avoid: backoff, throttle, sleep.

## Architecture

### Port
A trait the inner layers own and the adapters implement.
Avoid: interface (in prose), SPI, contract.

### Adapter
An implementation of a Port that talks to the outside world.
Avoid: connector, plugin, driver.

### Daemon
The long-running `ruche serve` process. Sole owner of SQLite and the `.ruche/`
lock.
Avoid: server, service, backend.

### CLI client
A short-lived `ruche` subcommand that calls the daemon HTTP API (`link`, `runs`,
`run-summary`) and fails fast when the daemon is down.
Avoid: tool, utility, helper.

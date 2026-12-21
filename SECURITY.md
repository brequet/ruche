# Security

Ruche is a local orchestration binary for a trusted operator and trusted
Playbooks. This document separates the controls Ruche enforces from prompt
guidance that is not a security boundary, and states what v1 does not
guarantee.

## Trust model

The Daemon (`ruche serve`) runs as an operating-system user. `config.yaml`,
Playbooks, Hooks and the repositories they name are trusted operator input: a
Hook or `runner: shell` body can run arbitrary commands with the Daemon user's
privileges. Content fetched from Jira and GitLab is untrusted input that reaches
the agent prompt, and the agent's behavior is not a control surface.

## Enforced controls

### Curated subprocess environment

Ruche builds a curated environment for every shell step (Hook or `runner:
shell` body) and every Harness process instead of inheriting the Daemon's
environment. A subprocess receives:

- the `$RUCHE_*` variables injected by Ruche (`$RUCHE_RUN_ID`,
  `$RUCHE_PLAYBOOK`, `$RUCHE_RESOURCE_KEY`, `$RUCHE_ATTEMPT`, `$RUCHE_URL`);
- the `$EVENT_*` payload variables derived from the Candidate;
- only the baseline and allowlisted variables the environment policy permits.

Source credentials and every other Daemon secret are not inherited by shell
steps or the Harness unless explicitly allowlisted. There is no implicit
exception for the Harness: if `opencode` needs a model credential, allowlist
that variable deliberately or configure the Harness through its own
configuration file. Avoid giving Source credentials to Playbooks; a Playbook
should not need them.

### Workspace boundary

Each Run has its own Workspace, by default `.ruche/runs/<run_id>/`. Ruche
creates the directory before any Hook runs and uses it as the working
directory for shell steps and the Harness. When a Playbook declares
`workspace_template`, Ruche copies the template recursively: only regular files
and directories are copied, while symbolic links and special entries are
skipped so a template cannot smuggle a path outside the Workspace.

The Workspace is a per-Run working directory, not OS confinement. A process can
still address absolute paths, `..`, configured repositories and any other file
the Daemon user can access.

### Timeouts and stop handling

For a `runner: shell` Playbook, both its Hooks and its body use the Playbook
`timeout` when set, otherwise `limits.default_timeout_shell`. For an `opencode`
Playbook, Hooks use `limits.default_timeout_shell` and the Harness uses the
Playbook `timeout` or `limits.default_timeout_opencode`. When a deadline
passes, Ruche kills the whole process tree on Unix and Windows. On `SIGINT` or
`SIGTERM`, `ruche serve` cancels an in-flight
Harness Run and records it as `Interrupted`; shell Hooks and `runner: shell`
bodies finish or reach their shell timeout as the Daemon stops.

### Read-only Sources

The Jira, GitLab and cron Sources only observe. Jira sends search queries, the
GitLab Source sends read-only GraphQL query operations, and the cron Source is
local and stateless; none writes to an external system while polling. A Source
returns Candidates and the core decides whether to start a Run. This does not
constrain what a Harness or shell Playbook does afterwards with any credentials
it can access. Grant each Source token the least privilege the external system
supports for those reads and prefer a dedicated bot account.

### Loopback-bound HTTP API

The Daemon binds its HTTP API to `127.0.0.1` only (port 7420 by default, changed
with `--port`). The API has no authentication or authorization layer. Its
endpoints read Runs, trigger audits, state, schema, bounded Run transcripts
(`GET /api/runs/:id/transcript`) and Correlations (`GET /api/correlations`),
and they also change local state: `POST /api/playbooks/:name/run` starts a Run
of a loaded Playbook (running its Hooks, Runner body or Harness),
`POST /api/runs/:id/cancel` cancels an active Run,
`POST /api/playbooks/:name/reset-budget` resets a resource's Run budget,
`POST /api/reload` re-reads the Playbooks directory, and
`POST /api/correlations` records a Correlation.
Any process or local user that can reach the loopback port can call these
endpoints, including starting local Playbook execution. Do not port-forward,
proxy or expose the port; run the Daemon on a host and account you trust.

### Secrets by reference, never logged

Secrets are referenced by environment variable name, never stored in
`config.yaml` or Playbook frontmatter: string values use `$NAME` or
`${NAME:-default}`, resolved at load time, and a missing variable fails the
load. Hooks and `runner: shell` bodies read environment variables only; agent
prompts accept a fixed, validated set of `{{...}}` placeholders. Ruche does not
log Source tokens, and Source Adapters redact them from error messages. Load
secret values into the Daemon's environment from a secret manager before
`ruche serve`; never commit them or write them into a Playbook.

### Operator obligations

- Run the Daemon as a dedicated, unprivileged operating-system user, not as
  root and not as an account with unrelated access.
- Restrict filesystem permissions on `config.yaml`, Playbooks, repositories,
  secret sources and `.ruche/`. Run history and Workspaces in `.ruche/` can
  contain sensitive content.
- Keep the HTTP API loopback-only. Do not put a reverse proxy, tunnel or port
  forward in front of it; it has no authentication or TLS.
- Explicitly allowlist only the environment variables Run subprocesses need.
  Keep Source tokens out of Playbook environments.
- Review every Playbook, Hook and `workspace_template` before running it. A
  Playbook author has the Daemon user's privileges.
- Grant Source tokens the least privilege available and review what the agent
  is allowed to do in Jira, GitLab and your repositories.

## Prompt guidance is not a security boundary

- **Untrusted ticket and merge request content.** Titles, descriptions,
  comments, branch names and other fields fetched by a Source reach the agent
  prompt through `{{event.*}}` and `{{context.hydrated}}`. Ruche validates the
  placeholders and renders single-pass, but it does not sanitize or escape
  their values. A ticket or comment can contain instructions that look like
  prompt guidance (prompt injection). Instructions in a Playbook body are
  guidance to a non-deterministic agent, not an enforcement mechanism; do not
  rely on the agent ignoring malicious content because the prompt says so.
- **The agent's own commands and edits.** A Harness runs as a subprocess with
  the Daemon user's privileges. Prompt rules such as "do not modify Jira" or
  "stay in the Workspace" are guidance, not controls. The agent's commands and
  edits can reach anything that user can reach, including the network, the
  configured repositories and `.ruche/`. If a control must hold, enforce it
  outside Ruche (a dedicated account, restricted credentials, filesystem
  permissions, OS-level isolation or network policy) or do not grant the
  capability.

## Not guaranteed in v1

- **No OS sandbox or containers.** Ruche does not run shell steps or the
  Harness in a sandbox, container, namespace, chroot or seccomp profile. A
  Workspace is a directory, not a filesystem or process jail.
- **Protection from hostile local users.** The HTTP API has no authentication
  and `.ruche/` relies on normal filesystem permissions. Another local process
  or user with access to the host can call the API or read and write whatever
  their permissions allow.
- **Multi-tenant isolation.** One Daemon, one `config.yaml`, one identity and
  one `.ruche/` lock serve one trusted operator. Do not use one Daemon to
  isolate mutually distrusting tenants or Playbooks.
- **Network egress restriction.** Neither shell steps nor the Harness are
  firewalled, proxied or denied outbound network access; the agent can reach
  whatever the host network allows.
- **Authenticated API.** The loopback HTTP API has no authentication,
  authorization or TLS. Binding to loopback limits reachability, not local
  access.
- **More than one concurrent Run.** v1 accepts only
  `limits.max_concurrent_runs: 1` and runs one Run at a time. There is no
  coordination between multiple Daemons sharing repositories, Workspaces or
  credentials; do not run concurrent Daemons against the same repositories or
  state.

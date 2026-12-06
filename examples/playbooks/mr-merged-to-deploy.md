---
name: mr-merged-to-deploy
runner: shell
shell_interpreter: bash
on:
  - source: gitlab.mr
    group: $GITLAB_GROUP
    state: merged
    lookback_window: 24h
max_attempts: 1
cooldown: 30m
timeout: 15m
---
#!/usr/bin/env bash
set -euo pipefail

printf 'merged %s (%s -> %s)\n' \
  "$EVENT_KEY" "$EVENT_SOURCE_BRANCH" "$EVENT_TARGET_BRANCH"
printf 'url: %s\n' "$EVENT_URL"
printf 'reasons: %s\n' "$EVENT_REASONS"
printf 'run: %s attempt %s\n' "$RUCHE_RUN_ID" "$RUCHE_ATTEMPT"

# Replace this with the real deployment command. Hooks and shell runners read
# environment variables only; a template expression here would be rejected.

---
name: pre-refinement
runner: opencode
on:
  - source: cron
    # Cron schedules are evaluated in UTC. Day names avoid the mismatch between
    # POSIX weekday numbers (1 = Monday) and the cron crate's (1 = Sunday).
    schedule: "0 9 * * MON"
max_attempts: 2
cooldown: 6h
timeout: 45m
---
# Weekly pre-refinement

You are {{persona}}. Prepare the next refinement session.

- Trigger: {{event.key}}
- Why now: {{event.reasons}}

## Context

{{context.hydrated}}

## Instructions

1. Review the repositories listed above and the open Jira tickets you can see.
2. Group tickets that should be refined together and flag missing acceptance
   criteria, dependencies and unknowns.
3. Write the agenda as a Markdown note under `pre-refinement/` in the first
   repository, named after today's date.
4. Do not modify application code, Jira or GitLab.

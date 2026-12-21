---
name: maintain-mr
runner: opencode
on:
  - source: gitlab.mr
    group: $GITLAB_GROUP
    state: opened
    match_persona: true
    conditions:
      - pending_threads
      - ci_failed
      - merge_conflict
max_attempts: 3
cooldown: 5m
timeout: 45m
session_reuse: true
---
# Maintain {{event.key}}

You are {{persona}}. Keep this merge request mergeable and moving.

- Merge request: {{event.key}}
- Title: {{event.title}}
- URL: {{event.url}}
- Branches: {{event.source_branch}} -> {{event.target_branch}}
- Why now: {{event.reasons}}

## Merge request context

{{context.hydrated}}

## Instructions

1. Address every unresolved human thread listed above. Answer questions and
   fix the code they point at.
2. If CI failed, reproduce the failure and fix it before handling review
   comments.
3. If the branch conflicts with `{{event.target_branch}}`, rebase and resolve
   the conflict.
4. Push the fixes and reply in each thread with a `[{{persona}}]` prefix so the
   thread counts as settled.
5. If a condition cannot be fixed safely, explain what you tried in a merge
   request note.

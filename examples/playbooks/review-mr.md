---
name: review-mr
runner: opencode
on:
  - source: gitlab.mr
    group: $GITLAB_GROUP
    state: opened
    labels: ["ruche::review"]
max_attempts: 2
cooldown: 10m
timeout: 45m
session_reuse: false
---
# Review {{event.key}}

You are {{persona}}. Review this merge request and leave the repository and
GitLab untouched.

- Merge request: {{event.key}}
- Title: {{event.title}}
- URL: {{event.url}}
- Branches: {{event.source_branch}} -> {{event.target_branch}}
- Why now: {{event.reasons}}

## Merge request context

{{context.hydrated}}

## Instructions

1. Read the merge request context and inspect the local repository without
   changing it.
2. Look for correctness bugs, risky changes and missing tests.
3. Write the review report to `review-report.md` in the workspace, with a
   summary, findings ordered by severity and concrete file and line references.
4. Do not edit tracked files, commit, push, comment on the merge request or
   change labels. Only the local report file may be written.

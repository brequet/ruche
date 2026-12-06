---
name: implement-ticket
runner: opencode
on:
  - source: jira
    jql: 'project = $JIRA_PROJECT_KEY AND statusCategory != Done ORDER BY created ASC'
max_attempts: 3
cooldown: 10m
timeout: 1h
---
# Implement {{event.key}}

You are {{persona}}. Implement the Jira ticket below in the local repository
that owns it.

- Key: {{event.key}}
- Title: {{event.title}}
- URL: {{event.url}}
- Why now: {{event.reasons}}

## Ticket context

{{context.hydrated}}

## Instructions

1. Read the ticket and every comment above before changing anything.
2. Identify the repository that owns the work. If none is obvious, stop and
   explain what is missing instead of guessing.
3. Implement the change and run the relevant tests.
4. Commit on a branch named after the ticket key and open a merge request whose
   title starts with `[{{persona}}]` and links the ticket URL.
5. Comment the merge request URL on the ticket, prefixed with `[{{persona}}]`.

Do not close the ticket: a human reviews the merge request.

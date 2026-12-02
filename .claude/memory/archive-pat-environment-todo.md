---
name: archive-pat-environment-todo
description: Open security TODO — move ARCHIVE_PAT into a GitHub environment once anyone besides the owner gets push access
metadata:
  type: project
---

Deferred security fix, documented in the `TODO(security)` comment above `ARCHIVE_PAT` in `.github/workflows/daily.yml` (Handle failure step env).

**Why:** the owner accepted the zizmor auditor finding `secrets-outside-env` on 02-12-2026 because they are the only one with push access.

**How to apply:** when collaborators, teams or apps get push access to the repo, or the user mentions adding people, raise this TODO and apply the fix described in that comment.

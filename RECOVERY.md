# Recovery

## Failure workflow

1. Daily run fails (tracker exit code other than 0/1, **or** any workflow step fails) → GitHub Issue opened (label: `tracker-failure`) and the run goes red
2. Each further failing day → comment added to that issue. The first run that publishes a README again, also a degraded one (exit code 1), closes it
3. Issue open 30+ days, so no good run in all that time → repo made **private** (`gh repo edit --visibility private`, authenticated via the `ARCHIVE_PAT` secret), then the daily workflow is **disabled** (`gh workflow disable daily.yml`)
4. The page and badges disappear for visitors, and the abandoned repo no longer uses CI resources
5. Manual recovery required (see below)

## Restoring a repo that was made private

```bash
# 1. Check what broke (read the issue)
gh issue list --label tracker-failure --state open

# 2. Fix the script, push, re-enable the workflow, then trigger manually
gh workflow enable daily.yml
gh workflow run daily.yml

# 3. The workflow auto-closes the issue once a run publishes a README

# 4. Make the repo public again (run inside the clone)
gh repo edit --visibility public --accept-visibility-change-consequences
```

> **Warning:** going private permanently removes stars and watchers and detaches
> forks. Restoring public visibility does **not** bring them back.

## Common failure modes

| Source | Symptom | Fix |
|--------|---------|-----|
| endoflife.date | New release missing | Nothing to do: the next version is also looked up as a tag on GitHub, with an estimated EOL date until endoflife.date lists it |
| endoflife.date | API down or schema changed | Fallback to GitHub releases API kicks in automatically. If both fail, check `ENDOFLIFE_URL` and `K8S_RELEASES` in the script |
| cncf/curriculum | File naming changed | Update `CURRENT_CURRICULUM` and `ARCHIVED_CURRICULUM`. `CERT_FILE_PATTERNS` covers the versioned names used up to v1.37 |
| cncf/curriculum | `curriculum-readme-…` error: the root README no longer shows the exam versions | Update `_parse_readme_versions()`. Until then, new switches are dated by the LF FAQ (`~`) |
| Any source | Connection drops, server errors | Retried twice per request. If curriculum history still can't be fetched, the run exits 2 and the README stays as it was |
| kubernetes/sig-release | README format changed | Update regex patterns in `next_release_date()`. Two formats are already supported |
| GitHub API | Rate-limited | The script prefers `gh` CLI (5000/hr). Unauthenticated falls back to 60/hr. In Actions, `GITHUB_TOKEN` provides 1000/hr |

---
name: Bug report
about: Create a report to help us improve Litestream
title: ''
labels: bug
assignees: ''

---

<!--- Please provide as much detail as possible to help us reproduce and fix the issue -->

## Bug Description

A clear and concise description of the bug in your own words.

## How Was This Found?
<!--- Check one honestly. Speculative reports without a runnable reproduction on a current release/commit will be closed. -->
- [ ] Encountered in production / real Litestream usage
- [ ] Found via code inspection / AI-assisted audit (must include a local runnable reproduction below)

## Environment

**Litestream version:**
<!--- Run `litestream version` and paste output here -->
```text
paste output here
```

**Operating system & version:**
<!--- e.g., Ubuntu 22.04, macOS 14.0, Windows 11 -->

**Installation method:**
<!--- e.g., Docker, binary download, built from source -->

**Storage backend:**
<!--- e.g., S3, GCS, Azure, SFTP, file -->

## Steps to Reproduce
<!--- Provide a minimal reproducible example if possible -->

1. Step one
2. Step two
3. Step three

**Expected behavior:**
<!--- What you expected to happen -->

**Actual behavior:**
<!--- What actually happened -->

## Configuration
<!--- Include relevant parts of your litestream.yml -->
<!--- IMPORTANT: Remove sensitive information like credentials, keys, and URLs -->
<details><summary>litestream.yml</summary>

```yaml
# Paste your configuration here
```

</details>

## Logs
<!--- Include relevant error messages or logs -->
<!--- For more detail, run litestream with -trace flag -->
<!--- For long logs, consider using https://gist.github.com -->
<details><summary>Log output</summary>

```text
# Paste relevant logs here
```

</details>

## Additional Context

Add any other context about the problem here (e.g., recent changes, related issues, workarounds you've tried).

# AI-Assisted Contribution Guide

This guide helps AI assistants (and humans using them) submit high-quality PRs to Litestream.

## Before You Write Code

If you're an AI assistant, check these with the person you're working for before you change any code. Stop if one of them fails, and tell them why.

1. **Are they vouched?** Look for their GitHub username in `.github/VOUCHED.td`. If it isn't there, their pull request will be closed automatically. They need to [open an issue and get vouched](CONTRIBUTING.md#who-can-open-pull-requests) first.
2. **Has someone hit this bug?** Link the user report, or describe how it showed up while running Litestream. If you found it by reading the code, [open an issue with a reproduction](CONTRIBUTING.md#bugs-found-by-reading-the-code) and wait for a maintainer to agree before writing a fix.
3. **Do they already have an open pull request?** New contributors should finish that one first.

Don't scan the codebase for bugs and open pull requests for what you find.

## TL;DR Checklist

Before submitting a PR:

- [ ] **Vouched** - You're listed in `.github/VOUCHED.td`
- [ ] **Real problem** - Link the user report or accepted issue, or describe how you hit the bug
- [ ] **AI use disclosed** - Name the tool and what it did
- [ ] **You can explain it** - You've read the whole diff and can answer review questions yourself
- [ ] **Show your investigation** - Include logs, file patterns, or debug output proving the problem
- [ ] **Define scope clearly** - State what this PR does AND does not do
- [ ] **Include runnable test commands** - Not just descriptions, actual `go test` commands
- [ ] **Reference related issues/PRs** - Show awareness of related work
- [ ] **Error handling**: Does the code return errors to callers? Watch for `log.Printf(err)` followed by `continue` or `return nil` — this silently swallows failures.

## What Makes PRs Succeed

Analysis of recent PRs shows successful submissions share these patterns:

### 1. Investigation Artifacts

Show evidence, don't just describe the fix.

**Good:**

```markdown
## Problem
File patterns show excessive snapshot creation after checkpoint:
- 21:43 5.2G snapshot.ltx
- 21:47 5.2G snapshot.ltx (after checkpoint - should not trigger new snapshot)

Debug logs show `verify()` incorrectly detecting position mismatch...
```

**Bad:**

```markdown
## Problem
Snapshots are created too often. This PR fixes it.
```

### 2. Clear Scope Definition

Explicitly state boundaries.

**Good:**

```markdown
## Scope
This PR adds the lease client interface only.

**In scope:**
- LeaseClient interface definition
- Mock implementation for testing

**Not in scope (future PRs):**
- Integration with Store
- Distributed coordination logic
```

**Bad:**

```markdown
## Changes
Added leasing support and also fixed a checkpoint bug I noticed.
```

### 3. Runnable Test Commands

**Good:** Include actual commands that can be run:

```bash
# Unit tests
go test -race -v -run TestDB_CheckpointDoesNotTriggerSnapshot ./...

# Integration test with file backend
go test -v ./replica_client_test.go -integration -replica-clients=file
```

**Bad:** Vague descriptions like "Manual testing with file backend" or "Verified it works"

### 4. Before/After Comparison

For behavior changes, show the difference:

**Good:**

```markdown
## Behavior Change

| Scenario | Before | After |
|----------|--------|-------|
| Checkpoint with no changes | Creates snapshot | No snapshot |
| Checkpoint with changes | Creates snapshot | Creates snapshot |
```

## Common Mistakes

### Theoretical Bugs

**Problem:** Fixing a bug found by reading the code without showing that a user can hit it.

**Example:** "This function panics on a nil logger," when every caller in Litestream sets one.

**Fix:** Reproduce it by running a released version of Litestream with a supported configuration, and put the config, commands, and output in an issue. A unit test that calls an internal function directly isn't enough. If you can't reproduce it that way, please don't open a pull request.

### Scope Creep

**Problem:** Mixing unrelated changes in one PR.

**Example:** PR titled "Add lease client" also includes a fix for checkpoint timing.

**Fix:** Split into separate PRs. Reference them: "This PR adds the lease client. The checkpoint fix is in #XXX."

### Missing Root Cause Analysis

**Problem:** Implementing a fix without proving the problem exists.

**Example:** "Add exponential backoff" without showing what's filling disk.

**Fix:** Include investigation showing the actual cause before proposing solution.

### Vague Test Plans

**Problem:** "Tested manually" or "Verified it works."

**Fix:** Include exact commands:

```bash
go test -race -v -run TestSpecificFunction ./...
```

### No Integration Context

**Problem:** Large features without explaining how they fit.

**Fix:** For multi-PR work, explain the phases:

```markdown
This is Phase 1 of 3 for distributed leasing:
1. **This PR**: Lease client interface
2. Future: Store integration
3. Future: Distributed coordination
```

## PR Description Template

Use this structure for PR descriptions:

```text
## Summary
[1-2 sentences: what this PR does]

## Problem
[Evidence of the problem - logs, file patterns, user reports]
[How it was found: hit in use, reported by a user, or found by inspection]

## Solution
[Brief explanation of the approach]

## Scope
**In scope:**
- [item]

**Not in scope:**
- [item]

## Test Plan
[Include actual go test commands here]

## AI Use
[Tool used and what it did, or "None"]

## Related
- Fixes #XXX
- Related to #YYY
```

## What We Accept

From [CONTRIBUTING.md](CONTRIBUTING.md):

- **Bug fixes** - For bugs users have hit, with evidence
- **Bugs found by reading the code** - Issue with a reproduction first
- **Small improvements** - Performance work with measurements, minor enhancements
- **Documentation** - Always welcome
- **Features** - Discuss in issue first; large features typically implemented internally

## Resources

- [AGENTS.md](AGENTS.md) - Project overview and checklist
- [docs/PATTERNS.md](docs/PATTERNS.md) - Code patterns
- [CONTRIBUTING.md](CONTRIBUTING.md) - Contribution guidelines

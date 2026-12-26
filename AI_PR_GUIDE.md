# AI-Assisted Contribution Guide

This guide sets the bar for AI assistants (and humans using them) submitting issues or PRs to Litestream.

## Before You Write Code (Hard Gate)

If you are an AI agent — or a contributor who has not personally hit the bug in production — **verify every item below locally before opening a PR**. Submissions that skip this bar will be closed without review:

1. **Prove the bug can actually be encountered**: Run Litestream/SQLite locally and produce a minimal, runnable reproduction that fails on `main`. Theoretical bugs found only by reading code are not enough — if you have not observed it in real usage, state that honestly and prove reachability with a runnable test or script.
2. **Prove your fix solves it**: Include the exact commands showing the reproduction failing before the patch and passing after (`go test -race`, plus `-tags vfs` for VFS changes and `-tags integration` where relevant).
3. **Prove zero performance penalties**: Confirm your change does not add extra allocations, extra `stat`/disk/network I/O, or lock contention on hot paths (`DB.Sync`, `VFSFile.ReadAt`/`WriteAt`, monitor/compaction loops). Include `go test -bench` or measured before/after numbers when touching hot paths.
4. **Prove no unrequested features or scope creep**: Keep the PR strictly scoped to the bug. Do not introduce new config options, CLI flags, APIs, or speculative abstractions unless approved in an issue first.
5. **Prove the code stays simple and maintainable**: Reuse existing helpers and state. Do not add one-off wrapper functions, redundant variables, or complex state machines that make the codebase harder to understand or maintain.
6. **Human accountability and AI disclosure**: Disclose which AI tools were used and what they did. A human must read the entire diff and be able to explain and defend every line without delegating review answers back to an agent.

## TL;DR Checklist

Before submitting a PR:

- [ ] **Discovery context stated** - Say honestly whether this was hit in production/real usage or found via code inspection
- [ ] **Locally reproduced before fix** - Runnable test or command proving the bug occurs on `main`
- [ ] **Verified fixed after** - Exact `go test -race` commands passing after your change
- [ ] **No performance penalty** - Verified no hot-path regressions (benchmarks/measurements included if touching hot paths)
- [ ] **No unrequested features** - Minimal scope, no unapproved flags/config/APIs
- [ ] **Simple & maintainable** - Reuses existing code; no unnecessary wrappers or extra complexity
- [ ] **AI disclosed & human-reviewed** - Tool usage named; human read and can explain every line
- [ ] **Error handling**: Returns errors to callers — no `log.Printf(err)` followed by `continue` or `return nil`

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

### Speculative / Code-Inspection Bugs Without Proof

**Problem:** Pointing an AI agent at the repository, spotting a theoretical edge case, and opening a PR without proving a user or real SQLite workload can trigger it.

**Fix:** Run Litestream/SQLite locally to prove reachability on `main` first. State clearly in the issue/PR that it was found via code inspection, include the failing reproduction, and confirm whether it affects real workloads before proposing complex code.

### Performance Regressions & Unnecessary Complexity

**Problem:** Adding extra `os.Stat` calls, remote fetches, buffer allocations, or single-use wrapper helpers on hot paths to guard against an edge case.

**Fix:** Measure hot-path impact, reuse existing variables and helpers, and keep the diff as small and readable as possible.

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

## Discovery Context
- [ ] Encountered in production / real usage
- [ ] Found via code inspection / AI audit (local runnable reproduction included below)

## Problem & Reproduction
[Exact steps/test proving the bug occurs on main, with observed failure output]

## Solution & Maintainability
[Brief explanation of the minimal approach and why it keeps the code simple]

## Performance Impact
[Confirm no hot-path regressions; include benchmark/measurement output if touching Sync, ReadAt/WriteAt, or monitor loops]

## Scope
**In scope:**
- [item]

**Not in scope:**
- [item]

## AI Use
[Name any AI tools used and what they did, or "None"]

## Test Plan
[Include actual runnable go test -race commands and output summary]

## Related
- Fixes #XXX
```

## What We Accept

From [CONTRIBUTING.md](CONTRIBUTING.md):

- **Bug fixes** - Welcome, especially with evidence
- **Small improvements** - Performance, code cleanup
- **Documentation** - Always welcome
- **Features** - Discuss in issue first; large features typically implemented internally

## Resources

- [AGENTS.md](AGENTS.md) - Project overview and checklist
- [docs/PATTERNS.md](docs/PATTERNS.md) - Code patterns
- [CONTRIBUTING.md](CONTRIBUTING.md) - Contribution guidelines

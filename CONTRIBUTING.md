# Contributing to Litestream

Thank you for your interest in contributing to Litestream! We value community contributions and appreciate your help in making Litestream better.

## Types of Contributions We Accept

### ✅ We Encourage and Accept

- **Bug fixes and patches**: If you've found a bug and have a fix, we welcome your contribution
- **Security vulnerability reports**: Please report security issues responsibly (see Security section below)
- **Documentation improvements**: Help make our docs clearer and more comprehensive
- **Testing and feedback**: Report issues, test new features, and provide feedback
- **Small code improvements**: Performance optimizations, code cleanup, and minor enhancements

### ⚠️ Discuss First

- **Feature requests**: Please open an issue to discuss new features before implementing them
- **Large changes**: For significant modifications, please discuss your approach in an issue first

### ❌ Generally Not Accepted

- **Large external feature contributions**: Features carry a long-term maintenance burden. To reduce burnout and maintain code quality, we typically implement major features internally. This allows us to ensure consistency with the overall architecture and maintain the high reliability that Litestream users depend on for disaster recovery
- **Breaking changes**: Changes that break backward compatibility require extensive discussion

## AI-Assisted Contributions

We welcome AI-assisted bug fixes and small improvements, **provided they meet the same engineering bar as human-authored work**. We prioritize bugs affecting real users, and we close speculative or unverified AI PRs without review.

**Mandatory Requirements:**

- **Disclose AI use & own the diff** - Name any AI tools used and what they did. A human must read the entire diff and be able to explain every line in review.
- **Prove the bug is real locally** - State honestly whether this was encountered in real usage or found via code inspection. Run Litestream/SQLite locally and provide a runnable reproduction that fails on `main`.
- **Prove your fix works** - Include exact, runnable test commands (`go test -race`, plus `-tags vfs` for VFS changes) showing the bug failing before and passing after.
- **Prove no performance penalties** - Do not introduce hot-path allocations, extra disk/network I/O, or lock contention. Include benchmarks or measurements when touching hot paths (`Sync`, `ReadAt`, `WriteAt`, monitor loops).
- **No unrequested features or scope creep** - Keep the PR focused on one issue; do not add new flags, config options, or abstractions without an accepted issue.
- **Keep the code simple and maintainable** - Reuse existing helpers and state; do not add unnecessary wrappers or complexity that makes the codebase harder to understand or maintain.

**Resources:**

- [AI_PR_GUIDE.md](AI_PR_GUIDE.md) - Detailed guide with templates and examples
- [AGENTS.md](AGENTS.md) - Project overview for AI assistants

For an agent-assisted review, ask “Use litestream-review to review my changes.” It reviews PRs, commits, and local changes and applies fixes when requested. If automatic discovery is unavailable, load [.agents/skills/litestream-review/SKILL.md](.agents/skills/litestream-review/SKILL.md) directly. Benchmark execution requires approval.

For implementation, debugging, and test design, ask “Use litestream to investigate the WAL growth” or load [.agents/skills/litestream/SKILL.md](.agents/skills/litestream/SKILL.md). This skill contains the shared specialist workflows and links to the maintained guides in `docs/`. Use it from a Litestream checkout; copying the skill alone does not include those guides or the source it needs.

Antigravity, Codex, and OpenCode discover both skills in `.agents/skills`; Claude Code reads the same files through `.claude/skills`, a directory symlink. See the [Antigravity](https://antigravity.google/docs/skills), [Codex](https://developers.openai.com/codex/skills), [OpenCode](https://opencode.ai/docs/skills/), and [Claude Code](https://code.claude.com/docs/en/skills) discovery documentation. Maintain skill content only in `.agents/skills`.

The shared `litestream` workflows replace the former five Claude-only specialist agents and nine command names. Ask for the task in ordinary language or invoke `litestream` explicitly. For delegation, pass a general-purpose worker the checkout, task, and canonical skill/workflow paths; named subagent registration is host-specific. If a Windows checkout has symlinks disabled, Claude's automatic discovery through `.claude/skills` is unavailable; load the canonical `SKILL.md` paths above directly.

Project instructions live in `AGENTS.md`; Claude Code requires v2.1.277 or later to load it directly, with no project or ancestor `CLAUDE.md` override. See [Claude Code's instruction-loading rules](https://code.claude.com/docs/en/memory#agentsmd) for configuration exceptions.

## How to Contribute

### Reporting Bugs

Before reporting a bug:

1. Check the [existing issues](https://github.com/benbjohnson/litestream/issues) to avoid duplicates
2. Verify you're using the latest version of Litestream
3. Gather diagnostic information (OS, version, configuration, error messages)

When reporting a bug, please use our issue template and include:

- Your operating system and version
- Litestream version (`litestream version`)
- Relevant configuration (sanitized of sensitive data)
- Steps to reproduce the issue
- Expected vs actual behavior
- Any error messages or logs

### Submitting Pull Requests

1. **Fork the repository** and create a new branch from `main`
2. **Make your changes** following our code style (see Development section)
3. **Add or update tests** as appropriate
4. **Update documentation** if you're changing behavior
5. **Run tests and linters** locally:

   ```bash
   go test -v ./...
   go vet ./...
   go fmt ./...
   goimports -local github.com/benbjohnson/litestream -w .
   pre-commit run --all-files
   ```

6. **Submit a pull request** with a clear description of your changes

### Pull Request Guidelines

Your PR should:

- Have a clear, descriptive title
- Reference any related issues (e.g., "Fixes #123")
- Include tests for bug fixes and new features
- Pass all CI checks
- Have a focused scope (one bug fix or feature per PR)

## Development Setup

### Prerequisites

- Go 1.26.0 or later; see [go.mod](go.mod) for the selected toolchain
- CGO and a C compiler for race tests, `litestream-test`, and SQLite VFS/integration tests
- Git
- Pre-commit (optional but recommended): `pip install pre-commit`

### Building from Source

```bash
# Clone the repository
git clone https://github.com/benbjohnson/litestream.git
cd litestream

# Build the binary
go build ./cmd/litestream

# Run tests
go test -v ./...

# Install pre-commit hooks (recommended)
pre-commit install
```

### Code Style

- Follow standard Go conventions
- Use `gofmt` and `goimports` for formatting
- Run `go vet` and `staticcheck` for static analysis
- Keep functions focused and well-documented
- Add comments for exported types and functions

### Testing

- Write unit tests for new functionality
- Ensure existing tests pass before submitting PRs
- Integration tests require specific environment setup (see test files for details)

## Stability and Release Gating

### Stability Label

Issues that involve lockups, data corruption, or regressions in core replication are
labeled **`stability`**. These take priority over feature work.

### Release Requirements

Before tagging a new release:

- Zero open issues with the `stability` label
- Nightly CI must be green (`.github/workflows/nightly-stability.yml`)
- All PR CI checks pass including the LTX behavioral gate

### Core Replication Changes

PRs touching core replication, compaction, or WAL handling must pass the soak test
before merging:

```bash
# Build required binaries first (tests skip if these don't exist)
go build -o bin/litestream ./cmd/litestream
go build -o bin/litestream-test ./cmd/litestream-test

# Run the behavioral test suite
LOG_LEVEL=DEBUG go test -tags 'integration,soak' -run '^TestLTXBehavior($|_ProfileConfigIsolation$)' -short -v -timeout 15m ./tests/integration/
```

This verifies LTX files are the right size and frequency, snapshots aren't excessive,
and compaction timing is correct.

## Security

If you discover a security vulnerability, please:

1. **DO NOT** open a public issue
2. Use [GitHub private vulnerability reporting](https://github.com/benbjohnson/litestream/security/advisories/new), as described in [SECURITY.md](SECURITY.md)
3. Allow time for the issue to be addressed before public disclosure

## Code of Conduct

We expect all contributors to:

- Be respectful and inclusive
- Welcome newcomers and help them get started
- Focus on constructive criticism
- Respect differing viewpoints and experiences

## Getting Help

- **Documentation**: [litestream.io](https://litestream.io)
- **Issues**: [GitHub Issues](https://github.com/benbjohnson/litestream/issues)

## License

By contributing to Litestream, you agree that your contributions will be licensed under the Apache License 2.0, the same as the project.

## Acknowledgments

Thank you to all our contributors! Your efforts help make Litestream a reliable disaster recovery tool for the SQLite community.

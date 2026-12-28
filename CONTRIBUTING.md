# Contributing to dataslice

Thanks for considering contributing to `dataslice`!

## Development Setup

You'll need a stable Rust toolchain (`rustup`). No Python is required — sample datasets can be generated directly with `dataslice gen`.

```bash
git clone https://github.com/Swanseatom/dataslice.git
cd dataslice
cargo test --workspace
```

## Before Opening a Pull Request

Please make sure all CI checks pass locally:

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

## Guidelines

- **Keep `dataslice-core` pure:** Parsing, statistics, and DQ logic belong in `crates/core` with no terminal/TUI dependencies. Terminal tables, ANSI colors, Markdown/HTML rendering, and `ratatui` belong in `crates/cli`.
- **Test edge cases:** Add unit tests alongside statistical or Arrow-handling changes (nulls, `NaN`/`±Inf`, empty inputs, schema widenings).
- **Small, focused PRs:** One feature or fix per PR keeps reviews fast.
- **Formatting:** Run `cargo fmt --all` before committing.

## Reporting Bugs & Ideas

- Open a [Bug Report](https://github.com/Swanseatom/dataslice/issues/new?template=bug_report.yml) for unexpected behavior or crashes.
- Open a [Feature Request](https://github.com/Swanseatom/dataslice/issues/new?template=feature_request.yml) for new checks, formats, or UX ideas.
- Use [Discussions](https://github.com/Swanseatom/dataslice/discussions) for general questions or design chat.

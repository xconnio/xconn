# AGENTS.md

## Working principles
- Understand the relevant code before making changes.
- Make the smallest correct change.
- Follow existing architecture, naming, style, and patterns.
- Avoid unrelated refactors or formatting changes.
- Prefer simple solutions over clever abstractions.
- Avoid unnecessary allocations and copies. Borrow or move existing data when practical,
  especially in hot paths.
- Add dependencies only when clearly justified.
- Preserve existing behavior unless the task requires changing it.

## Documentation
- Docs in `docs/` describe current behavior. A change to that behavior updates the doc in the
  same change.
- Add each new public page to `nav` in `zensical.toml` and link it from a related page.
  List repository-only Markdown notes in `exclude_docs`. When moving content, update links
  to point directly to the new location.
- Start with the task and when to use the feature. Explain unfamiliar terms on first use.
  Keep each guide focused on one task and link to detailed reference material.
- Prefer runnable examples with prerequisites, file names, commands and expected output.
  Label partial snippets. Use the existing language tabs for equivalent examples.
- Explain relevant defaults, limitations and failure modes. Keep implementation history,
  internal test instructions and benchmark reports out of user guides.
- Run `make build-site` after documentation changes. Check the rendered pages and verify
  changed examples against the implementation where practical.
- Slow consumers, queue limits, write deadlines, keepalive and call timeouts in
  `crates/xconn-core/src/router.rs` are described in `docs/slow-consumers.md`, including its TODO list.

## Runtime tests
- Put runtime behavior tests and fixtures in `crates/xconn-core/tests`. Run them with
  `cargo test --locked -p xconn-core --all-features`.
- Keep public API checks, CLI tests and application examples in `crates/xconn`.
  Run them with `cargo test --locked -p xconn --all-features`.

## Validation
Before finishing:
1. Run relevant tests.
2. Run lint/type checks if configured.
3. Review the diff for regressions and unnecessary changes.

If you cannot run a check, say so.

## Communication
When done, summarize:
- what changed
- what you verified
- any remaining risks or assumptions

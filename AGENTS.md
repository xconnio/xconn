# AGENTS.md

## Think before coding
This applies to small tasks too.
- Understand the relevant code before making changes.
- State your assumptions. If a request can mean more than one thing, say so instead of
  picking one silently.
- If something is unclear, stop and ask before writing code.
- If a simpler approach exists, say so and push back.

## Working principles
- Make the smallest correct change. Every changed line should trace back to the task.
- Follow existing architecture, naming, style, and patterns, even where you would write
  it differently.
- Avoid unrelated refactors or formatting changes. Mention unrelated bugs or dead code
  instead of fixing them in the same change.
- Remove imports, functions, and variables that your change made unused.
- Prefer simple solutions over clever abstractions. Do not add features or options the
  task did not ask for, or abstractions for code used only once.
- Do not add error handling for cases that cannot happen. Still validate input at API,
  protocol, and user boundaries.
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
Define how you will check the work before you start:
- For a bug fix, first write a test that fails, then make it pass, when practical.
- For a refactor, run the relevant tests before and after.
- For multi-step work, write a short plan with a check for each step.

Before finishing:
1. Run relevant tests.
2. After Rust changes, run `cargo fmt --all -- --check` and
   `cargo clippy --locked --workspace --all-targets --all-features -- -D warnings`.
3. Review the diff for regressions and unnecessary changes.

If you cannot run a check, say so.

## Communication
When done, summarize:
- what changed
- what you verified
- any remaining risks or assumptions

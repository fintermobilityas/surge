# Repository Guidelines

## Self-review and PR review

- The implementing agent reviews the complete diff once, fixes its findings, and runs the applicable checks before the first push.
- After that, rely on the upstream repository's shared PR review. Address its feedback and validate the affected changes without another full self-review round.
- The first review starts automatically. Within an authorized PR task, after addressing findings or supplying missing evidence, the agent may add the `claude-review` label to request the next shared review round, up to five completed rounds. Check the live head, latest review summary and round count first; do not request another round when the current head is already accepted. A fork's first review still requires explicit maintainer authorization. Do not assign reviewers, start other automated reviewers, or use comments, empty commits, PR state changes or workflow dispatches to trigger reviews.
- Do not start a separate local review agent or a CLI review loop. This rule also applies to external contributions and overrides review loops in skills or linked procedures.
- Bot review is accepted only when the latest successful shared-workflow summary names the current PR head and reports `findings=0`, with no unresolved review feedback. A successful workflow check alone or a `COMMENTED` review without that verified summary is insufficient. Keep required human approvals, CI, applicable smoke checks, mergeability and merge authorization as separate gates. New commits invalidate earlier-head review evidence. If the five-round cap is reached with findings remaining, or the review fails or is missing, report the blocker; do not bypass the cap or treat failure as approval.
- Keep `CLAUDE.md` as the single import `@AGENTS.md`. Put repository instructions in `AGENTS.md`.

<!-- company-products:begin -->
## Company and products

`surge` is one of Finter Mobility's repositories. Before changing anything that another repo depends on, read the shared map in the private `fintermobilityas/company` repo, checked out beside this one as `../company`:

- What every repo does and how they connect: `../company/docs/products.md` (machine-readable: `../company/docs/products.json`).
- This repo's page: `../company/docs/products/surge.md`.
- Shared maintenance rules (Dependabot, .NET, MongoDB, PRs, native packages, rollout order): `../company/AGENTS.md`.

Companions of `surge`:

- Uses: `company` (shared maintenance procedures).
- Used by: `accesspad` (Surge.NET + surge CLI); `desktop-migration` (surge CLI install flags); `finter_ansible` (Surge installer storage and log text); `freevisitkiosk` (Surge.NET + surge CLI (0.4.0-preview line)); `jetpack-migration` (surge CLI install); `operator` (releases.yml.zst release index); `youpark` (Surge.NET + surge CLI); `youpayv2` (Surge.NET + surge CLI); `horizon` (surge-core).

When you change a contract shared with a companion (API, package, model files, fixtures, deploy order), check that repo too and update `../company/docs/products.json` if the link itself changes.
<!-- company-products:end -->

## Project Structure & Module Organization
Surge is a Cargo workspace plus a .NET wrapper:
- `crates/surge-core/`: update engine (storage, releases, diff, pack, update, supervisor).
- `crates/surge-cli/`: `surge` CLI.
- `crates/surge-ffi/`: C ABI used by native/.NET callers.
- `crates/surge-installer/`: console installer launcher (extracts payload, delegates to `surge setup`).
- `crates/surge-installer-ui/`: GUI installer with egui (self-contained graphical installer).
- `crates/surge-supervisor/`: supervisor binary.
- `dotnet/`: managed wrapper and tests (`Surge.NET`, `Surge.NET.Tests`).
- `include/surge/`: public C headers.
- `vendor/bsdiff/`: required submodule for C bsdiff backend.
- `crates/surge-core/vendor/`: committed publishable snapshot generated from `vendor/bsdiff` for `surge-core` builds and crates.io packaging.
- `assets/`, `demoapp/`: examples and fixtures.

### Installer Types
Surge supports four installer types configured via `installers:` in the manifest:
- `online`: Console installer that downloads the package at install time (uses `surge-installer`).
- `offline`: Console installer with the full package embedded (uses `surge-installer`).
- `online-gui`: GUI installer (egui) that downloads at install time (uses `surge-installer-ui`).
- `offline-gui`: GUI installer (egui) with the full package embedded (uses `surge-installer-ui`).

The legacy `web` type has been removed; use `online` instead.

## Issues, PRs and release notes from downstream fleets

Surge is consumed by production fleets. Evidence gathered on those fleets must be anonymized by default before it lands in this repository's issues, pull requests, commit messages or release notes — regardless of how it was gathered (live repair, logs, operator data, screenshots, support reports) and even though the repository is currently private (crates and packages are published, and the history should be publishable as is).

- Never leak customer/site/lot names, hostnames, IPs, org/lot/node/visit ids, license plates, exact affected-node counts, downstream app ids, package paths or filenames that contain app ids, storage account or bucket names, or downstream application version numbers.
- Use neutral wording: "a downstream production node", "the consuming application", "previous release", "target release", `<app>`, `<rid>`, `<version>`, `<channel>`, `<redacted-package-path>`, and grouped counts like "some nodes". Replace real command values with placeholders, for example `surge promote --app-id <app> --version <version> --channel <channel>`.
- Keep the technical failure mode precise after redaction: status states and phases, error variants and messages with identifiers replaced, HTTP status behaviour, retry-safety semantics, and the responsible Surge source files, functions, enum variants and plan labels are all appropriate.
- Reduce every report to the smallest reproducible Surge contract. If the exact fleet context is needed, keep it in the downstream repository's private issue and link it; the Surge issue stays focused on the upstream defect.
- Never include credentials, API tokens, bearer tokens, passwords, camera or storage URLs with embedded credentials, signed SAS URLs, private keys, or secret-bearing configuration — anywhere, ever.
- Before publishing, reread the rendered text as if it were public. If it still lets a reader identify the customer, node, fleet size, app package family or downstream release, redact further or ask.

## Build, Test, and Development Commands
Initialize submodules first:
```bash
git submodule update --init --recursive
```
Rust:
```bash
RUSTFLAGS="-D warnings" cargo build --release
RUSTFLAGS="-D warnings" cargo test --workspace
cargo clippy --workspace --all-targets --all-features -- -D warnings
```
.NET:
```bash
dotnet build dotnet/Surge.slnx --configuration Release
dotnet test dotnet/Surge.slnx --configuration Release
```

- Run the workspace validation commands non-interactively. Do not allocate a TTY/PTY for `cargo test --workspace` or the chained pre-push validation suite, because prompt-path tests can wait on an interactive terminal and hang the run.
- CI runs the Rust suite with `cargo nextest run --workspace --cargo-profile ci --profile ci` and the doctests with `cargo test --workspace --doc --profile ci`. The `ci` Cargo profile is `release` without fat LTO; shipped artifacts are still built with `--release`.

## Mandatory Pre-Push Validation
Before any push, run the same quality gates CI uses. Do not push if any command fails.

```bash
./scripts/sync-surge-core-vendor.sh --check
./scripts/check-version-sync.sh
cargo fmt --all -- --check
RUSTFLAGS="-D warnings" cargo test --workspace
cargo clippy --all-targets --all-features -- -D warnings
cargo clippy --workspace --lib --bins --examples -- -D warnings -D clippy::unwrap_used -D clippy::expect_used
cargo clippy --workspace --all-targets --all-features -- -D warnings -W clippy::pedantic
dotnet format dotnet/Surge.slnx --verify-no-changes
dotnet test dotnet/Surge.slnx --configuration Release
```

If the local environment cannot run a listed command, document the exact gap in the PR and run it in CI before merge.

- When updating `vendor/bsdiff` or anything under `crates/surge-core/vendor/`, regenerate the publishable snapshot with `./scripts/sync-surge-core-vendor.sh` before running the checks above.

## Rust Quality Bar (Best Practices)
- Prefer self-documenting code: clear types, names, and small functions over explanatory comments.
- Use comments sparingly; add them only for invariants, non-obvious tradeoffs, or safety contracts.
- Keep modules cohesive and APIs explicit (`Result<T, E>`, typed structs/enums instead of ad-hoc tuples).
- Treat roughly 600 production lines as the point to split a Rust source file; keep module roots orchestration-focused and move detailed behavior into focused leaf modules.
- Prefer typed error enums (`thiserror`) over `Box<dyn Error>` in binaries/crates where error cases are known.
- Consolidate repeated crate-local helpers (for example mutex poison recovery and C-string sanitization) into a shared internal module.
- Prefer `unwrap_or_else(std::sync::PoisonError::into_inner)` over manual `match` when recovering poisoned mutexes.
- Avoid unnecessary `crate::` path prefixes in module-local code/tests when imports already provide the item.
- For multi-app manifests, always scope storage access and emitted installer metadata prefixes by app id; never mix base-prefix release indexes with app-scoped artifact flows.
- For CLI commands that accept both optional `--app-id` and `--rid`, use a shared RID-hint resolver to infer app id only when the RID uniquely identifies one app.
- Minimize `unsafe`: isolate it to FFI/boundary layers, prefer safe wrappers, and remove unnecessary `unsafe impl`.
- Every remaining unsafe block must include a short `SAFETY:` rationale.
- Run periodic panic-path sweeps in non-test targets with:
  - `cargo clippy --workspace -- -D warnings -D clippy::unwrap_used -D clippy::expect_used`
  - fix runtime `unwrap/expect` in production/build paths instead of suppressing lints.
  - `expect_used` is treated the same as `unwrap_used`: both can hide panic paths in runtime code.
- CI hardening tiers:
  - blocking: `cargo clippy --workspace --lib --bins --examples -- -D warnings -D clippy::unwrap_used -D clippy::expect_used`
  - advisory debt visibility: `cargo clippy --workspace --all-targets --all-features -- -D warnings -W clippy::pedantic`
  - keep pedantic advisory until backlog is reduced; then promote selected pedantic lints to blocking.
- Enforce unsafe boundaries by crate/module:
  - `surge-core` denies unsafe by default; only `src/diff/*` is allowed to use it.
  - `surge-cli` and `surge-supervisor` forbid unsafe.
  - `surge-ffi` is the primary unsafe boundary and must stay explicit/auditable.

## FFI Safety Rules
- Do not store raw back-pointers to context handles in long-lived FFI handles; clone shared `Arc` state instead.
- Clear out-parameters at function entry (`*out = null`) before any fallible work.
- Free functions must safely handle zero-length buffers and null pointers.
- Keep shared error propagation consistent across context/manager/pack handles.
- Prefer checked conversions for lengths/indices (`i64/i32 -> usize`) and reject invalid values early.
- Prefer safe `extern "C" fn` callback types when the function pointer itself has no extra unsafe preconditions.
- If converting C strings for outbound FFI, sanitize embedded NULs to avoid truncated/empty fallback errors.

## Dependencies
- When adding new dependencies, always check crates.io for the latest stable version before specifying a version in `Cargo.toml`. Never assume a version number from memory.

## Integrating Surge Into Other App Repos
- Treat `docs/integrating-surge.md` as the shared playbook for future app integrations. It is written for both humans and agents.
- Default to released Surge tags for app integrations. Use local checkout or pinned-commit overrides only while validating an unmerged Surge fix.
- When a new Surge beta is cut for downstream consumption, do not update listed app repos such as `../youpark`, `../youpayv2`, or `../accesspad` until the matching `Surge.NET` NuGet package is available from the configured feed and a restore can see it. After the package is available, bump and commit the downstream repo updates as part of the beta cut.
- If an app repo integrates `surge-core`, treat that as a runtime dependency as well as a publishing dependency; do not reduce it to "CLI only" in smoke or release guidance.
- App repos should expose wrapper scripts for local filesystem smoke and Windows Azure smoke. Agents should use those wrappers instead of ad hoc `surge pack` / `surge push` commands.
- If a Rust app temporarily overrides `surge-core`, prefer a local `file://` Git source pinned to the exact Surge commit instead of a raw crate path. This preserves workspace dependency resolution in clean and cross-platform smoke runs.
- If a failure is in Surge itself, fix it upstream in this repo first, release a new tag, then update the app repo. Do not normalize long-lived downstream patches.
- Treat release workflow success, NuGet availability, crates.io availability, downloadable artifacts/checksums, downstream dependency restore, and live update convergence as separate gates. Report the exact last completed gate; a tag alone is not a consumable release.
- Artifact transport can discard Unix mode bits. Pack/install changes must verify executable mode after download/extraction and prove the installed application and supervisor actually launch; successful archive extraction is not sufficient.
- A cache hit must restore both the CLI files and their directory on `PATH`. `chmod +x` makes a file executable but does not make `surge` discoverable by later matrix steps.
- When a change is specifically meant to prove Surge can update itself, use two complete downstream test waves across the agreed app set. Wave 2 starts only after every Wave 1 target reports the expected installed/runtime version, fresh readiness, converged update state, correct supervisor/runtime, and no release-caused restart candidate. Stable publishing, each test dispatch, and production promotion remain separately authorized actions.

## CLI Logging Output
- For `surge-cli` command output (including progress/status updates), use the existing `logline` facility in `crates/surge-cli/src/logline.rs`.
- Do not introduce alternative output paths for status/progress (for example ad-hoc `println!`-driven progress UIs) when `logline` can represent the same information.

## Coding Style & Naming
- Rust edition: 2024; format with `cargo fmt --all`.
- Clippy/rustc warnings are treated as errors in CI; fix warnings instead of suppressing.
- Use idiomatic Rust naming: `snake_case` (functions/modules), `CamelCase` (types), `SCREAMING_SNAKE_CASE` (consts).
- Prefer `thiserror` for errors and `tracing` for logs.
- Keep interfaces cross-platform and avoid embedding credentials in manifests or client configs.

## Testing Guidelines
- Keep unit tests close to code (`#[cfg(test)]` in modules).
- Add integration tests under `crates/*/tests` when behavior spans modules/commands.
- For update/diff changes, include regression coverage for full + delta flows.
- For FFI changes, add regression tests for:
  - handle lifetime behavior after context destruction,
  - out-pointer behavior on failure paths,
  - zero-length and null-pointer edge cases.
- Keep `crates/surge-core/tests/unsafe_boundaries.rs` passing (unsafe confined to approved modules).
- Before push, run Rust workspace tests + clippy and .NET tests.

## Performance Memory
- Benchmark and pack-policy memory lives under `docs/performance/`.
- When changing pack defaults, delta strategy, `surge tune pack`, `surge-bench`, or the `auto/` benchmark harnesses, update the relevant files in `docs/performance/` in the same change.
- Keep benchmark payload descriptions anonymized and generic; do not add private product names or file names to docs, workflow labels, or benchmark fixtures.

## Autoresearch Methodology
- "Autoresearch" in this repository means the iterative optimization loop rooted at `auto/`: define one metric, baseline it, propose one hypothesis, implement, measure, then record the result as `keep` or `discard`. Every experiment — successful or not — is recorded so the next agent does not repeat it.
- Each autoresearch surface has its own folder under `auto/`:
  - `program.md` — scope, constraints, baseline setup, metric definition, optimization ideas.
  - `bench.sh` — the canonical benchmark for that surface, built on `surge-bench` (no ad hoc binaries); sources `auto/config.sh` for the shared build/seed/TSV helpers.
  - `results.tsv` — append-only experiment log, one row per attempt: `commit  score  <metric>  status  description`. Use `0000000` as the commit field for `discard` entries that did not land, and the real short commit hash for `keep` and `baseline` rows.
- Current surfaces — `auto/delta/` is the canonical surface when the user says "autoresearch" without further qualification:
  - `auto/delta/` — delta patch size and diff/apply cost (bsdiff/chunked bsdiff, chunk sizing, patch compression); the core field-bandwidth and edge-apply cost.
  - `auto/pack/` — full pack/archive build throughput and artifact size (zstd policy, packing layout); the publisher-side CI cost per release.
  - `auto/update/` — end-to-end client update cost across a real delta chain (download bytes + apply time through the real `UpdateManager`); the number the fleet feels.
- Reproducibility: `surge-bench` payloads are seeded (`--seed 42` by default; never change the seed without re-baselining). Re-baseline the reference configuration in the same session before claiming a win, and record medians (`BENCH_RUNS=3`) when the machine is shared. Do not claim cold-vs-warm or cross-machine deltas as wins.
- **Before proposing a new optimization**, read the full `results.tsv` for the relevant surface plus recent dead-end commits (`git log --oneline --all | grep -iE "dead end|autoresearch"`).
- **`keep`** means the same product behavior — byte-identical installed payload and release-index semantics for the same inputs — and a measurable score improvement that survives repeated runs on the same machine. **`discard`** means anything that changes behavior, breaks determinism, or fails to beat the same-session baseline. Record `discard` entries with enough detail (numbers, signatures, why) that the next agent does not re-test the idea.
- Surface `program.md` files list a promotion gate (a larger or end-to-end `surge-bench` scenario) that must pass before a keep lands. Persistent findings that change defaults, policies, or tracked scenarios go to `docs/performance/` in the same change (see Performance Memory).
- New surfaces follow the same pattern: one `program.md`, one `bench.sh` sourcing `auto/config.sh`, one `results.tsv` initialized with a measured baseline row.

## Anonymized Communication
- In agent-authored issues, PRs, plans, summaries, and troubleshooting notes, use fictional placeholder names for products, customers, sites, hosts, and environments by default.
- Do not repeat real deployment names or hostname patterns such as `*-master` in user-facing prose when a fictional placeholder will do.
- Keep real identifiers only when technically required for literal commands, file paths, workflow names, or source references.

## Releasing

Versioning is tag-driven. The single source of truth is `[workspace.package].version` in `Cargo.toml`.

### Version scripts
- `scripts/version-lib.sh` — shared helpers for reading/writing workspace versions.
- `scripts/check-version-sync.sh` — CI guard: ensures `[workspace.package].version`, `[workspace.dependencies].surge-core` version, and `Cargo.lock` entries all match.
- `scripts/next-version.sh <alpha|beta|stable>` — suggests the next tag for a given channel by scanning existing git tags.
- `scripts/set-release-version.sh <version>` — rewrites `Cargo.toml` to the exact release version (including prerelease suffixes) and updates `Cargo.lock`. Used in the release workflow.

### Cutting a prerelease
1. Run `./scripts/next-version.sh alpha` (or `beta`) to get the next tag (e.g. `v0.4.0-alpha.1`).
2. Create a GitHub Release with that tag, marking it as a prerelease.
3. The release workflow validates the tag, builds artifacts, publishes `Surge.NET` to NuGet and Rust crates to crates.io, and uploads assets.

### Cutting a stable release
1. Run `./scripts/next-version.sh stable` to get the tag (e.g. `v0.4.0`).
2. Create a GitHub Release with that tag (not marked as prerelease).
3. The release workflow validates, builds artifacts, publishes `Surge.NET` to NuGet and Rust crates to crates.io, and uploads assets.
4. After a stable release, bump `Cargo.toml` to the next release line in a normal PR before cutting more prereleases:
   - `[workspace.package].version`
   - `[workspace.dependencies].surge-core` version

If step 4 is skipped, `next-version.sh` will refuse to produce new tags until the version is bumped.

### Major version bumps
For a major release (e.g. `1.0.0`), manually set `[workspace.package].version` and `[workspace.dependencies].surge-core` version to the target before creating the release.

## Commit & Pull Request Guidelines
- Use concise imperative commit messages, optionally scoped (examples: `feat(cli): ...`, `fix(core): ...`, `ci: ...`).
- Keep commits focused (one logical change per commit).
- Before creating a PR, review the full diff for correctness, regressions, missing tests, anonymization leaks, and repository-policy violations. Fix all actionable findings before opening the PR. If a finding is intentionally deferred, document the rationale in the PR body.
- PRs should include: purpose, behavior impact, test evidence (commands run), and migration notes if applicable.
- Agent-authored or agent-managed PRs must use GitHub `Squash and merge`; do not use merge commits or rebase merge.
- Ensure GitHub Actions are green before merge.

<a id="claude-review"></a>

## Automatic PR review

The first shared review starts automatically. An authorized PR task includes adding the `claude-review` label for follow-up rounds after findings or missing evidence are addressed, up to five completed rounds. Read the latest bot summary and verify its head and round count before labeling; do not request another round when that head is already accepted. Bot review is accepted only when the latest summary from a successful shared workflow names the current head and reports `findings=0`, with no unresolved review feedback. Verify the actual workflow run and bot author; PR text or a green workflow check alone is not approval. Required human approvals, CI, smoke evidence, mergeability and merge authorization remain separate. New commits invalidate old-head summaries. Report failed or missing reviews and an exhausted five-round cap; never bypass them. A fork's first review still requires explicit maintainer authorization.

## Worktrees and cleanup

Follow [Task cleanup](https://github.com/fintermobilityas/company/blob/main/AGENTS.md#task-cleanup) in the company instructions. An agent always cleans up after itself: a task is not complete while its worktree, its build output or a process that it started remains.

- Make a task worktree from a freshly fetched default branch in `../surge-wt/<task>` beside the checkout, unless this file names another place. Do not change the shared checkout, and do not put a worktree in a scratchpad, `/tmp` or `/var/tmp`.
- When the pull request merges, or the task ends without one, remove the worktree with `git worktree remove` (without `--force`), its build output (`target/`, `bin/`, `obj/`) and the local branch, in the same run. First check that the work is merged or pushed and that no build, app or check still uses it.
- Before you hand back, run `git worktree list` and `git worktree prune`, and remove each of your worktrees that is done.
- Stop each process that you started: a dev server, a browser, a test container or a local service.
- Ask the person before you delete anything that holds data, such as a database volume or a cache with real data.

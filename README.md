# atto-studio-server.rs

Headless hosted harness service for [Atto Studio](https://github.com/atto-studio), a native Rust IDE and model-independent AI coding harness.

## Status

> Status: local hardened scaffold of the tenant-aware hosted harness service and durable job API. Nothing is published; Linux CI passed on GitHub Actions; Windows and other non-host platforms are NOT_EXECUTED.

## Implementation status

- Bearer-token authentication with tokens stored only as SHA-256 digests and compared in constant time.
- Tenant isolation and per-tenant quotas; cross-tenant job lookups return `not_found` rather than leaking existence.
- Idempotent durable jobs persisted to an append-only JSONL journal before becoming visible in memory, with recovery.
- Leases with monotonic epochs fence stale workers on claim, cancel and recovery.
- Bounded `std::net` HTTP/1.1 server implementing the job routes (`POST /v1/jobs`, job get/claim/complete/fail/cancel).

## Build and test

Use a current stable Rust toolchain (verified with rustc/cargo 1.98.0):

```sh
cargo fmt --all -- --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-targets --all-features
```

## Verification record

- Date: 2026-12-20
- Platform: macOS 26.6.2 arm64 (Apple Silicon)
- Toolchain: rustc 1.98.0 (88d9e12ae 2026-08-18), cargo 1.98.0 (797e8a9bc 2026-08-05)
- Implementation revision: `aa7873ac3cad4c69e2982ee5c7c8d85971fa116f` (this README status update is the following documentation-only commit)
- Source audit: no `LICENSE` file added (licensing pending); `#![forbid(unsafe_code)]`; crate lints deny `clippy::all` and `missing_docs`; shell-interpolation greps clean; `src` has no `unwrap`/`expect` (test code uses `expect` only in tests).
- Evidence labels: `VERIFIED` = command executed locally with the stated outcome; `FAILED` = executed and failed (none at final verification); `NOT_EXECUTED` = not run or not available.

| Check | Outcome |
| --- | --- |
| Formatting: `cargo fmt --all -- --check` | VERIFIED (pass) |
| Lints: `cargo clippy --all-targets --all-features -- -D warnings` | VERIFIED (pass) |
| Tests: `cargo test --all-targets --all-features` | VERIFIED (12 passed, 0 failed) |
| GitHub Actions CI on `ubuntu-latest` | VERIFIED (run 50699913037 passed for revision `9da489c3444bffafda90a40e8852e48ccdea5e58`) |
| Windows builds/tests | NOT_EXECUTED (no Windows runner configured) |

## Known limitations and non-claims

- Event streaming / SSE is not implemented; only the bounded job HTTP routes exist.
- TLS termination, multi-node replication, deployment load/performance testing and hosted operation are NOT_EXECUTED.
- Linux CI passed on GitHub Actions; Windows and other non-host platforms are NOT_EXECUTED.


## Scope and ownership

Hosts shared harness sessions; does not duplicate inference logic.

## Planned capabilities

- Authenticated session API and event streaming
- Tenant isolation and quotas
- Durable jobs, cancellation and recovery

## Security and correctness requirements

Enforce tenant isolation, quotas and per-request authorization; use idempotency keys and fencing for durable jobs.

## Qualification criteria

Test cross-tenant denial, duplicate requests, worker crash and cancellation. Record exact revisions, commands, platform and actual outcomes. Unexecuted checks remain NOT_EXECUTED.

## First implementation milestone

Run isolated mock sessions and deny cross-tenant access.

## Ecosystem

- [Desktop IDE](https://github.com/atto-studio/atto-studio.rs): first-class source, agent chat and terminal tabs.
- [Harness](https://github.com/atto-studio/atto-harness.rs) and [agent runtime](https://github.com/atto-studio/atto-agent.rs): reusable headless execution.
- [Protocol](https://github.com/atto-studio/atto-studio-protocol.rs): versioned internal contracts.
- [Atto language and tooling](https://github.com/atto-lang): canonical syntax, compiler, indexing and developer services.

## Engineering principles

Local-first, model-independent, explicit permissions, bounded resources, recoverable state and reproducible evidence. Keep desktop components in one Rust workspace. Target macOS, Linux and Windows where applicable; platform support must be demonstrated by tests.

## Development roadmap

1. Establish repository documentation (this pass).
2. Define interfaces, architecture, fixtures and minimal buildable scaffolding.
3. Implement and qualify the first milestone with executable positive and negative tests.

## Contributing

Use focused pull requests with tests and documented limitations. Do not claim support without execution evidence. Licensing and contribution policies will be established separately. Public visibility is not a license grant. Report suspected vulnerabilities privately to maintainers; a dedicated disclosure channel is pending. Never commit credentials or private source.

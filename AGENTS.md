# tidalcon — agent instructions

Read `docs/spec.md` and `docs/plan.md` (Global constraints) first.

- Never run `cargo fmt`. Clippy `-D warnings` is the linter.
- Every cargo command: `/home/andyo/.local/bin/run-limited env CARGO_BUILD_JOBS=4 cargo <cmd> -j 4`.
- TDD with recorded failing runs. Loopback only: no receiver, TIDAL, or lab contact.
- No secrets or private identifiers anywhere. Do not push.

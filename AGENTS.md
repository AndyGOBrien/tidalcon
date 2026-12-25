# tidalcon — agent instructions

Read `docs/spec.md` and `docs/plan.md` (Global constraints) first.

- Never run `cargo fmt`. Clippy `-D warnings` is the linter.
- Every cargo command uses at most four jobs (`cargo <cmd> -j 4`), through the machine's CPU-limiting
  wrapper where there is one (`run-limited`).
- TDD with recorded failing runs. Loopback only: no receiver, TIDAL, or lab contact.
- No secrets or private identifiers anywhere. Do not push.

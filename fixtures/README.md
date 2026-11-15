# Reviewed fixture index

> Copied from the research project. The TLS tests, harness tests, synthetic TLS receiver
> messages and reproduction procedure named below belong to that project and are not in this
> repository.

[Observed message excerpts](observed/wiim-official-messages.json) are derived from
13 official Android/Windows windows against WiiM5.2.830031. Every excerpt carries
its private source line and source-file SHA256. Sources are relative to
`~/.local/share/tidalcon-poc/`; identity aliases are stable within that file only.
[Lifecycle/select/Stop excerpts](observed/wiim-lifecycle-messages.json) additionally distinguish official UI messages from probe messages using static schemas. Credentials have no values, prefixes or lengths. Metadata and unknown values are
removed; embedded JSON remains a string. These excerpts establish message shapes,
not complete ordering, value ranges or executable credentials. They are **[O]**.

Synthetic TLS receiver messages,
[observer manifest](synthetic/observer-plan.json) and
[pause manifest](synthetic/pause-plan.json) are explicitly **synthetic**. The
simulation's scripted reply order, faults, timers and identities are not receiver
observations. Fault scenarios live in
the TLS tests: missing pong/ACK, rejected
admission/pin, cancellation, late retired frames, ID reuse, stale state and drops.
Harness tests additionally prove that observer
mode emits no controls and missing ACK never replays a command.

Do not send fixture identity aliases to a receiver. Use the private configuration
and reproduction procedure only within an
authorized live stage. Stage4 runs all tests locally; it sends no receiver controls.

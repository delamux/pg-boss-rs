# Property tests and fuzzing

Every parser in the domain reads text that comes from outside: cron expressions, RRULEs,
timestamps, timezone names, ids, queue and schema names, and the option builders' values. Two
layers of tests keep them from panicking or accepting what they should refuse.

## Property tests

`src/domain/properties.rs` runs with `proptest` as part of `cargo test`, so CI runs it on every
push. It checks that:

- parsing arbitrary text never panics, and neither does walking any schedule that parses;
- timestamps, ids, timezones, names, cron expressions and enums round-trip through their text;
- valid cron expressions and RRULEs yield occurrences in strictly increasing order, after the
  start;
- the option builders refuse the out-of-range values their docs promise to refuse.

When a property fails, proptest prints the smallest input it found and saves it under
`proptest-regressions/`; commit that file, so the case is replayed on every run.

## Fuzzing

`fuzz/` is a [cargo-fuzz](https://github.com/rust-fuzz/cargo-fuzz) crate with four targets:

| Target | Feeds |
|---|---|
| `cron` | Cron expressions and schedule walks in several timezones. |
| `rrule` | RRULE text, with DTSTART, RDATE and EXDATE lines. |
| `options` | Queue, send, work and schedule options built from arbitrary values. |
| `timestamp` | RFC 3339 and PostgreSQL timestamp text. |

The targets call the entry points in `src/fuzzing.rs`, which only exist under `--cfg fuzzing`
(cargo-fuzz sets it), so they are not part of the public API. `fuzz/` is its own workspace and is
excluded from the published package.

cargo-fuzz needs a nightly toolchain. With rustup:

```bash
cargo install cargo-fuzz
cargo +nightly fuzz run cron -- -max_total_time=60
```

Without a local nightly, the `rustlang/rust:nightly` image works:

```bash
docker run --rm -v "$PWD":/src -w /src rustlang/rust:nightly \
  sh -c 'cargo install cargo-fuzz --locked && cargo fuzz run rrule -- -max_total_time=60'
```

A crash leaves its input under `fuzz/artifacts/<target>/`. Fix the bug, then add the input as a
regression test next to the parser, so it runs without nightly. CI does not fuzz.

//! RFC 3339 timestamps and IANA timezone names.
#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|text: &str| {
    pg_boss::fuzzing::timestamp(text);
});

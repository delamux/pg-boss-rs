//! Queue, schema and schedule names and the options builders.
#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|input: (&str, [u64; 4])| {
    let (text, numbers) = input;
    pg_boss::fuzzing::options(text, numbers);
});

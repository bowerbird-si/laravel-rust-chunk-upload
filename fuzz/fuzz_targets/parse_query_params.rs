#![no_main]

use laravel_rust_chunk_upload_core::parse_query_pairs;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if let Ok(query) = std::str::from_utf8(data) {
        let pairs = parse_query_pairs(query);
        for (k, v) in pairs {
            // Decoded keys and values must be valid UTF-8 strings (guaranteed by String) and
            // never exceed the input length plus replacement expansion.
            assert!(k.len() <= query.len().saturating_mul(3).saturating_add(3));
            assert!(v.len() <= query.len().saturating_mul(3).saturating_add(3));
        }
    }
});

#![no_main]

use laravel_rust_chunk_upload_core::{parse_query_pairs, parse_query_pairs_bounded};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if let Ok(query) = std::str::from_utf8(data) {
        let pairs = parse_query_pairs(query);
        for (k, v) in pairs {
            assert!(k.len() <= query.len().saturating_mul(3).saturating_add(3));
            assert!(v.len() <= query.len().saturating_mul(3).saturating_add(3));
        }

        let bounded = parse_query_pairs_bounded(query, 64, 128, 4096, |k| {
            k == "resumableIdentifier" || k == "flowIdentifier" || k == "dzuuid"
        });
        for (k, _v) in bounded {
            assert!(k.len() <= 128);
        }
    }
});

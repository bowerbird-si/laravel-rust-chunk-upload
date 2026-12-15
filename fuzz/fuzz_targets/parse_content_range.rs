#![no_main]

use laravel_rust_chunk_upload_core::ContentRange;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if let Ok(text) = std::str::from_utf8(data) {
        if let Ok(range) = ContentRange::parse(text) {
            assert!(range.bytes_total() > 0);
            assert!(range.bytes_start() <= range.bytes_end());
            assert!(range.bytes_end() < range.bytes_total());
            assert!(range.expected_chunk_len() >= 1);
            assert!(range.expected_chunk_len() <= range.bytes_total());
            assert!(range.percentage_done() <= 100);
        }
    }
});

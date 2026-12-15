#![no_main]

use laravel_rust_chunk_upload_core::ContentRange;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if let Ok(text) = std::str::from_utf8(data) {
        if let Ok(Some(range)) = ContentRange::parse(text) {
            assert!(range.bytes_total > 0);
            assert!(range.bytes_start <= range.bytes_end);
            assert!(range.bytes_end < range.bytes_total);
            assert!(range.percentage_done() <= 100);
        }
    }
});

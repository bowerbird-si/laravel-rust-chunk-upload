#![no_main]

use laravel_rust_chunk_upload_core::parse_clear_timestamp;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if let Ok(text) = std::str::from_utf8(data) {
        if let Ok(duration) = parse_clear_timestamp(text) {
            assert!(duration.as_secs() > 0);
        }
    }
});

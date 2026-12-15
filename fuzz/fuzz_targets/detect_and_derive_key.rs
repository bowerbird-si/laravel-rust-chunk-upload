#![no_main]

use laravel_rust_chunk_upload_core::{ChunkRequest, CoreConfig, HandlerFactory};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let text = String::from_utf8_lossy(data);
    let mut parts = text.split('\0');
    let p0 = parts.next().unwrap_or("");
    let p1 = parts.next().unwrap_or("");
    let p2 = parts.next().unwrap_or("");
    let p3 = parts.next().unwrap_or("");

    let req = ChunkRequest::new()
        .with_header("Content-Range", p0)
        .with_header("User-Agent", p1)
        .with_param("dzuuid", p1)
        .with_param("dzchunkindex", p2)
        .with_param("dztotalchunkcount", p3)
        .with_param("flowIdentifier", p1)
        .with_param("flowChunkNumber", p2)
        .with_param("flowTotalChunks", p3)
        .with_param("resumableIdentifier", p1)
        .with_param("resumableChunkNumber", p2)
        .with_param("resumableTotalChunks", p3)
        .with_param("_chunkNumber", p2)
        .with_param("_totalSize", p3)
        .with_param("_chunkSize", p2)
        .with_param("_currentChunkSize", p3)
        .with_session_id(p0);

    let config = CoreConfig::default();
    let factory = HandlerFactory::default();
    if let Ok(handler) = factory.resolve(&req, p1, &config, None) {
        if let Some(key) = handler.storage_key() {
            let dir = key.upload_dir("chunks");
            let merged = key.merged_file_path("chunks");
            assert!(dir.starts_with("chunks/"));
            assert!(merged.starts_with("chunks/"));
            assert!(!dir.contains(".."));
            assert!(!merged.contains(".."));
            assert!(!dir.contains('\\'));
            assert!(!merged.contains('\\'));
        }
    }
});

#![no_main]

use laravel_rust_chunk_upload_core::{ChunkRequest, CoreConfig, HandlerFactory};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let Some((&selector, rest)) = data.split_first() else {
        return;
    };

    let text = String::from_utf8_lossy(rest);
    let mut parts = text.split('\0');
    let p0 = parts.next().unwrap_or("");
    let p1 = parts.next().unwrap_or("");
    let p2 = parts.next().unwrap_or("");
    let p3 = parts.next().unwrap_or("");
    let p4 = parts.next().unwrap_or("");
    let p5 = parts.next().unwrap_or("");

    // Select a single protocol per input (plus one mixed mode) so every built-in parser is
    // actively reached instead of being shadowed by higher-priority handlers.
    let req = match selector % 9 {
        0 => ChunkRequest::new()
            .with_header("Content-Range", p0)
            .with_header("User-Agent", p1)
            .with_session_id(p2),
        1 => ChunkRequest::new()
            .with_param("chunk", p0)
            .with_param("chunks", p1)
            .with_remote_addr(p2),
        2 => ChunkRequest::new()
            .with_param("flowIdentifier", p0)
            .with_param("flowChunkNumber", p1)
            .with_param("flowTotalChunks", p2)
            .with_param("flowTotalSize", p3)
            .with_param("flowCurrentChunkSize", p4)
            .with_session_id(p5),
        3 => ChunkRequest::new()
            .with_param("resumableIdentifier", p0)
            .with_param("resumableChunkNumber", p1)
            .with_param("resumableTotalChunks", p2)
            .with_param("resumableTotalSize", p3)
            .with_param("resumableCurrentChunkSize", p4)
            .with_remote_addr(p5),
        4 => ChunkRequest::new()
            .with_param("dzuuid", p0)
            .with_param("dzchunkindex", p1)
            .with_param("dztotalchunkcount", p2)
            .with_param("dztotalfilesize", p3)
            .with_param("dzchunksize", p4)
            .with_session_id(p5),
        5 => ChunkRequest::new()
            .with_param("chunkNumber", p0)
            .with_param("totalChunks", p1)
            .with_remote_addr(p2),
        6 => ChunkRequest::new()
            .with_param("_chunkNumber", p0)
            .with_param("_totalSize", p1)
            .with_param("_chunkSize", p2)
            .with_param("_currentChunkSize", p3)
            .with_session_id(p4),
        7 => ChunkRequest::new()
            .with_header("User-Agent", p0)
            .with_remote_addr(p1)
            .with_custom_scope(p2),
        _ => ChunkRequest::new()
            .with_param("chunk", p0)
            .with_param("chunks", p1)
            .with_param("dzuuid", p2)
            .with_param("dzchunkindex", p3)
            .with_param("dztotalchunkcount", p4)
            .with_session_id(p5),
    };

    let config = CoreConfig::default()
        .with_use_session_for_name((selector & 1) == 0)
        .with_use_browser_for_name((selector & 2) == 0);
    let factory = HandlerFactory::default();

    if let Ok(handler) = factory.resolve(&req, p1, &config, None) {
        let _ = handler.validate_for_save(&config);
        if let Some(key) = handler.storage_key() {
            let dir = key.upload_dir("chunks");
            let merged = key.merged_file_path("chunks");
            let manifest = key.manifest_path("chunks");
            assert!(dir.starts_with("chunks/"));
            assert!(merged.starts_with("chunks/"));
            assert!(manifest.starts_with("chunks/"));
            assert!(!dir.contains(".."));
            assert!(!merged.contains(".."));
            assert!(!manifest.contains(".."));
            assert!(!dir.contains('\\'));
            assert!(!merged.contains('\\'));
            assert!(!manifest.contains('\\'));
        }
    }
});

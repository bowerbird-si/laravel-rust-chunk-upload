//! Framework-free core for [`laravel-rust-chunk-upload`](https://github.com/bowerbird-si/laravel-rust-chunk-upload),
//! a Rust port of [`pion/laravel-chunk-upload`](https://github.com/pionl/laravel-chunk-upload)
//! v1.6.3 (MIT). Community package, not affiliated with Laravel.
//!
//! Provides:
//! - Automatic detection and parsing for all seven chunked upload protocols
//!   (RFC 7233 `Content-Range` / Blueimp, Plupload, Flow.js, Resumable.js, Dropzone.js,
//!   simple-uploader, ng-file-upload) plus single-file fallback (`HandlerFactory`).
//! - SHA-256 storage key and shard path derivation (`StorageKey`) so untrusted client identifiers
//!   and filenames never construct filesystem paths.
//! - Configurable size, chunk-size, chunk-count, and identifier quotas (`UploadQuotas`) enforced
//!   before writing bytes.
//! - Strict non-overlapping `Content-Range` validation, per-upload locking, and atomic final
//!   merges (`FileReceiver`, `LocalChunkStorage`).
//! - Bounded stale chunk cleanup (`LocalChunkStorage::clear_old_chunks`).

#![forbid(unsafe_code)]
#![deny(missing_docs)]

mod config;
mod error;
mod handler;
mod manifest;
mod naming;
mod receiver;
mod request;
mod response;
mod save;
mod storage;

pub use config::{
    CoreConfig, DEFAULT_CLEAR_SCHEDULE_CRON, DEFAULT_CLEAR_SCHEDULE_ENABLED, DEFAULT_CLEAR_TIMESTAMP,
    DEFAULT_LOGGING_ENABLED, DEFAULT_MAX_CHUNK_COUNT, DEFAULT_MAX_CHUNK_SIZE, DEFAULT_MAX_IDENTIFIER_BYTES,
    DEFAULT_MAX_SINGLE_FILE_SIZE, DEFAULT_MAX_TOTAL_SIZE, DEFAULT_PARALLEL_MERGE_WAIT,
    DEFAULT_PARALLEL_POLL_INTERVAL, DEFAULT_STORAGE_CHUNKS, DEFAULT_STORAGE_DISK,
    DEFAULT_USE_BROWSER_FOR_NAME, DEFAULT_USE_SESSION_FOR_NAME, UploadQuotas, parse_clear_timestamp,
    validate_chunks_directory,
};
pub use error::ChunkUploadError;
pub use handler::{
    CONTENT_RANGE_HEADER, ContentRange, CustomHandlerDetector, DROPZONE_BYTE_OFFSET_KEY,
    DROPZONE_CHUNK_INDEX_KEY, DROPZONE_CHUNK_SIZE_KEY, DROPZONE_TOTAL_CHUNKS_KEY,
    DROPZONE_TOTAL_FILE_SIZE_KEY, DROPZONE_UUID_KEY, DetectedHandler, FLOW_CHUNK_NUMBER_KEY,
    FLOW_IDENTIFIER_KEY, FLOW_TOTAL_CHUNKS_KEY, HandlerFactory, HandlerKind, NG_CHUNK_NUMBER_KEY,
    NG_CHUNK_SIZE_KEY, NG_CURRENT_CHUNK_SIZE_KEY, NG_TOTAL_SIZE_KEY, PLUPLOAD_CHUNK_KEY, PLUPLOAD_CHUNKS_KEY,
    RESUMABLE_CHUNK_NUMBER_KEY, RESUMABLE_IDENTIFIER_KEY, RESUMABLE_TOTAL_CHUNKS_KEY, SIMPLE_CHUNK_KEY,
    SIMPLE_TOTAL_CHUNKS_KEY, SaveMode, build_builtin, builtin_can_be_used, ceil_percentage, floor_percentage,
};
pub use manifest::{MANIFEST_SCHEMA_VERSION, ManifestMode, UploadManifest};
pub use naming::{
    CHUNK_EXTENSION, LOCK_STRIPES, LOCKS_DIR_NAME, MANIFEST_EXTENSION, NamingScope, StorageKey,
    UPLOAD_SEGMENT_LENGTH, UPLOAD_SHARD_LENGTH,
};
pub use receiver::{FileReceiver, ReceiveOutcome};
pub use request::{
    ChunkRequest, UploadPayload, UploadSource, parse_query_pairs, parse_query_pairs_bounded,
    sanitize_display_name,
};
pub use response::{BlueimpFileEntry, BlueimpUploadResponse, ChunkProgressResponse, TestChunkStatus};
pub use save::{AssembledFile, SaveResult, has_contiguous_parts, save_chunk_local};
pub use storage::{ChunkFileEntry, ClearReport, LocalChunkStorage};

/// Returns the version of this crate.
///
/// ```
/// assert!(!laravel_rust_chunk_upload_core::version().is_empty());
/// ```
#[must_use]
pub fn version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

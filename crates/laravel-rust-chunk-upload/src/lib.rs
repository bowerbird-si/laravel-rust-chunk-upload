//! Rust port of [`pion/laravel-chunk-upload`](https://github.com/pionl/laravel-chunk-upload)
//! v1.6.3 (MIT) for [Laravel for Rust](https://github.com/laravel/rust-framework): resumable and
//! parallel chunked file uploads, storage disk integration, configuration, and the `uploads:clear`
//! scheduled command. Community package, not affiliated with Laravel.
//!
//! # Quick start
//!
//! Register [`ChunkUploadServiceProvider`] on your application and handle chunked uploads with
//! [`LaravelFileReceiver`]:
//!
//! ```no_run
//! use laravel::Application;
//! use laravel::container::Inject;
//! use laravel::http::{IntoResponse, Json, Request};
//! use laravel_rust_chunk_upload::{
//!     ChunkUploadServiceProvider, DiskChunkStorage, DiskReceiveOutcome, HandlerFactory,
//!     LaravelFileReceiver, progress_json_response,
//! };
//!
//! async fn upload(
//!     storage: Inject<DiskChunkStorage>,
//!     factory: Inject<HandlerFactory>,
//!     request: Request,
//! ) -> laravel::Result<laravel::http::Response> {
//!     let receiver = LaravelFileReceiver::from_request(
//!         &request,
//!         "file",
//!         (*storage).clone(),
//!         (*factory).clone(),
//!     )
//!     .await
//!     .map_err(|err| laravel::abort_with(err.http_status_code(), err.public_message()))?;
//!
//!     let saved = receiver
//!         .receive()
//!         .await
//!         .and_then(DiskReceiveOutcome::into_saved)
//!         .map_err(|err| laravel::abort_with(err.http_status_code(), err.public_message()))?;
//!
//!     if let Some(file) = saved.file() {
//!         let dest = format!("uploads/{}.bin", file.completion_id());
//!         file.move_to(&dest)
//!             .await
//!             .map_err(|err| laravel::abort_with(err.http_status_code(), err.public_message()))?;
//!         return Ok(Json(serde_json::json!({
//!             "path": dest,
//!             "display_name": file.safe_client_name(),
//!             "size": file.size(),
//!         }))
//!         .into_response());
//!     }
//!
//!     Ok(progress_json_response(&saved).into_response())
//! }
//!
//! let _builder = Application::configure().with_providers(|providers| {
//!     providers.add(ChunkUploadServiceProvider::new());
//! });
//! ```

#![forbid(unsafe_code)]
#![deny(missing_docs)]

mod command;
mod config;
mod provider;
mod receiver;
mod request_extract;
mod storage;

pub use command::ClearChunksCommand;
pub use config::{ChunkUploadConfig, parse_bool_flag};
pub use provider::ChunkUploadServiceProvider;
pub use receiver::{DiskReceiveOutcome, LaravelFileReceiver, progress_json_response, test_chunk_status_code};
pub use storage::{DiskChunkFile, DiskChunkStorage, DiskSaveResult, StoredUpload};

pub use laravel_rust_chunk_upload_core::{
    AssembledFile, BlueimpFileEntry, BlueimpUploadResponse, CHUNK_EXTENSION, CONTENT_RANGE_HEADER,
    ChunkFileEntry, ChunkProgressResponse, ChunkRequest, ChunkUploadError, ClearReport, ContentRange,
    CoreConfig, CustomHandlerDetector, DEFAULT_CLEAR_SCHEDULE_CRON, DEFAULT_CLEAR_SCHEDULE_ENABLED,
    DEFAULT_CLEAR_TIMESTAMP, DEFAULT_LOGGING_ENABLED, DEFAULT_MAX_CHUNK_COUNT, DEFAULT_MAX_CHUNK_SIZE,
    DEFAULT_MAX_IDENTIFIER_BYTES, DEFAULT_MAX_SINGLE_FILE_SIZE, DEFAULT_MAX_TOTAL_SIZE,
    DEFAULT_PARALLEL_MERGE_WAIT, DEFAULT_PARALLEL_POLL_INTERVAL, DEFAULT_STORAGE_CHUNKS,
    DEFAULT_STORAGE_DISK, DEFAULT_USE_BROWSER_FOR_NAME, DEFAULT_USE_SESSION_FOR_NAME,
    DROPZONE_BYTE_OFFSET_KEY, DROPZONE_CHUNK_INDEX_KEY, DROPZONE_CHUNK_SIZE_KEY, DROPZONE_TOTAL_CHUNKS_KEY,
    DROPZONE_TOTAL_FILE_SIZE_KEY, DROPZONE_UUID_KEY, DetectedHandler, FLOW_CHUNK_NUMBER_KEY,
    FLOW_IDENTIFIER_KEY, FLOW_TOTAL_CHUNKS_KEY, FileReceiver, HandlerFactory, HandlerKind, LOCK_STRIPES,
    LOCKS_DIR_NAME, LocalChunkStorage, MANIFEST_EXTENSION, MANIFEST_SCHEMA_VERSION, ManifestMode,
    NG_CHUNK_NUMBER_KEY, NG_CHUNK_SIZE_KEY, NG_CURRENT_CHUNK_SIZE_KEY, NG_TOTAL_SIZE_KEY, NamingScope,
    PLUPLOAD_CHUNK_KEY, PLUPLOAD_CHUNKS_KEY, RESUMABLE_CHUNK_NUMBER_KEY, RESUMABLE_IDENTIFIER_KEY,
    RESUMABLE_TOTAL_CHUNKS_KEY, ReceiveOutcome, SIMPLE_CHUNK_KEY, SIMPLE_TOTAL_CHUNKS_KEY, SaveMode,
    SaveResult, StorageKey, TestChunkStatus, UPLOAD_SEGMENT_LENGTH, UPLOAD_SHARD_LENGTH, UploadManifest,
    UploadPayload, UploadQuotas, UploadSource, build_builtin, builtin_can_be_used, ceil_percentage,
    floor_percentage, has_contiguous_parts, parse_clear_timestamp, parse_query_pairs,
    parse_query_pairs_bounded, sanitize_display_name, save_chunk_local, validate_chunks_directory,
};

/// Returns the version of this crate.
///
/// ```
/// assert!(!laravel_rust_chunk_upload::version().is_empty());
/// ```
#[must_use]
pub fn version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

#[cfg(test)]
mod tests {
    #[test]
    fn version_is_set() {
        assert_eq!(super::version(), env!("CARGO_PKG_VERSION"));
    }
}

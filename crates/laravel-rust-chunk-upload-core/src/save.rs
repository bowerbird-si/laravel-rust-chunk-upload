//! Single, sequential, and parallel chunk save flows and assembled file handle.
//!
//! Ported from `pion/laravel-chunk-upload` v1.6.3 (MIT), `src/Save/*` and `src/FileMerger.php`.

use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::thread;
use std::time::Instant;

use tracing::{debug, info};

use crate::{
    ChunkProgressResponse, ChunkUploadError, CoreConfig, DetectedHandler, HandlerKind, LocalChunkStorage,
    SaveMode, StorageKey, UploadPayload, UploadSource, floor_percentage, sanitize_display_name,
};

/// A completed upload file returned by [`SaveResult::file`] once [`SaveResult::is_finished`] is
/// `true`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AssembledFile {
    path: Option<PathBuf>,
    relative_path: Option<String>,
    in_memory_bytes: Option<Vec<u8>>,
    client_original_name: String,
    client_mime_type: Option<String>,
    size: u64,
}

impl AssembledFile {
    /// Creates an `AssembledFile` backed by a file on disk.
    #[must_use]
    pub fn from_disk(
        path: PathBuf,
        relative_path: Option<String>,
        client_original_name: String,
        client_mime_type: Option<String>,
        size: u64,
    ) -> Self {
        Self {
            path: Some(path),
            relative_path,
            in_memory_bytes: None,
            client_original_name,
            client_mime_type,
            size,
        }
    }

    /// Creates an `AssembledFile` backed by an in-memory single upload payload.
    #[must_use]
    pub fn from_memory(
        bytes: Vec<u8>,
        client_original_name: String,
        client_mime_type: Option<String>,
    ) -> Self {
        let size = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
        Self {
            path: None,
            relative_path: None,
            in_memory_bytes: Some(bytes),
            client_original_name,
            client_mime_type,
            size,
        }
    }

    /// Returns the filesystem path of the assembled file, if stored on disk.
    #[must_use]
    pub fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }

    /// Returns the path relative to the chunk storage disk root, if stored in chunk storage.
    #[must_use]
    pub fn relative_path(&self) -> Option<&str> {
        self.relative_path.as_deref()
    }

    /// Returns the untrusted client-provided original filename.
    ///
    /// PHP equivalent: `$file->getClientOriginalName()`.
    #[must_use]
    pub fn client_original_name(&self) -> &str {
        &self.client_original_name
    }

    /// Returns a display-safe sanitized basename derived from `client_original_name`.
    #[must_use]
    pub fn safe_client_name(&self) -> String {
        sanitize_display_name(&self.client_original_name)
    }

    /// Returns the client-reported MIME type, if any.
    ///
    /// PHP equivalent: `$file->getClientMimeType()`.
    #[must_use]
    pub fn client_mime_type(&self) -> Option<&str> {
        self.client_mime_type.as_deref()
    }

    /// Returns the assembled file size in bytes.
    #[must_use]
    pub const fn size(&self) -> u64 {
        self.size
    }

    /// Reads the entire assembled file into memory.
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError::Storage`] on I/O failure.
    pub fn read_bytes(&self) -> Result<Vec<u8>, ChunkUploadError> {
        if let Some(bytes) = &self.in_memory_bytes {
            return Ok(bytes.clone());
        }
        let path = self.path.as_deref().ok_or_else(|| {
            ChunkUploadError::Storage("assembled file has no backing path or bytes".to_owned())
        })?;
        fs::read(path)
            .map_err(|err| ChunkUploadError::Storage(format!("failed to read assembled file: {err}")))
    }

    /// Moves (or copies + removes across filesystems) the assembled file to `destination`.
    ///
    /// PHP equivalent: `$file->move($directory, $name)`.
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError::Storage`] if the destination cannot be written.
    pub fn move_to(&self, destination: impl AsRef<Path>) -> Result<PathBuf, ChunkUploadError> {
        let dest = destination.as_ref();
        if let Some(parent) = dest.parent()
            && !parent.as_os_str().is_empty()
        {
            fs::create_dir_all(parent).map_err(|err| {
                ChunkUploadError::Storage(format!(
                    "failed to create destination directory {}: {err}",
                    parent.display()
                ))
            })?;
        }

        if let Some(bytes) = &self.in_memory_bytes {
            fs::write(dest, bytes).map_err(|err| {
                ChunkUploadError::Storage(format!("failed to write destination file: {err}"))
            })?;
            return Ok(dest.to_path_buf());
        }

        let src = self
            .path
            .as_deref()
            .ok_or_else(|| ChunkUploadError::Storage("assembled file has no backing path".to_owned()))?;

        match fs::rename(src, dest) {
            Ok(()) => Ok(dest.to_path_buf()),
            Err(_) => {
                fs::copy(src, dest).map_err(|err| {
                    ChunkUploadError::Storage(format!("failed to copy assembled file: {err}"))
                })?;
                let _ = fs::remove_file(src);
                Ok(dest.to_path_buf())
            }
        }
    }

    /// Deletes the backing assembled file from disk, if present.
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError::Storage`] on I/O failure.
    pub fn delete(&self) -> Result<(), ChunkUploadError> {
        if let Some(path) = &self.path {
            match fs::remove_file(path) {
                Ok(()) => {}
                Err(err) if err.kind() == io::ErrorKind::NotFound => {}
                Err(err) => {
                    return Err(ChunkUploadError::Storage(format!(
                        "failed to delete assembled file: {err}"
                    )));
                }
            }
        }
        Ok(())
    }
}

/// Result of handling one upload request (single file, intermediate chunk, or final assembled file).
///
/// PHP equivalent: `AbstractSave`, `SingleSave`, `ChunkSave`, and `ParallelSave`.
#[derive(Debug, Clone)]
pub struct SaveResult {
    finished: bool,
    valid: bool,
    handler: DetectedHandler,
    assembled_file: Option<AssembledFile>,
    uploaded_chunk: UploadPayload,
}

impl SaveResult {
    /// Constructs a `SaveResult` (useful for custom storage adapters).
    #[must_use]
    pub fn new(
        finished: bool,
        valid: bool,
        handler: DetectedHandler,
        assembled_file: Option<AssembledFile>,
        uploaded_chunk: UploadPayload,
    ) -> Self {
        Self {
            finished,
            valid,
            handler,
            assembled_file,
            uploaded_chunk,
        }
    }

    /// Returns `true` when the upload is complete and [`file`](Self::file) holds the assembled file.
    ///
    /// PHP equivalent: `AbstractSave::isFinished()`.
    #[must_use]
    pub const fn is_finished(&self) -> bool {
        self.finished && self.valid
    }

    /// Returns whether the received file/chunk passed upload validation.
    ///
    /// PHP equivalent: `AbstractSave::isValid()`.
    #[must_use]
    pub const fn is_valid(&self) -> bool {
        self.valid
    }

    /// Returns the upload completion percentage (`0..=100`).
    ///
    /// PHP equivalent: `$save->handler()->getPercentageDone()`.
    #[must_use]
    pub const fn percentage_done(&self) -> u8 {
        self.handler.percentage_done()
    }

    /// Returns the detected handler metadata.
    ///
    /// PHP equivalent: `AbstractSave::handler()`.
    #[must_use]
    pub const fn handler(&self) -> &DetectedHandler {
        &self.handler
    }

    /// Returns the detected [`HandlerKind`].
    #[must_use]
    pub const fn handler_kind(&self) -> &HandlerKind {
        self.handler.kind()
    }

    /// Returns the storage key for chunked uploads (`None` for single uploads).
    #[must_use]
    pub const fn storage_key(&self) -> Option<&StorageKey> {
        self.handler.storage_key()
    }

    /// Returns the completed [`AssembledFile`] when [`is_finished`](Self::is_finished) is `true`.
    ///
    /// PHP equivalent: `AbstractSave::getFile()` when finished.
    #[must_use]
    pub const fn file(&self) -> Option<&AssembledFile> {
        if self.finished {
            self.assembled_file.as_ref()
        } else {
            None
        }
    }

    /// Consumes the `SaveResult` and returns the completed [`AssembledFile`] if finished.
    #[must_use]
    pub fn into_file(self) -> Option<AssembledFile> {
        if self.finished { self.assembled_file } else { None }
    }

    /// Always returns the uploaded chunk payload from this request.
    ///
    /// PHP equivalent: `AbstractSave::getUploadedFile()`.
    #[must_use]
    pub const fn uploaded_chunk(&self) -> &UploadPayload {
        &self.uploaded_chunk
    }

    /// Builds the standard in-progress JSON response (`{"done": <pct>, "status": true}`).
    #[must_use]
    pub const fn progress_response(&self) -> ChunkProgressResponse {
        ChunkProgressResponse::new(self.handler.percentage_done())
    }
}

/// Executes the appropriate save strategy (`SingleSave`, `ChunkSave`, or `ParallelSave`) against
/// [`LocalChunkStorage`].
///
/// # Errors
///
/// Returns quota, range, missing-chunk, unsafe-path, or storage errors.
pub fn save_chunk_local(
    payload: UploadPayload,
    handler: DetectedHandler,
    storage: &LocalChunkStorage,
    config: &CoreConfig,
) -> Result<SaveResult, ChunkUploadError> {
    config.validate()?;
    handler.validate_for_save(config)?;

    // Enforce chunk and total size quotas on the payload before touching disk.
    let single_limit = if handler.save_mode() == SaveMode::Single {
        config.quotas.max_total_size
    } else {
        config.quotas.max_chunk_size
    };
    if payload.size() > single_limit {
        return if handler.save_mode() == SaveMode::Single {
            Err(ChunkUploadError::TotalSizeExceeded {
                actual: payload.size(),
                max: config.quotas.max_total_size,
            })
        } else {
            Err(ChunkUploadError::ChunkTooLarge {
                actual: payload.size(),
                max: config.quotas.max_chunk_size,
            })
        };
    }

    match handler.save_mode() {
        SaveMode::Single => save_single(payload, handler),
        SaveMode::Sequential => save_sequential(payload, handler, storage, config),
        SaveMode::Parallel => save_parallel(payload, handler, storage, config),
    }
}

fn save_single(payload: UploadPayload, handler: DetectedHandler) -> Result<SaveResult, ChunkUploadError> {
    let assembled = match payload.source() {
        UploadSource::FilePath(path) => AssembledFile::from_disk(
            path.clone(),
            None,
            payload.client_original_name().to_owned(),
            payload.client_mime_type().map(str::to_owned),
            payload.size(),
        ),
        UploadSource::Bytes(bytes) => AssembledFile::from_memory(
            bytes.clone(),
            payload.client_original_name().to_owned(),
            payload.client_mime_type().map(str::to_owned),
        ),
    };

    Ok(SaveResult::new(
        true,
        payload.is_valid(),
        handler,
        Some(assembled),
        payload,
    ))
}

fn save_sequential(
    payload: UploadPayload,
    handler: DetectedHandler,
    storage: &LocalChunkStorage,
    config: &CoreConfig,
) -> Result<SaveResult, ChunkUploadError> {
    let key = handler
        .storage_key()
        .ok_or_else(|| ChunkUploadError::Storage("missing storage key for sequential save".to_owned()))?
        .clone();

    // Validate Content-Range chunk byte length matches payload before acquiring lock.
    if let Some(range) = handler.content_range() {
        let expected_len = range.expected_chunk_len();
        if payload.size() != expected_len {
            return Err(ChunkUploadError::InvalidContentRange(format!(
                "uploaded chunk length {} does not match Content-Range length {}",
                payload.size(),
                expected_len
            )));
        }
    }

    let is_last = handler.is_last_chunk();
    let mut final_assembled: Option<AssembledFile> = None;

    storage.with_upload_lock(&key, || {
        let upload_dir_rel = key.upload_dir(storage.chunks_root());
        storage.ensure_dir_inside_chunks(&upload_dir_rel)?;

        let staging_rel = key.sequential_staging_path(storage.chunks_root());
        let staging_abs = storage.resolve_inside_chunks(&staging_rel)?;
        let merged_rel = key.merged_file_path(storage.chunks_root());
        let merged_abs = storage.resolve_inside_chunks(&merged_rel)?;

        if handler.is_first_chunk() {
            remove_if_exists(&staging_abs)?;
            remove_if_exists(&merged_abs)?;
        }

        let current_size = match fs::symlink_metadata(&staging_abs) {
            Ok(meta) => {
                if meta.file_type().is_symlink() || !meta.file_type().is_file() {
                    return Err(ChunkUploadError::UnsafePath(
                        "sequential staging file must be a regular file".to_owned(),
                    ));
                }
                meta.len()
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => 0,
            Err(err) => {
                return Err(ChunkUploadError::Storage(format!(
                    "failed to stat sequential staging file: {err}"
                )));
            }
        };

        // Strict non-overlapping, contiguous Content-Range validation.
        if let Some(range) = handler.content_range() {
            if range.bytes_start < current_size {
                return Err(ChunkUploadError::InvalidContentRange(format!(
                    "overlapping Content-Range: start byte {} is behind already received {} bytes",
                    range.bytes_start, current_size
                )));
            }
            if range.bytes_start > current_size {
                return Err(ChunkUploadError::InvalidContentRange(format!(
                    "non-contiguous Content-Range: expected start byte {}, got {}",
                    current_size, range.bytes_start
                )));
            }
        }

        let projected_total = current_size.saturating_add(payload.size());
        if projected_total > config.quotas.max_total_size {
            return Err(ChunkUploadError::TotalSizeExceeded {
                actual: projected_total,
                max: config.quotas.max_total_size,
            });
        }

        let remaining_quota = config.quotas.max_total_size.saturating_sub(current_size);
        let write_cap = config.quotas.max_chunk_size.min(remaining_quota);

        let mut staging_file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&staging_abs)
            .map_err(|err| {
                ChunkUploadError::Storage(format!("failed to open sequential staging file: {err}"))
            })?;

        let written = payload.copy_bounded_to(&mut staging_file, write_cap)?;
        staging_file.flush().map_err(|err| {
            ChunkUploadError::Storage(format!("failed to flush sequential staging file: {err}"))
        })?;
        drop(staging_file);

        let new_total = current_size.saturating_add(written);

        if is_last {
            if let Some(range) = handler.content_range()
                && new_total != range.bytes_total
            {
                return Err(ChunkUploadError::InvalidContentRange(format!(
                    "assembled size {new_total} does not match Content-Range total {}",
                    range.bytes_total
                )));
            }

            if let Ok(meta) = fs::symlink_metadata(&merged_abs)
                && meta.file_type().is_symlink()
            {
                return Err(ChunkUploadError::UnsafePath(
                    "merged target path is a symbolic link".to_owned(),
                ));
            }

            fs::rename(&staging_abs, &merged_abs).map_err(|err| {
                ChunkUploadError::Storage(format!("failed to atomically finalize sequential upload: {err}"))
            })?;
            storage.cleanup_upload_dir(&key);

            final_assembled = Some(AssembledFile::from_disk(
                merged_abs,
                Some(merged_rel),
                payload.client_original_name().to_owned(),
                payload.client_mime_type().map(str::to_owned),
                new_total,
            ));
        }

        Ok(())
    })?;

    if is_last {
        storage.cleanup_lock_file(&key);
    }

    Ok(SaveResult::new(
        is_last,
        payload.is_valid(),
        handler,
        final_assembled,
        payload,
    ))
}

fn save_parallel(
    payload: UploadPayload,
    mut handler: DetectedHandler,
    storage: &LocalChunkStorage,
    config: &CoreConfig,
) -> Result<SaveResult, ChunkUploadError> {
    let key = handler
        .storage_key()
        .ok_or_else(|| ChunkUploadError::Storage("missing storage key for parallel save".to_owned()))?
        .clone();

    let chunk_index = handler.current_chunk().ok_or_else(|| {
        ChunkUploadError::InvalidChunkParameters("parallel upload missing chunk index".to_owned())
    })?;
    let total_chunks = handler.total_chunks().ok_or_else(|| {
        ChunkUploadError::InvalidChunkParameters("parallel upload missing total chunks".to_owned())
    })?;

    // Step 1: Write this chunk atomically under the per-upload lock and inspect progress.
    let part_rel = key.part_path(storage.chunks_root(), chunk_index)?;
    let temp_rel = key.part_temp_path(storage.chunks_root(), chunk_index, storage.next_temp_nonce());

    let mut finished = false;
    let mut assembled: Option<AssembledFile> = None;

    let need_poll = storage.with_upload_lock(&key, || {
        let upload_dir_rel = key.upload_dir(storage.chunks_root());
        storage.ensure_dir_inside_chunks(&upload_dir_rel)?;

        storage.write_payload_atomic(&part_rel, &temp_rel, &payload, config.quotas.max_chunk_size)?;

        let parts = storage.list_parallel_parts(&key)?;
        let valid_parts: Vec<(u64, PathBuf)> = parts
            .into_iter()
            .filter(|(idx, _)| *idx >= 1 && *idx <= total_chunks)
            .collect();

        let found_count = u64::try_from(valid_parts.len()).unwrap_or(u64::MAX);
        let pct = floor_percentage(found_count, total_chunks);
        handler.set_percentage_done(pct);

        if config.logging_enabled {
            debug!(
                handler = %handler.kind(),
                client_name = %payload.safe_client_name(),
                chunk_index,
                total_chunks,
                found_chunks_count = found_count,
                percentage_done = pct,
                "chunk-upload.parallel.chunk-stored"
            );
        }

        let all_present = has_contiguous_parts(&valid_parts, total_chunks);

        if handler.requires_final_chunk_on_last_chunk() {
            if handler.is_last_chunk() {
                if all_present {
                    let merged =
                        finalize_parallel_merge(&key, &valid_parts, &handler, &payload, storage, config)?;
                    assembled = Some(merged);
                    finished = true;
                    return Ok(false);
                }
                // Release lock and poll for sibling chunks to finish arriving.
                return Ok(true);
            }
            Ok(false)
        } else if all_present {
            // Dropzone mode: whichever request completes the full set 1..=total_chunks performs
            // the atomic merge under the exclusive lock.
            let merged = finalize_parallel_merge(&key, &valid_parts, &handler, &payload, storage, config)?;
            assembled = Some(merged);
            finished = true;
            Ok(false)
        } else {
            Ok(false)
        }
    })?;

    // Step 2: If requires_final_chunk_on_last_chunk() and this was the last chunk, poll until
    // all chunks 1..=total_chunks are present or parallel_merge_wait expires (matching PHP 500ms).
    if need_poll {
        let start = Instant::now();
        let poll_interval = config
            .parallel_poll_interval
            .max(std::time::Duration::from_millis(5));

        loop {
            let done_now = storage.with_upload_lock(&key, || {
                let parts = storage.list_parallel_parts(&key)?;
                let valid_parts: Vec<(u64, PathBuf)> = parts
                    .into_iter()
                    .filter(|(idx, _)| *idx >= 1 && *idx <= total_chunks)
                    .collect();

                let found_count = u64::try_from(valid_parts.len()).unwrap_or(u64::MAX);
                let pct = floor_percentage(found_count, total_chunks);
                handler.set_percentage_done(pct);

                if config.logging_enabled {
                    debug!(
                        handler = %handler.kind(),
                        found_chunks_count = found_count,
                        total_chunks,
                        percentage_done = pct,
                        "chunk-upload.parallel.polling"
                    );
                }

                if has_contiguous_parts(&valid_parts, total_chunks) {
                    let merged =
                        finalize_parallel_merge(&key, &valid_parts, &handler, &payload, storage, config)?;
                    assembled = Some(merged);
                    finished = true;
                    return Ok(true);
                }

                Ok(false)
            })?;

            if done_now {
                break;
            }
            if start.elapsed() >= config.parallel_merge_wait {
                // Final check: return MissingChunkFiles (never merge an incomplete file!).
                let found = storage.with_upload_lock(&key, || {
                    let parts = storage.list_parallel_parts(&key)?;
                    Ok(u64::try_from(parts.len()).unwrap_or(u64::MAX))
                })?;
                return Err(ChunkUploadError::MissingChunkFiles {
                    expected: total_chunks,
                    found,
                });
            }

            thread::sleep(poll_interval);
        }
    }

    if finished {
        storage.cleanup_lock_file(&key);
    }

    Ok(SaveResult::new(
        finished,
        payload.is_valid(),
        handler,
        assembled,
        payload,
    ))
}

fn finalize_parallel_merge(
    key: &StorageKey,
    valid_parts: &[(u64, PathBuf)],
    handler: &DetectedHandler,
    payload: &UploadPayload,
    storage: &LocalChunkStorage,
    config: &CoreConfig,
) -> Result<AssembledFile, ChunkUploadError> {
    let total_chunks = handler.total_chunks().unwrap_or(0);
    if !has_contiguous_parts(valid_parts, total_chunks) {
        return Err(ChunkUploadError::MissingChunkFiles {
            expected: total_chunks,
            found: u64::try_from(valid_parts.len()).unwrap_or(u64::MAX),
        });
    }

    let ordered_paths: Vec<PathBuf> = valid_parts.iter().map(|(_, p)| p.clone()).collect();
    let merged_rel = key.merged_file_path(storage.chunks_root());

    if config.logging_enabled {
        debug!(
            handler = %handler.kind(),
            chunk_files_count = ordered_paths.len(),
            merged_path = %merged_rel,
            "chunk-upload.parallel.merge-starting"
        );
    }

    let (merged_abs, total_bytes) =
        storage.merge_parts_atomic(key, &ordered_paths, config.quotas.max_total_size)?;

    storage.cleanup_upload_dir(key);

    if config.logging_enabled {
        info!(
            handler = %handler.kind(),
            chunk_files_count = ordered_paths.len(),
            total_bytes,
            merged_path = %merged_rel,
            "chunk-upload.parallel.merge-finished"
        );
    }

    Ok(AssembledFile::from_disk(
        merged_abs,
        Some(merged_rel),
        payload.client_original_name().to_owned(),
        payload.client_mime_type().map(str::to_owned),
        total_bytes,
    ))
}

/// Checks that `parts` (already sorted by index) contains every index `1..=total_chunks` with no
/// gaps or duplicates.
pub fn has_contiguous_parts<T>(parts: &[(u64, T)], total_chunks: u64) -> bool {
    if total_chunks == 0 || u64::try_from(parts.len()).ok() != Some(total_chunks) {
        return false;
    }
    parts
        .iter()
        .enumerate()
        .all(|(i, (idx, _))| u64::try_from(i + 1).ok() == Some(*idx))
}

fn remove_if_exists(path: &Path) -> Result<(), ChunkUploadError> {
    match fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(ChunkUploadError::UnsafePath(format!(
                    "refused to remove symbolic link {}",
                    path.display()
                )));
            }
            fs::remove_file(path).map_err(|err| {
                ChunkUploadError::Storage(format!("failed to remove stale partial file: {err}"))
            })
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(ChunkUploadError::Storage(format!(
            "failed to inspect partial file: {err}"
        ))),
    }
}

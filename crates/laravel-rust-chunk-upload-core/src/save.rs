//! Single, sequential, and parallel chunk save flows and assembled file handle.
//!
//! Ported from `pion/laravel-chunk-upload` v1.6.3 (MIT), `src/Save/*` and `src/FileMerger.php`.

use std::fs::{self, OpenOptions};
use std::io::{self, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use tracing::{debug, info};

use crate::storage::open_regular_nofollow;
use crate::{
    ChunkProgressResponse, ChunkUploadError, CoreConfig, DetectedHandler, HandlerKind, LocalChunkStorage,
    ManifestMode, SaveMode, StorageKey, UploadManifest, UploadPayload, floor_percentage,
    sanitize_display_name,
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
/// Returns quota, range, missing-chunk, already-completed, unsafe-path, or storage errors.
pub fn save_chunk_local(
    payload: UploadPayload,
    handler: DetectedHandler,
    storage: &LocalChunkStorage,
    config: &CoreConfig,
) -> Result<SaveResult, ChunkUploadError> {
    config.validate()?;
    handler.validate_for_save(config)?;

    // Pre-check metadata size before touching storage; actual streamed byte count is also enforced
    // while reading from the opened file descriptor.
    let single_limit = if handler.save_mode() == SaveMode::Single {
        config
            .quotas
            .max_single_file_size
            .min(config.quotas.max_total_size)
    } else {
        config.quotas.max_chunk_size
    };
    if payload.size() > single_limit {
        return if handler.save_mode() == SaveMode::Single {
            Err(ChunkUploadError::TotalSizeExceeded {
                actual: payload.size(),
                max: single_limit,
            })
        } else {
            Err(ChunkUploadError::ChunkTooLarge {
                actual: payload.size(),
                max: config.quotas.max_chunk_size,
            })
        };
    }

    match handler.save_mode() {
        SaveMode::Single => save_single(payload, handler, storage, single_limit),
        SaveMode::Sequential => save_sequential(payload, handler, storage, config),
        SaveMode::Parallel => save_parallel(payload, handler, storage, config),
    }
}

fn save_single(
    payload: UploadPayload,
    handler: DetectedHandler,
    storage: &LocalChunkStorage,
    single_limit: u64,
) -> Result<SaveResult, ChunkUploadError> {
    let now_nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let key = StorageKey::unique_single(
        payload.client_original_name(),
        storage.next_temp_nonce(),
        now_nanos,
    );
    let dest_rel = key.merged_file_path(storage.chunks_root());
    let temp_rel = key.merge_temp_path(storage.chunks_root(), storage.next_temp_nonce());

    // Stream from an opened O_NOFOLLOW handle into an isolated server-generated path inside
    // chunks_root so the validated bytes cannot be mutated out-of-band after validation.
    let written = storage
        .write_payload_atomic(&dest_rel, &temp_rel, &payload, single_limit)
        .map_err(|err| match err {
            ChunkUploadError::ChunkTooLarge { actual, max } => {
                ChunkUploadError::TotalSizeExceeded { actual, max }
            }
            other => other,
        })?;
    let dest_abs = storage.resolve_inside_chunks(&dest_rel)?;

    let assembled = AssembledFile::from_disk(
        dest_abs,
        Some(dest_rel),
        payload.client_original_name().to_owned(),
        payload.client_mime_type().map(str::to_owned),
        written,
    );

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
        let existing_manifest = storage.read_manifest(&key)?;
        if let Some(ref m) = existing_manifest
            && m.completed
        {
            return Err(ChunkUploadError::UploadAlreadyCompleted);
        }

        let upload_dir_rel = key.upload_dir(storage.chunks_root());
        storage.ensure_dir_inside_chunks(&upload_dir_rel)?;

        let staging_rel = key.sequential_staging_path(storage.chunks_root());
        let staging_abs = storage.resolve_inside_chunks(&staging_rel)?;
        let merged_rel = key.merged_file_path(storage.chunks_root());
        let merged_abs = storage.resolve_inside_chunks(&merged_rel)?;

        let mut manifest = if let Some(range) = handler.content_range() {
            if range.is_first_chunk() {
                if let Some(ref existing) = existing_manifest
                    && existing.received_chunks > 1
                {
                    return Err(ChunkUploadError::InvalidContentRange(format!(
                        "overlapping Content-Range: cannot reset upload after {} committed chunks",
                        existing.received_chunks
                    )));
                }
                remove_if_exists(&staging_abs)?;
                remove_if_exists(&merged_abs)?;
                UploadManifest::new_sequential_range(range.bytes_total())
            } else {
                let m = existing_manifest.ok_or_else(|| {
                    ChunkUploadError::InvalidContentRange(format!(
                        "non-contiguous Content-Range: expected start byte 0, got {}",
                        range.bytes_start()
                    ))
                })?;
                if m.mode != ManifestMode::SequentialRange
                    || m.declared_total_bytes != Some(range.bytes_total())
                {
                    return Err(ChunkUploadError::InvalidContentRange(
                        "Content-Range total does not match established upload".to_owned(),
                    ));
                }
                m
            }
        } else {
            let current_chunk = handler.current_chunk().ok_or_else(|| {
                ChunkUploadError::InvalidChunkParameters("sequential upload missing chunk index".to_owned())
            })?;
            let total_chunks = handler.total_chunks().ok_or_else(|| {
                ChunkUploadError::InvalidChunkParameters("sequential upload missing total chunks".to_owned())
            })?;

            if handler.is_first_chunk() {
                if let Some(ref existing) = existing_manifest
                    && existing.received_chunks > 1
                {
                    return Err(ChunkUploadError::InvalidChunkParameters(format!(
                        "out-of-order sequential chunk 1: upload already has {} committed chunks",
                        existing.received_chunks
                    )));
                }
                remove_if_exists(&staging_abs)?;
                remove_if_exists(&merged_abs)?;
                UploadManifest::new_sequential_indexed(total_chunks, handler.declared_total_size())
            } else {
                let m = existing_manifest.ok_or_else(|| {
                    ChunkUploadError::InvalidChunkParameters(format!(
                        "out-of-order sequential chunk {current_chunk}: upload has not received chunk 1"
                    ))
                })?;
                if m.mode != ManifestMode::SequentialIndexed || m.total_chunks != Some(total_chunks) {
                    return Err(ChunkUploadError::InvalidChunkParameters(
                        "sequential chunk total does not match established upload".to_owned(),
                    ));
                }
                if m.next_chunk_index != Some(current_chunk) {
                    return Err(ChunkUploadError::InvalidChunkParameters(format!(
                        "out-of-order sequential chunk {current_chunk}: expected chunk {:?}",
                        m.next_chunk_index
                    )));
                }
                m
            }
        };

        let next_received = manifest.received_chunks.saturating_add(1);
        if next_received > config.quotas.max_chunk_count {
            return Err(ChunkUploadError::ChunkCountExceeded {
                count: next_received,
                max: config.quotas.max_chunk_count,
            });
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

        if current_size != manifest.bytes_written {
            return Err(ChunkUploadError::Storage(format!(
                "sequential staging size {current_size} does not match manifest offset {}",
                manifest.bytes_written
            )));
        }

        if let Some(range) = handler.content_range() {
            if range.bytes_start() < current_size {
                return Err(ChunkUploadError::InvalidContentRange(format!(
                    "overlapping Content-Range: start byte {} is behind already received {} bytes",
                    range.bytes_start(),
                    current_size
                )));
            }
            if range.bytes_start() > current_size {
                return Err(ChunkUploadError::InvalidContentRange(format!(
                    "non-contiguous Content-Range: expected start byte {}, got {}",
                    current_size,
                    range.bytes_start()
                )));
            }
        }

        let remaining_quota = config.quotas.max_total_size.saturating_sub(current_size);
        let write_cap = config.quotas.max_chunk_size.min(remaining_quota);

        // Open staging file with read+write+create (not append) and seek to `current_size` so
        // any partial write or validation mismatch can be rolled back cleanly via `set_len(current_size)`.
        let mut opts = OpenOptions::new();
        opts.create(true).read(true).write(true);
        let mut staging_file = open_regular_nofollow(&staging_abs, &mut opts)?;
        staging_file.seek(SeekFrom::Start(current_size)).map_err(|err| {
            ChunkUploadError::Storage(format!("failed to seek sequential staging file: {err}"))
        })?;

        let rollback_staging = |mut file: fs::File| {
            let _ = file.set_len(current_size);
            let _ = file.flush();
            drop(file);
            if current_size == 0 {
                let _ = fs::remove_file(&staging_abs);
            }
        };

        let written = match payload.copy_bounded_to(&mut staging_file, write_cap) {
            Ok(n) => n,
            Err(err) => {
                rollback_staging(staging_file);
                return Err(match err {
                    ChunkUploadError::ChunkTooLarge { actual, .. }
                        if actual <= config.quotas.max_chunk_size =>
                    {
                        ChunkUploadError::TotalSizeExceeded {
                            actual: current_size.saturating_add(actual),
                            max: config.quotas.max_total_size,
                        }
                    }
                    other => other,
                });
            }
        };

        // Re-check exact Content-Range length against actual bytes streamed from the handle.
        if let Some(range) = handler.content_range()
            && written != range.expected_chunk_len()
        {
            rollback_staging(staging_file);
            return Err(ChunkUploadError::InvalidContentRange(format!(
                "streamed chunk length {written} does not match Content-Range length {}",
                range.expected_chunk_len()
            )));
        }

        let new_total = current_size.saturating_add(written);
        if is_last {
            if let Some(range) = handler.content_range()
                && new_total != range.bytes_total()
            {
                rollback_staging(staging_file);
                return Err(ChunkUploadError::InvalidContentRange(format!(
                    "assembled size {new_total} does not match Content-Range total {}",
                    range.bytes_total()
                )));
            }
            if handler.content_range().is_none()
                && let Some(expected_total) = manifest.declared_total_bytes
                && new_total != expected_total
            {
                rollback_staging(staging_file);
                return Err(ChunkUploadError::InvalidChunkParameters(format!(
                    "assembled size {new_total} does not match declared total size {expected_total}"
                )));
            }
        }

        if let Err(err) = staging_file.flush() {
            rollback_staging(staging_file);
            return Err(ChunkUploadError::Storage(format!(
                "failed to flush sequential staging file: {err}"
            )));
        }

        manifest.received_chunks = next_received;
        manifest.bytes_written = new_total;
        if let Some(current_chunk) = handler.current_chunk() {
            manifest.next_chunk_index = Some(current_chunk.saturating_add(1));
        }

        if is_last {
            drop(staging_file);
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
            manifest.completed = true;
            storage.write_manifest_atomic(&key, &manifest)?;
            storage.cleanup_upload_dir(&key);

            final_assembled = Some(AssembledFile::from_disk(
                merged_abs,
                Some(merged_rel),
                payload.client_original_name().to_owned(),
                payload.client_mime_type().map(str::to_owned),
                new_total,
            ));
        } else {
            if let Err(err) = storage.write_manifest_atomic(&key, &manifest) {
                rollback_staging(staging_file);
                return Err(err);
            }
            drop(staging_file);
        }

        Ok(())
    })?;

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

    let part_rel = key.part_path(storage.chunks_root(), chunk_index)?;
    let temp_rel = key.part_temp_path(storage.chunks_root(), chunk_index, storage.next_temp_nonce());

    let mut finished = false;
    let mut assembled: Option<AssembledFile> = None;

    let need_poll = storage.with_upload_lock(&key, || {
        let mut manifest = match storage.read_manifest(&key)? {
            Some(mut existing) => {
                existing.validate_parallel_chunk(total_chunks, handler.declared_total_size())?;
                existing
            }
            None => UploadManifest::new_parallel(total_chunks, handler.declared_total_size()),
        };

        let upload_dir_rel = key.upload_dir(storage.chunks_root());
        storage.ensure_dir_inside_chunks(&upload_dir_rel)?;

        // Stage to temporary file first so actual streamed bytes are measured against
        // `max_chunk_size` AND budgeted against `max_total_size` BEFORE installing the part.
        let (temp_abs, incoming_written) =
            storage.stage_payload_temp(&temp_rel, &payload, config.quotas.max_chunk_size)?;

        let existing_parts = match storage.list_parallel_parts(&key) {
            Ok(parts) => parts,
            Err(err) => {
                let _ = fs::remove_file(&temp_abs);
                return Err(err);
            }
        };
        let stored_total: u64 = existing_parts
            .iter()
            .fold(0u64, |acc, (_, len)| acc.saturating_add(*len));
        let prev_part_size = existing_parts
            .iter()
            .find(|(idx, _)| *idx == chunk_index)
            .map_or(0, |(_, len)| *len);
        let projected_total = stored_total
            .saturating_sub(prev_part_size)
            .saturating_add(incoming_written);

        if projected_total > config.quotas.max_total_size {
            let _ = fs::remove_file(&temp_abs);
            return Err(ChunkUploadError::TotalSizeExceeded {
                actual: projected_total,
                max: config.quotas.max_total_size,
            });
        }

        storage.install_staged_temp(&temp_abs, &part_rel)?;
        storage.write_manifest_atomic(&key, &manifest)?;

        let parts = storage.list_parallel_parts(&key)?;
        let found_count = u64::try_from(parts.len()).unwrap_or(u64::MAX);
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

        let all_present = has_contiguous_parts(&parts, total_chunks);

        if handler.requires_final_chunk_on_last_chunk() {
            if handler.is_last_chunk() {
                if all_present {
                    let merged = finalize_parallel_merge(
                        &key,
                        &parts,
                        &mut manifest,
                        &handler,
                        &payload,
                        storage,
                        config,
                    )?;
                    assembled = Some(merged);
                    finished = true;
                    return Ok(false);
                }
                return Ok(true);
            }
            Ok(false)
        } else if all_present {
            let merged =
                finalize_parallel_merge(&key, &parts, &mut manifest, &handler, &payload, storage, config)?;
            assembled = Some(merged);
            finished = true;
            Ok(false)
        } else {
            Ok(false)
        }
    })?;

    if need_poll {
        let start = Instant::now();
        let poll_interval = config
            .parallel_poll_interval
            .max(std::time::Duration::from_millis(5));

        loop {
            let done_now = storage.with_upload_lock(&key, || {
                let mut manifest = match storage.read_manifest(&key)? {
                    Some(m) if m.completed => return Err(ChunkUploadError::UploadAlreadyCompleted),
                    Some(m) => m,
                    None => UploadManifest::new_parallel(total_chunks, handler.declared_total_size()),
                };

                let parts = storage.list_parallel_parts(&key)?;
                let found_count = u64::try_from(parts.len()).unwrap_or(u64::MAX);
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

                if has_contiguous_parts(&parts, total_chunks) {
                    let merged = finalize_parallel_merge(
                        &key,
                        &parts,
                        &mut manifest,
                        &handler,
                        &payload,
                        storage,
                        config,
                    )?;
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
                // Re-check once more under lock; if still incomplete, roll back the final part so
                // Resumable.js / Flow.js `testChunks` GET probes do not deadlock a retry.
                let final_check = storage.with_upload_lock(&key, || {
                    let mut manifest = match storage.read_manifest(&key)? {
                        Some(m) if m.completed => return Err(ChunkUploadError::UploadAlreadyCompleted),
                        Some(m) => m,
                        None => UploadManifest::new_parallel(total_chunks, handler.declared_total_size()),
                    };
                    let parts = storage.list_parallel_parts(&key)?;
                    if has_contiguous_parts(&parts, total_chunks) {
                        let merged = finalize_parallel_merge(
                            &key,
                            &parts,
                            &mut manifest,
                            &handler,
                            &payload,
                            storage,
                            config,
                        )?;
                        assembled = Some(merged);
                        finished = true;
                        return Ok(None);
                    }
                    let found = u64::try_from(parts.len()).unwrap_or(u64::MAX);
                    let part_abs = storage.resolve_inside_chunks(&part_rel)?;
                    remove_if_exists(&part_abs)?;
                    Ok(Some(found))
                })?;

                if let Some(found) = final_check {
                    return Err(ChunkUploadError::MissingChunkFiles {
                        expected: total_chunks,
                        found,
                    });
                }
                break;
            }

            thread::sleep(poll_interval);
        }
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
    parts: &[(u64, u64)],
    manifest: &mut UploadManifest,
    handler: &DetectedHandler,
    payload: &UploadPayload,
    storage: &LocalChunkStorage,
    config: &CoreConfig,
) -> Result<AssembledFile, ChunkUploadError> {
    let total_chunks = manifest
        .total_chunks
        .or_else(|| handler.total_chunks())
        .unwrap_or(0);
    if !has_contiguous_parts(parts, total_chunks) {
        return Err(ChunkUploadError::MissingChunkFiles {
            expected: total_chunks,
            found: u64::try_from(parts.len()).unwrap_or(u64::MAX),
        });
    }

    let ordered_indices: Vec<u64> = parts.iter().map(|(idx, _)| *idx).collect();
    let merged_rel = key.merged_file_path(storage.chunks_root());

    if config.logging_enabled {
        debug!(
            handler = %handler.kind(),
            chunk_files_count = ordered_indices.len(),
            merged_path = %merged_rel,
            "chunk-upload.parallel.merge-starting"
        );
    }

    let (merged_abs, total_bytes) =
        storage.merge_parts_atomic(key, &ordered_indices, config.quotas.max_total_size)?;

    if let Some(expected_total) = manifest.declared_total_bytes
        && total_bytes != expected_total
    {
        let _ = fs::remove_file(&merged_abs);
        return Err(ChunkUploadError::InvalidChunkParameters(format!(
            "assembled size {total_bytes} does not match declared total size {expected_total}"
        )));
    }

    manifest.completed = true;
    manifest.bytes_written = total_bytes;
    storage.write_manifest_atomic(key, manifest)?;
    storage.cleanup_upload_dir(key);

    if config.logging_enabled {
        info!(
            handler = %handler.kind(),
            chunk_files_count = ordered_indices.len(),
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

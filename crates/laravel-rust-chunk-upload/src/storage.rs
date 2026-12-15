//! Async chunk storage backed by [`laravel::storage::Disk`].
//!
//! Works with local disks, S3 disks, read-through disks, and [`laravel::storage::fake`].

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::{Arc, Mutex as StdMutex, OnceLock};
use std::task::{Context, Poll};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use laravel::storage::{Bytes, Disk};
use laravel::stream::{Stream, StreamExt};
use laravel_rust_chunk_upload_core::{
    CHUNK_EXTENSION, ChunkProgressResponse, ChunkUploadError, ClearReport, CoreConfig, DetectedHandler,
    HandlerKind, SaveMode, StorageKey, UploadPayload, UploadSource, floor_percentage, has_contiguous_parts,
    sanitize_display_name, validate_chunks_directory,
};
use tokio::io::AsyncRead;
use tokio::sync::Mutex as AsyncMutex;
use tracing::{debug, info};

fn async_lock_for(key: &str) -> Arc<AsyncMutex<()>> {
    static LOCKS: OnceLock<StdMutex<HashMap<String, Arc<AsyncMutex<()>>>>> = OnceLock::new();
    let table = LOCKS.get_or_init(|| StdMutex::new(HashMap::new()));
    let mut guard = match table.lock() {
        Ok(g) => g,
        Err(poisoned) => poisoned.into_inner(),
    };
    Arc::clone(
        guard
            .entry(key.to_owned())
            .or_insert_with(|| Arc::new(AsyncMutex::new(()))),
    )
}

/// Metadata for a `.part` file stored on a [`laravel::storage::Disk`].
///
/// PHP equivalent: `Pion\Laravel\ChunkUpload\ChunkFile`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiskChunkFile {
    path: String,
    modified_at: SystemTime,
}

impl DiskChunkFile {
    /// Returns the path relative to the disk root.
    #[must_use]
    pub fn path(&self) -> &str {
        &self.path
    }

    /// Returns the last-modified timestamp.
    #[must_use]
    pub const fn modified_at(&self) -> SystemTime {
        self.modified_at
    }
}

/// Completed upload stored on a [`laravel::storage::Disk`].
#[derive(Debug, Clone)]
pub struct StoredUpload {
    disk: Disk,
    disk_name: String,
    path: String,
    client_original_name: String,
    client_mime_type: Option<String>,
    size: u64,
}

impl StoredUpload {
    /// Returns the disk where the assembled upload currently lives.
    #[must_use]
    pub const fn disk(&self) -> &Disk {
        &self.disk
    }

    /// Returns the configured disk name.
    #[must_use]
    pub fn disk_name(&self) -> &str {
        &self.disk_name
    }

    /// Returns the path of the assembled file relative to the disk root.
    #[must_use]
    pub fn path(&self) -> &str {
        &self.path
    }

    /// Returns the untrusted client-provided original filename.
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
    #[must_use]
    pub fn client_mime_type(&self) -> Option<&str> {
        self.client_mime_type.as_deref()
    }

    /// Returns the total assembled size in bytes.
    #[must_use]
    pub const fn size(&self) -> u64 {
        self.size
    }

    /// Reads the entire assembled file into memory via `Disk::get_with_limit`.
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError::Storage`] on disk failure.
    pub async fn get(&self) -> Result<Bytes, ChunkUploadError> {
        self.disk
            .get(&self.path)
            .await
            .map_err(|err| ChunkUploadError::Storage(format!("failed to read stored upload: {err}")))
    }

    /// Moves the assembled file to `destination` on the same disk.
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError::Storage`] on disk failure.
    pub async fn move_to(&self, destination: &str) -> Result<(), ChunkUploadError> {
        self.disk
            .move_to(&self.path, destination)
            .await
            .map_err(|err| ChunkUploadError::Storage(format!("failed to move stored upload: {err}")))
    }

    /// Moves the assembled file to `destination_path` on another [`Disk`].
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError::Storage`] on disk failure.
    pub async fn move_to_disk(
        &self,
        destination_disk: &Disk,
        destination_path: &str,
    ) -> Result<(), ChunkUploadError> {
        self.disk
            .move_to_disk_as(destination_disk, &self.path, destination_path)
            .await
            .map_err(|err| ChunkUploadError::Storage(format!("failed to move upload across disks: {err}")))
    }

    /// Deletes the assembled file from the chunk disk.
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError::Storage`] on disk failure.
    pub async fn delete(&self) -> Result<(), ChunkUploadError> {
        self.disk
            .delete(&self.path)
            .await
            .map_err(|err| ChunkUploadError::Storage(format!("failed to delete stored upload: {err}")))
    }
}

/// Result of handling one upload request through [`DiskChunkStorage`].
#[derive(Debug, Clone)]
pub struct DiskSaveResult {
    finished: bool,
    valid: bool,
    handler: DetectedHandler,
    stored_upload: Option<StoredUpload>,
    uploaded_chunk: UploadPayload,
}

impl DiskSaveResult {
    /// Returns `true` when the upload is finished and [`file`](Self::file) returns the completed
    /// [`StoredUpload`].
    ///
    /// PHP equivalent: `AbstractSave::isFinished()`.
    #[must_use]
    pub const fn is_finished(&self) -> bool {
        self.finished && self.valid
    }

    /// Returns whether the received chunk passed upload validation.
    ///
    /// PHP equivalent: `AbstractSave::isValid()`.
    #[must_use]
    pub const fn is_valid(&self) -> bool {
        self.valid
    }

    /// Returns upload progress percentage (`0..=100`).
    #[must_use]
    pub const fn percentage_done(&self) -> u8 {
        self.handler.percentage_done()
    }

    /// Returns the detected handler metadata.
    #[must_use]
    pub const fn handler(&self) -> &DetectedHandler {
        &self.handler
    }

    /// Returns the detected [`HandlerKind`].
    #[must_use]
    pub const fn handler_kind(&self) -> &HandlerKind {
        self.handler.kind()
    }

    /// Returns the completed [`StoredUpload`] when [`is_finished`](Self::is_finished) is `true`.
    #[must_use]
    pub const fn file(&self) -> Option<&StoredUpload> {
        if self.finished {
            self.stored_upload.as_ref()
        } else {
            None
        }
    }

    /// Consumes the result and returns the completed [`StoredUpload`] if finished.
    #[must_use]
    pub fn into_file(self) -> Option<StoredUpload> {
        if self.finished { self.stored_upload } else { None }
    }

    /// Always returns the uploaded chunk payload from this request.
    #[must_use]
    pub const fn uploaded_chunk(&self) -> &UploadPayload {
        &self.uploaded_chunk
    }

    /// Builds the in-progress JSON payload (`{"done": <pct>, "status": true}`).
    #[must_use]
    pub const fn progress_response(&self) -> ChunkProgressResponse {
        ChunkProgressResponse::new(self.handler.percentage_done())
    }
}

/// Async chunk storage backed by [`laravel::storage::Disk`].
///
/// PHP equivalent: `Pion\Laravel\ChunkUpload\Storage\ChunkStorage`.
#[derive(Debug, Clone)]
pub struct DiskChunkStorage {
    disk: Disk,
    disk_name: String,
    chunks_root: String,
    config: CoreConfig,
}

impl DiskChunkStorage {
    /// Creates a `DiskChunkStorage` wrapping `disk` and `config`.
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError::InvalidConfig`] if `config` is invalid.
    pub fn new(disk: Disk, config: CoreConfig) -> Result<Self, ChunkUploadError> {
        config.validate()?;
        let chunks_root = validate_chunks_directory(&config.storage_chunks)?;
        let disk_name = config.storage_disk.clone();
        Ok(Self {
            disk,
            disk_name,
            chunks_root,
            config,
        })
    }

    /// Returns the underlying framework [`Disk`].
    #[must_use]
    pub const fn disk(&self) -> &Disk {
        &self.disk
    }

    /// Returns the validated chunks root directory (without trailing slash).
    #[must_use]
    pub fn chunks_root(&self) -> &str {
        &self.chunks_root
    }

    /// Returns the chunks directory with trailing slash (`ChunkStorage::directory()`).
    #[must_use]
    pub fn directory(&self) -> String {
        format!("{}/", self.chunks_root)
    }

    /// Returns the active [`CoreConfig`].
    #[must_use]
    pub const fn config(&self) -> &CoreConfig {
        &self.config
    }

    /// Checks whether a parallel chunk part already exists on the disk (`testChunks` probe).
    ///
    /// # Errors
    ///
    /// Returns parameter or storage errors.
    pub async fn has_chunk_part(&self, key: &StorageKey, chunk_index: u64) -> Result<bool, ChunkUploadError> {
        let part_path = key.part_path(&self.chunks_root, chunk_index)?;
        self.assert_inside_chunks(&part_path)?;
        self.disk
            .exists(&part_path)
            .await
            .map_err(|err| ChunkUploadError::Storage(format!("failed to check chunk part: {err}")))
    }

    /// Saves a single, sequential, or parallel upload chunk onto the configured disk.
    ///
    /// # Errors
    ///
    /// Returns quota, range, missing-chunk, unsafe-path, or storage errors.
    pub async fn save_chunk(
        &self,
        payload: UploadPayload,
        handler: DetectedHandler,
    ) -> Result<DiskSaveResult, ChunkUploadError> {
        handler.validate_for_save(&self.config)?;

        let single_limit = if handler.save_mode() == SaveMode::Single {
            self.config.quotas.max_total_size
        } else {
            self.config.quotas.max_chunk_size
        };
        if payload.size() > single_limit {
            return if handler.save_mode() == SaveMode::Single {
                Err(ChunkUploadError::TotalSizeExceeded {
                    actual: payload.size(),
                    max: self.config.quotas.max_total_size,
                })
            } else {
                Err(ChunkUploadError::ChunkTooLarge {
                    actual: payload.size(),
                    max: self.config.quotas.max_chunk_size,
                })
            };
        }

        match handler.save_mode() {
            SaveMode::Single => self.save_single(payload, handler).await,
            SaveMode::Sequential => self.save_sequential(payload, handler).await,
            SaveMode::Parallel => self.save_parallel(payload, handler).await,
            other => Err(ChunkUploadError::Storage(format!(
                "unsupported save mode {other:?}"
            ))),
        }
    }

    async fn save_single(
        &self,
        payload: UploadPayload,
        handler: DetectedHandler,
    ) -> Result<DiskSaveResult, ChunkUploadError> {
        let key = StorageKey::derive(
            "single",
            payload.client_original_name(),
            &laravel_rust_chunk_upload_core::NamingScope::Custom(format!(
                "{}",
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map_or(0, |d| d.as_nanos())
            )),
            None,
            &self.config,
        )?;
        let merged_path = key.merged_file_path(&self.chunks_root);
        self.assert_inside_chunks(&merged_path)?;

        let written = self
            .write_payload_bounded(&merged_path, &payload, self.config.quotas.max_total_size)
            .await?;

        let stored = StoredUpload {
            disk: self.disk.clone(),
            disk_name: self.disk_name.clone(),
            path: merged_path,
            client_original_name: payload.client_original_name().to_owned(),
            client_mime_type: payload.client_mime_type().map(str::to_owned),
            size: written,
        };

        Ok(DiskSaveResult {
            finished: true,
            valid: payload.is_valid(),
            handler,
            stored_upload: Some(stored),
            uploaded_chunk: payload,
        })
    }

    async fn save_sequential(
        &self,
        payload: UploadPayload,
        handler: DetectedHandler,
    ) -> Result<DiskSaveResult, ChunkUploadError> {
        let key = handler
            .storage_key()
            .ok_or_else(|| ChunkUploadError::Storage("missing storage key".to_owned()))?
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

        let lock = async_lock_for(&format!("{}::{}", self.disk_name, key.as_hex()));
        let _guard = lock.lock().await;

        let staging_path = key.sequential_staging_path(&self.chunks_root);
        let merged_path = key.merged_file_path(&self.chunks_root);
        let upload_dir = key.upload_dir(&self.chunks_root);
        self.assert_inside_chunks(&staging_path)?;
        self.assert_inside_chunks(&merged_path)?;

        if handler.is_first_chunk() {
            let _ = self.disk.delete(&staging_path).await;
            let _ = self.disk.delete(&merged_path).await;
        }

        let existing_size = match self.disk.metadata(&staging_path).await {
            Ok(meta) => meta.size,
            Err(_) => 0,
        };

        if let Some(range) = handler.content_range() {
            if range.bytes_start < existing_size {
                return Err(ChunkUploadError::InvalidContentRange(format!(
                    "overlapping Content-Range: start {} is behind received {} bytes",
                    range.bytes_start, existing_size
                )));
            }
            if range.bytes_start > existing_size {
                return Err(ChunkUploadError::InvalidContentRange(format!(
                    "non-contiguous Content-Range: expected start {}, got {}",
                    existing_size, range.bytes_start
                )));
            }
        }

        let projected = existing_size.saturating_add(payload.size());
        if projected > self.config.quotas.max_total_size {
            return Err(ChunkUploadError::TotalSizeExceeded {
                actual: projected,
                max: self.config.quotas.max_total_size,
            });
        }

        let new_total = if existing_size == 0 {
            self.write_payload_bounded(&staging_path, &payload, self.config.quotas.max_chunk_size)
                .await?
        } else {
            self.append_payload_atomic(
                &staging_path,
                &payload,
                existing_size,
                self.config.quotas.max_total_size,
            )
            .await?
        };

        let is_last = handler.is_last_chunk();
        let stored_upload = if is_last {
            if let Some(range) = handler.content_range()
                && new_total != range.bytes_total
            {
                return Err(ChunkUploadError::InvalidContentRange(format!(
                    "assembled size {new_total} does not match Content-Range total {}",
                    range.bytes_total
                )));
            }

            self.disk
                .move_to(&staging_path, &merged_path)
                .await
                .map_err(|err| {
                    ChunkUploadError::Storage(format!(
                        "failed to atomically finalize sequential upload: {err}"
                    ))
                })?;
            let _ = self.disk.delete_directory(&upload_dir).await;

            Some(StoredUpload {
                disk: self.disk.clone(),
                disk_name: self.disk_name.clone(),
                path: merged_path,
                client_original_name: payload.client_original_name().to_owned(),
                client_mime_type: payload.client_mime_type().map(str::to_owned),
                size: new_total,
            })
        } else {
            None
        };

        Ok(DiskSaveResult {
            finished: is_last,
            valid: payload.is_valid(),
            handler,
            stored_upload,
            uploaded_chunk: payload,
        })
    }

    async fn save_parallel(
        &self,
        payload: UploadPayload,
        mut handler: DetectedHandler,
    ) -> Result<DiskSaveResult, ChunkUploadError> {
        let key = handler
            .storage_key()
            .ok_or_else(|| ChunkUploadError::Storage("missing storage key".to_owned()))?
            .clone();
        let chunk_index = handler.current_chunk().ok_or_else(|| {
            ChunkUploadError::InvalidChunkParameters("parallel upload missing chunk index".to_owned())
        })?;
        let total_chunks = handler.total_chunks().ok_or_else(|| {
            ChunkUploadError::InvalidChunkParameters("parallel upload missing total chunks".to_owned())
        })?;

        let part_path = key.part_path(&self.chunks_root, chunk_index)?;
        self.assert_inside_chunks(&part_path)?;

        let lock = async_lock_for(&format!("{}::{}", self.disk_name, key.as_hex()));

        let mut finished = false;
        let mut stored_upload: Option<StoredUpload> = None;

        let need_poll = {
            let _guard = lock.lock().await;
            self.write_payload_bounded(&part_path, &payload, self.config.quotas.max_chunk_size)
                .await?;

            let parts = self.list_parallel_parts(&key, total_chunks).await?;
            let found_count = u64::try_from(parts.len()).unwrap_or(u64::MAX);
            let pct = floor_percentage(found_count, total_chunks);
            handler.set_percentage_done(pct);

            if self.config.logging_enabled {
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
                        stored_upload = Some(
                            self.merge_parallel_parts(&key, &parts, &handler, &payload)
                                .await?,
                        );
                        finished = true;
                        false
                    } else {
                        true
                    }
                } else {
                    false
                }
            } else if all_present {
                stored_upload = Some(
                    self.merge_parallel_parts(&key, &parts, &handler, &payload)
                        .await?,
                );
                finished = true;
                false
            } else {
                false
            }
        };

        if need_poll {
            let start = Instant::now();
            let poll_interval = self.config.parallel_poll_interval.max(Duration::from_millis(5));

            loop {
                let done_now = {
                    let _guard = lock.lock().await;
                    let parts = self.list_parallel_parts(&key, total_chunks).await?;
                    let found_count = u64::try_from(parts.len()).unwrap_or(u64::MAX);
                    let pct = floor_percentage(found_count, total_chunks);
                    handler.set_percentage_done(pct);

                    if self.config.logging_enabled {
                        debug!(
                            handler = %handler.kind(),
                            found_chunks_count = found_count,
                            total_chunks,
                            percentage_done = pct,
                            "chunk-upload.parallel.polling"
                        );
                    }

                    if has_contiguous_parts(&parts, total_chunks) {
                        stored_upload = Some(
                            self.merge_parallel_parts(&key, &parts, &handler, &payload)
                                .await?,
                        );
                        finished = true;
                        true
                    } else {
                        false
                    }
                };

                if done_now {
                    break;
                }
                if start.elapsed() >= self.config.parallel_merge_wait {
                    let parts = self.list_parallel_parts(&key, total_chunks).await?;
                    return Err(ChunkUploadError::MissingChunkFiles {
                        expected: total_chunks,
                        found: u64::try_from(parts.len()).unwrap_or(u64::MAX),
                    });
                }

                tokio::time::sleep(poll_interval).await;
            }
        }

        Ok(DiskSaveResult {
            finished,
            valid: payload.is_valid(),
            handler,
            stored_upload,
            uploaded_chunk: payload,
        })
    }

    async fn merge_parallel_parts(
        &self,
        key: &StorageKey,
        parts: &[(u64, String)],
        handler: &DetectedHandler,
        payload: &UploadPayload,
    ) -> Result<StoredUpload, ChunkUploadError> {
        let mut expected_total: u64 = 0;
        for (_, path) in parts {
            self.assert_inside_chunks(path)?;
            let meta = self.disk.metadata(path).await.map_err(|err| {
                ChunkUploadError::Storage(format!("failed to stat chunk part {path}: {err}"))
            })?;
            expected_total = expected_total.saturating_add(meta.size);
            if expected_total > self.config.quotas.max_total_size {
                return Err(ChunkUploadError::TotalSizeExceeded {
                    actual: expected_total,
                    max: self.config.quotas.max_total_size,
                });
            }
        }

        let merged_path = key.merged_file_path(&self.chunks_root);
        let upload_dir = key.upload_dir(&self.chunks_root);
        self.assert_inside_chunks(&merged_path)?;

        if self.config.logging_enabled {
            debug!(
                handler = %handler.kind(),
                chunk_files_count = parts.len(),
                merged_path = %merged_path,
                "chunk-upload.parallel.merge-starting"
            );
        }

        let part_paths: Vec<String> = parts.iter().map(|(_, p)| p.clone()).collect();
        let disk = self.disk.clone();
        let max_total = self.config.quotas.max_total_size;
        let stream = concat_disk_parts_stream(disk, part_paths, max_total);

        self.disk
            .write_stream(&merged_path, stream)
            .await
            .map_err(|err| ChunkUploadError::Storage(format!("failed to write merged chunk file: {err}")))?;

        // Clean up parts directory after atomic install of merged file.
        let _ = self.disk.delete_directory(&upload_dir).await;

        if self.config.logging_enabled {
            info!(
                handler = %handler.kind(),
                chunk_files_count = parts.len(),
                total_bytes = expected_total,
                merged_path = %merged_path,
                "chunk-upload.parallel.merge-finished"
            );
        }

        Ok(StoredUpload {
            disk: self.disk.clone(),
            disk_name: self.disk_name.clone(),
            path: merged_path,
            client_original_name: payload.client_original_name().to_owned(),
            client_mime_type: payload.client_mime_type().map(str::to_owned),
            size: expected_total,
        })
    }

    async fn list_parallel_parts(
        &self,
        key: &StorageKey,
        total_chunks: u64,
    ) -> Result<Vec<(u64, String)>, ChunkUploadError> {
        let upload_dir = key.upload_dir(&self.chunks_root);
        self.assert_inside_chunks(&upload_dir)?;

        let mut stream = self.disk.files(&upload_dir);
        let suffix = format!(".{CHUNK_EXTENSION}");
        let mut parts = Vec::new();

        while let Some(item) = stream.next().await {
            let path = match item {
                Ok(p) => p,
                Err(_) => continue,
            };
            let file_name = path.rsplit('/').next().unwrap_or("");
            if let Some(stem) = file_name.strip_suffix(&suffix)
                && !stem.is_empty()
                && stem.bytes().all(|b| b.is_ascii_digit())
                && let Ok(idx) = stem.parse::<u64>()
                && idx >= 1
                && idx <= total_chunks
            {
                parts.push((idx, path));
            }
        }

        parts.sort_by_key(|(idx, _)| *idx);
        Ok(parts)
    }

    async fn write_payload_bounded(
        &self,
        dest_path: &str,
        payload: &UploadPayload,
        max_bytes: u64,
    ) -> Result<u64, ChunkUploadError> {
        if payload.size() > max_bytes {
            return Err(ChunkUploadError::ChunkTooLarge {
                actual: payload.size(),
                max: max_bytes,
            });
        }
        match payload.source() {
            UploadSource::Bytes(bytes) => {
                let len = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
                if len > max_bytes {
                    return Err(ChunkUploadError::ChunkTooLarge {
                        actual: len,
                        max: max_bytes,
                    });
                }
                self.disk
                    .put(dest_path, bytes.clone())
                    .await
                    .map_err(|err| ChunkUploadError::Storage(format!("failed to write chunk: {err}")))?;
                Ok(len)
            }
            UploadSource::FilePath(path) => {
                let file = tokio::fs::File::open(path).await.map_err(|err| {
                    ChunkUploadError::Storage(format!("failed to open chunk upload file: {err}"))
                })?;
                let meta = file.metadata().await.map_err(|err| {
                    ChunkUploadError::Storage(format!("failed to stat chunk upload file: {err}"))
                })?;
                if meta.len() > max_bytes {
                    return Err(ChunkUploadError::ChunkTooLarge {
                        actual: meta.len(),
                        max: max_bytes,
                    });
                }
                let expected = meta.len();
                let stream = bounded_file_stream(file, max_bytes);
                self.disk.write_stream(dest_path, stream).await.map_err(|err| {
                    ChunkUploadError::Storage(format!("failed to stream chunk to disk: {err}"))
                })?;
                Ok(expected)
            }
            other => Err(ChunkUploadError::Storage(format!(
                "unsupported upload source {other:?}"
            ))),
        }
    }

    async fn append_payload_atomic(
        &self,
        staging_path: &str,
        payload: &UploadPayload,
        existing_size: u64,
        max_total: u64,
    ) -> Result<u64, ChunkUploadError> {
        let new_bytes = match payload.source() {
            UploadSource::Bytes(b) => b.clone(),
            UploadSource::FilePath(path) => tokio::fs::read(path)
                .await
                .map_err(|err| ChunkUploadError::Storage(format!("failed to read uploaded chunk: {err}")))?,
            other => {
                return Err(ChunkUploadError::Storage(format!(
                    "unsupported upload source {other:?}"
                )));
            }
        };
        let added = u64::try_from(new_bytes.len()).unwrap_or(u64::MAX);
        let new_total = existing_size.saturating_add(added);
        if new_total > max_total {
            return Err(ChunkUploadError::TotalSizeExceeded {
                actual: new_total,
                max: max_total,
            });
        }

        let existing_read = self.disk.read_stream(staging_path).await.map_err(|err| {
            ChunkUploadError::Storage(format!("failed to read existing staging chunk: {err}"))
        })?;

        let stream = AppendStream {
            existing: Some(existing_read.stream),
            tail: Some(Bytes::from(new_bytes)),
            written: 0,
            max_total,
        };

        self.disk
            .write_stream(staging_path, stream)
            .await
            .map_err(|err| ChunkUploadError::Storage(format!("failed to append sequential chunk: {err}")))?;

        Ok(new_total)
    }

    /// Lists all `.part` files strictly inside `chunks_root` older than `cutoff`.
    ///
    /// PHP equivalent: `ChunkStorage::oldChunkFiles()`.
    ///
    /// # Errors
    ///
    /// Returns storage or unsafe-path errors.
    pub async fn old_chunk_files_before(
        &self,
        cutoff: SystemTime,
    ) -> Result<Vec<DiskChunkFile>, ChunkUploadError> {
        let mut stream = self.disk.all_files(&self.chunks_root);
        let suffix = format!(".{CHUNK_EXTENSION}");
        let prefix = format!("{}/", self.chunks_root);
        let mut stale = Vec::new();

        while let Some(item) = stream.next().await {
            let path = match item {
                Ok(p) => p,
                Err(_) => continue,
            };
            if !path.starts_with(&prefix) || !path.ends_with(&suffix) {
                continue;
            }
            if let Ok(Some(modified)) = self.disk.last_modified(&path).await
                && modified < cutoff
            {
                stale.push(DiskChunkFile {
                    path,
                    modified_at: modified,
                });
            }
        }

        stale.sort_by(|a, b| a.path.cmp(&b.path));
        Ok(stale)
    }

    /// Deletes all stale `.part` files strictly inside `chunks_root` older than `cutoff`,
    /// removing newly emptied parent directories up to (never including) `chunks_root`.
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError::UnsafePath`] or [`ChunkUploadError::Storage`].
    pub async fn clear_before(&self, cutoff: SystemTime) -> Result<ClearReport, ChunkUploadError> {
        let stale = self.old_chunk_files_before(cutoff).await?;
        let mut report = ClearReport {
            found: stale.len(),
            deleted: 0,
            deleted_paths: Vec::new(),
            failed: Vec::new(),
        };

        for entry in stale {
            if let Err(err) = self.assert_inside_chunks(&entry.path) {
                report.failed.push((entry.path, err.to_string()));
                continue;
            }
            match self.disk.delete(&entry.path).await {
                Ok(()) => {
                    report.deleted += 1;
                    report.deleted_paths.push(entry.path.clone());
                    if let Some((parent, _)) = entry.path.rsplit_once('/') {
                        let _ = self.delete_empty_directories(parent).await;
                    }
                }
                Err(err) => {
                    report.failed.push((entry.path, err.to_string()));
                }
            }
        }

        Ok(report)
    }

    /// Deletes stale `.part` files older than `now - config.clear_age()` inside `chunks_root`.
    ///
    /// PHP equivalent: `ClearChunksCommand::handle()`.
    ///
    /// # Errors
    ///
    /// Returns config, unsafe-path, or storage errors.
    pub async fn clear_old_chunks(&self, now: SystemTime) -> Result<ClearReport, ChunkUploadError> {
        let age = self.config.clear_age()?;
        let cutoff = now.checked_sub(age).unwrap_or(UNIX_EPOCH);
        self.clear_before(cutoff).await
    }

    /// Deletes empty subdirectories starting at `directory` up to (never including) `chunks_root`.
    ///
    /// PHP equivalent: `ChunkStorage::deleteEmptyDirectories()`.
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError::UnsafePath`] if `directory` escapes `chunks_root`.
    pub async fn delete_empty_directories(&self, directory: &str) -> Result<(), ChunkUploadError> {
        let mut current = directory.trim_matches('/').to_owned();
        let prefix = format!("{}/", self.chunks_root);

        while !current.is_empty() && current != self.chunks_root && current.starts_with(&prefix) {
            self.assert_inside_chunks(&current)?;
            if !self.directory_is_empty(&current).await {
                break;
            }
            if self.disk.delete_directory(&current).await.is_err() {
                break;
            }
            match current.rsplit_once('/') {
                Some((parent, _)) => current = parent.to_owned(),
                None => break,
            }
        }

        Ok(())
    }

    async fn directory_is_empty(&self, directory: &str) -> bool {
        let mut files = self.disk.files(directory);
        if let Some(Ok(_)) = files.next().await {
            return false;
        }
        let mut dirs = self.disk.directories(directory);
        if let Some(Ok(_)) = dirs.next().await {
            return false;
        }
        true
    }

    fn assert_inside_chunks(&self, relative: &str) -> Result<(), ChunkUploadError> {
        let prefix = format!("{}/", self.chunks_root);
        if relative != self.chunks_root && !relative.starts_with(&prefix) {
            return Err(ChunkUploadError::UnsafePath(format!(
                "path {relative:?} is outside chunks root {:?}",
                self.chunks_root
            )));
        }
        if relative.contains("..") || relative.contains('\\') || relative.contains('\0') {
            return Err(ChunkUploadError::UnsafePath(format!(
                "unsafe path rejected: {relative:?}"
            )));
        }
        Ok(())
    }
}

fn bounded_file_stream(
    file: tokio::fs::File,
    max_bytes: u64,
) -> Pin<Box<dyn Stream<Item = Result<Bytes, std::io::Error>> + Send + 'static>> {
    struct FileChunkStream {
        file: tokio::fs::File,
        written: u64,
        max_bytes: u64,
        buf: Vec<u8>,
        done: bool,
    }

    impl Stream for FileChunkStream {
        type Item = Result<Bytes, std::io::Error>;

        fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            let this = self.get_mut();
            if this.done {
                return Poll::Ready(None);
            }
            let mut read_buf = tokio::io::ReadBuf::new(&mut this.buf);
            match Pin::new(&mut this.file).poll_read(cx, &mut read_buf) {
                Poll::Pending => Poll::Pending,
                Poll::Ready(Err(err)) => {
                    this.done = true;
                    Poll::Ready(Some(Err(err)))
                }
                Poll::Ready(Ok(())) => {
                    let filled = read_buf.filled();
                    if filled.is_empty() {
                        this.done = true;
                        return Poll::Ready(None);
                    }
                    let next = this
                        .written
                        .saturating_add(u64::try_from(filled.len()).unwrap_or(u64::MAX));
                    if next > this.max_bytes {
                        this.done = true;
                        return Poll::Ready(Some(Err(std::io::Error::other(
                            "chunk payload exceeded max_chunk_size quota",
                        ))));
                    }
                    this.written = next;
                    Poll::Ready(Some(Ok(Bytes::copy_from_slice(filled))))
                }
            }
        }
    }

    Box::pin(FileChunkStream {
        file,
        written: 0,
        max_bytes,
        buf: vec![0u8; 64 * 1024],
        done: false,
    })
}

struct AppendStream {
    existing: Option<laravel::storage::ByteStream>,
    tail: Option<Bytes>,
    written: u64,
    max_total: u64,
}

impl Stream for AppendStream {
    type Item = Result<Bytes, laravel::Error>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if let Some(stream) = this.existing.as_mut() {
            match stream.as_mut().poll_next(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Some(Ok(chunk))) => {
                    let next = this
                        .written
                        .saturating_add(u64::try_from(chunk.len()).unwrap_or(u64::MAX));
                    if next > this.max_total {
                        this.existing = None;
                        this.tail = None;
                        return Poll::Ready(Some(Err(laravel::abort_with(
                            413,
                            "upload exceeded max_total_size quota",
                        ))));
                    }
                    this.written = next;
                    return Poll::Ready(Some(Ok(chunk)));
                }
                Poll::Ready(Some(Err(err))) => {
                    this.existing = None;
                    this.tail = None;
                    return Poll::Ready(Some(Err(err)));
                }
                Poll::Ready(None) => {
                    this.existing = None;
                }
            }
        }

        if let Some(tail) = this.tail.take() {
            let next = this
                .written
                .saturating_add(u64::try_from(tail.len()).unwrap_or(u64::MAX));
            if next > this.max_total {
                return Poll::Ready(Some(Err(laravel::abort_with(
                    413,
                    "upload exceeded max_total_size quota",
                ))));
            }
            this.written = next;
            return Poll::Ready(Some(Ok(tail)));
        }

        Poll::Ready(None)
    }
}

fn concat_disk_parts_stream(
    disk: Disk,
    part_paths: Vec<String>,
    max_total: u64,
) -> Pin<Box<dyn Stream<Item = Result<Bytes, laravel::Error>> + Send + 'static>> {
    // Use an async channel producer on the current runtime? No: build a pure poll-based stream
    // with zero spawned tasks so cancellation is clean and no extra task context is required!
    type OpenFuture =
        Pin<Box<dyn std::future::Future<Output = laravel::Result<laravel::storage::ReadFile>> + Send>>;

    struct ConcatPartsStream {
        disk: Disk,
        remaining: std::collections::VecDeque<String>,
        opening: Option<OpenFuture>,
        current: Option<laravel::storage::ByteStream>,
        written: u64,
        max_total: u64,
        failed: bool,
    }

    impl Stream for ConcatPartsStream {
        type Item = Result<Bytes, laravel::Error>;

        fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            let this = self.get_mut();
            if this.failed {
                return Poll::Ready(None);
            }

            loop {
                if let Some(stream) = this.current.as_mut() {
                    match stream.as_mut().poll_next(cx) {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(Some(Ok(bytes))) => {
                            let next = this
                                .written
                                .saturating_add(u64::try_from(bytes.len()).unwrap_or(u64::MAX));
                            if next > this.max_total {
                                this.failed = true;
                                return Poll::Ready(Some(Err(laravel::abort_with(
                                    413,
                                    "merged upload exceeded max_total_size quota",
                                ))));
                            }
                            this.written = next;
                            return Poll::Ready(Some(Ok(bytes)));
                        }
                        Poll::Ready(Some(Err(err))) => {
                            this.failed = true;
                            return Poll::Ready(Some(Err(err)));
                        }
                        Poll::Ready(None) => {
                            this.current = None;
                        }
                    }
                }

                if let Some(fut) = this.opening.as_mut() {
                    match fut.as_mut().poll(cx) {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(Ok(read_file)) => {
                            this.opening = None;
                            this.current = Some(read_file.stream);
                            continue;
                        }
                        Poll::Ready(Err(err)) => {
                            this.opening = None;
                            this.failed = true;
                            return Poll::Ready(Some(Err(err)));
                        }
                    }
                }

                let Some(next_path) = this.remaining.pop_front() else {
                    return Poll::Ready(None);
                };
                let disk = this.disk.clone();
                this.opening = Some(Box::pin(async move { disk.read_stream(&next_path).await }));
            }
        }
    }

    Box::pin(ConcatPartsStream {
        disk,
        remaining: part_paths.into(),
        opening: None,
        current: None,
        written: 0,
        max_total,
        failed: false,
    })
}

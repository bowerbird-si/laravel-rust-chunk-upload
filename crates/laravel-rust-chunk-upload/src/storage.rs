//! Async chunk storage backed by [`laravel::storage::Disk`].
//!
//! Works with local disks, S3 disks, read-through disks, and [`laravel::storage::fake`].
//!
//! Concurrency note: [`DiskChunkStorage`] coordinates concurrent requests within a single process
//! using fixed-size async lock stripes (`LOCK_STRIPES = 64`). Multi-process deployments sharing a
//! disk must coordinate both HTTP upload workers and any separate `uploads:clear` cleanup process
//! (sticky HTTP routing alone does not synchronize a separate scheduler or CLI cleanup process).

use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use laravel::storage::{Bytes, Disk};
use laravel::stream::{Stream, StreamExt};
use laravel_rust_chunk_upload_core::{
    CHUNK_EXTENSION, ChunkProgressResponse, ChunkUploadError, ClearReport, CoreConfig, DetectedHandler,
    HandlerKind, LOCK_STRIPES, LOCKS_DIR_NAME, MANIFEST_EXTENSION, ManifestMode, SaveMode, StorageKey,
    UploadManifest, UploadPayload, UploadSource, floor_percentage, has_contiguous_parts,
    sanitize_display_name, validate_chunks_directory,
};
use tokio::io::AsyncRead;
use tokio::sync::Mutex as AsyncMutex;
use tracing::{debug, info};

static DISK_NONCE: AtomicU64 = AtomicU64::new(1);

fn next_disk_nonce() -> u64 {
    let pid = u64::from(std::process::id());
    let seq = DISK_NONCE.fetch_add(1, Ordering::Relaxed);
    (pid << 32) ^ seq
}

/// Fixed-size array of async mutex stripes so concurrency coordination uses strictly bounded
/// memory regardless of the number of upload keys seen over the process lifetime.
fn async_stripe_lock(stripe: usize) -> &'static AsyncMutex<()> {
    static STRIPES: OnceLock<[AsyncMutex<()>; LOCK_STRIPES]> = OnceLock::new();
    let array = STRIPES.get_or_init(|| std::array::from_fn(|_| AsyncMutex::new(())));
    &array[stripe % LOCK_STRIPES]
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
    storage_key: StorageKey,
    completion_id: String,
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

    /// Returns the server-derived SHA-256 [`StorageKey`] used to stage this upload.
    ///
    /// Note that for chunked uploads this key is deterministic for the upload identity; use
    /// [`completion_id`](Self::completion_id) when naming permanent destination objects so a
    /// future upload after cleanup expiration cannot overwrite an earlier completed file.
    #[must_use]
    pub const fn storage_key(&self) -> &StorageKey {
        &self.storage_key
    }

    /// Returns a fresh, unique 64-character lowercase hex identifier allocated for this specific
    /// completed upload.
    ///
    /// Suitable for building permanent storage destinations (for example
    /// `format!("uploads/{}.bin", file.completion_id())`) while keeping
    /// [`safe_client_name`](Self::safe_client_name) strictly for display metadata.
    #[must_use]
    pub fn completion_id(&self) -> &str {
        &self.completion_id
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

    /// Reads the entire assembled file into memory.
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
    /// Returns quota, range, missing-chunk, already-completed, unsafe-path, or storage errors.
    pub async fn save_chunk(
        &self,
        payload: UploadPayload,
        handler: DetectedHandler,
    ) -> Result<DiskSaveResult, ChunkUploadError> {
        handler.validate_for_save(&self.config)?;

        let single_limit = if handler.save_mode() == SaveMode::Single {
            self.config
                .quotas
                .max_single_file_size
                .min(self.config.quotas.max_total_size)
        } else {
            self.config.quotas.max_chunk_size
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
                    max: self.config.quotas.max_chunk_size,
                })
            };
        }

        match handler.save_mode() {
            SaveMode::Single => self.save_single(payload, handler, single_limit).await,
            SaveMode::Sequential => self.save_sequential(payload, handler).await,
            SaveMode::Parallel => self.save_parallel(payload, handler).await,
            other => Err(ChunkUploadError::Storage(format!(
                "unsupported save mode {other:?}"
            ))),
        }
    }

    async fn read_manifest(&self, key: &StorageKey) -> Result<Option<UploadManifest>, ChunkUploadError> {
        let path = key.manifest_path(&self.chunks_root);
        self.assert_inside_chunks(&path)?;
        let exists = self.disk.exists(&path).await.map_err(|err| {
            ChunkUploadError::Storage(format!("failed to check upload manifest existence: {err}"))
        })?;
        if !exists {
            return Ok(None);
        }
        let bytes = self
            .disk
            .get(&path)
            .await
            .map_err(|err| ChunkUploadError::Storage(format!("failed to read upload manifest: {err}")))?;
        UploadManifest::from_json_bytes(&bytes).map(Some)
    }

    async fn write_manifest(
        &self,
        key: &StorageKey,
        manifest: &UploadManifest,
    ) -> Result<(), ChunkUploadError> {
        let path = key.manifest_path(&self.chunks_root);
        self.assert_inside_chunks(&path)?;
        let bytes = manifest.to_json_bytes()?;
        self.disk
            .put(&path, bytes)
            .await
            .map_err(|err| ChunkUploadError::Storage(format!("failed to write upload manifest: {err}")))
    }

    async fn save_single(
        &self,
        payload: UploadPayload,
        handler: DetectedHandler,
        single_limit: u64,
    ) -> Result<DiskSaveResult, ChunkUploadError> {
        let now_nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        let key = StorageKey::unique_single(payload.client_original_name(), next_disk_nonce(), now_nanos);
        let merged_path = key.merged_file_path(&self.chunks_root);
        let temp_path = key.merge_temp_path(&self.chunks_root, next_disk_nonce());
        self.assert_inside_chunks(&merged_path)?;
        self.assert_inside_chunks(&temp_path)?;

        let written = match self
            .write_payload_bounded(&temp_path, &payload, single_limit)
            .await
        {
            Ok(n) => n,
            Err(err) => {
                let _ = self.disk.delete(&temp_path).await;
                return Err(match err {
                    ChunkUploadError::ChunkTooLarge { actual, max } => {
                        ChunkUploadError::TotalSizeExceeded { actual, max }
                    }
                    other => other,
                });
            }
        };

        if let Err(err) = self.disk.move_to(&temp_path, &merged_path).await {
            let _ = self.disk.delete(&temp_path).await;
            return Err(ChunkUploadError::Storage(format!(
                "failed to finalize single upload: {err}"
            )));
        }

        let completion_id = allocate_completion_id(&key);
        let stored = StoredUpload {
            disk: self.disk.clone(),
            disk_name: self.disk_name.clone(),
            storage_key: key,
            completion_id,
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

        let _guard = async_stripe_lock(key.lock_stripe()).lock().await;

        let existing_manifest = self.read_manifest(&key).await?;
        if let Some(ref m) = existing_manifest
            && m.completed
        {
            return Err(ChunkUploadError::UploadAlreadyCompleted);
        }

        let staging_path = key.sequential_staging_path(&self.chunks_root);
        let merged_path = key.merged_file_path(&self.chunks_root);
        let temp_staging = key.sequential_temp_path(&self.chunks_root, next_disk_nonce());
        self.assert_inside_chunks(&staging_path)?;
        self.assert_inside_chunks(&merged_path)?;
        self.assert_inside_chunks(&temp_staging)?;

        let prev_manifest = existing_manifest.clone();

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
                if self.disk.exists(&staging_path).await.map_err(|err| {
                    ChunkUploadError::Storage(format!("failed to check staging file: {err}"))
                })? {
                    self.disk.delete(&staging_path).await.map_err(|err| {
                        ChunkUploadError::Storage(format!("failed to reset staging file: {err}"))
                    })?;
                }
                UploadManifest::new_sequential_range(range.bytes_total())
            } else {
                let m = existing_manifest.ok_or_else(|| {
                    ChunkUploadError::InvalidContentRange(format!(
                        "non-contiguous Content-Range: expected start 0, got {}",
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
                if self.disk.exists(&staging_path).await.map_err(|err| {
                    ChunkUploadError::Storage(format!("failed to check staging file: {err}"))
                })? {
                    self.disk.delete(&staging_path).await.map_err(|err| {
                        ChunkUploadError::Storage(format!("failed to reset staging file: {err}"))
                    })?;
                }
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
        if next_received > self.config.quotas.max_chunk_count {
            return Err(ChunkUploadError::ChunkCountExceeded {
                count: next_received,
                max: self.config.quotas.max_chunk_count,
            });
        }

        let staging_exists = self.disk.exists(&staging_path).await.map_err(|err| {
            ChunkUploadError::Storage(format!("failed to check sequential staging file: {err}"))
        })?;
        let existing_size = if staging_exists {
            self.disk
                .metadata(&staging_path)
                .await
                .map_err(|err| {
                    ChunkUploadError::Storage(format!("failed to stat sequential staging file: {err}"))
                })?
                .size
        } else {
            0
        };

        if existing_size != manifest.bytes_written {
            return Err(ChunkUploadError::Storage(format!(
                "sequential staging size {existing_size} does not match manifest offset {}",
                manifest.bytes_written
            )));
        }

        if let Some(range) = handler.content_range() {
            if range.bytes_start() < existing_size {
                return Err(ChunkUploadError::InvalidContentRange(format!(
                    "overlapping Content-Range: start {} is behind received {} bytes",
                    range.bytes_start(),
                    existing_size
                )));
            }
            if range.bytes_start() > existing_size {
                return Err(ChunkUploadError::InvalidContentRange(format!(
                    "non-contiguous Content-Range: expected start {}, got {}",
                    existing_size,
                    range.bytes_start()
                )));
            }
        }

        let remaining_quota = self.config.quotas.max_total_size.saturating_sub(existing_size);
        let chunk_cap = self.config.quotas.max_chunk_size.min(remaining_quota);

        // Stream into `temp_staging` first so any I/O failure or length mismatch leaves the
        // previous `staging_path` and `manifest` completely intact.
        let (chunk_written, new_total) = if existing_size == 0 {
            let written = match self
                .write_payload_bounded(&temp_staging, &payload, chunk_cap)
                .await
            {
                Ok(n) => n,
                Err(err) => {
                    let _ = self.disk.delete(&temp_staging).await;
                    return Err(map_remaining_quota_err(
                        err,
                        existing_size,
                        self.config.quotas.max_chunk_size,
                        self.config.quotas.max_total_size,
                    ));
                }
            };
            (written, written)
        } else {
            match self
                .append_payload_to_temp(
                    &staging_path,
                    &temp_staging,
                    &payload,
                    chunk_cap,
                    self.config.quotas.max_total_size,
                )
                .await
            {
                Ok(counts) => counts,
                Err(err) => {
                    let _ = self.disk.delete(&temp_staging).await;
                    return Err(map_remaining_quota_err(
                        err,
                        existing_size,
                        self.config.quotas.max_chunk_size,
                        self.config.quotas.max_total_size,
                    ));
                }
            }
        };

        if let Some(range) = handler.content_range()
            && chunk_written != range.expected_chunk_len()
        {
            let _ = self.disk.delete(&temp_staging).await;
            return Err(ChunkUploadError::InvalidContentRange(format!(
                "streamed chunk length {chunk_written} does not match Content-Range length {}",
                range.expected_chunk_len()
            )));
        }

        manifest.received_chunks = next_received;
        manifest.bytes_written = new_total;
        if let Some(current_chunk) = handler.current_chunk() {
            manifest.next_chunk_index = Some(current_chunk.saturating_add(1));
        }

        let is_last = handler.is_last_chunk();
        let stored_upload = if is_last {
            if let Some(range) = handler.content_range()
                && new_total != range.bytes_total()
            {
                let _ = self.disk.delete(&temp_staging).await;
                return Err(ChunkUploadError::InvalidContentRange(format!(
                    "assembled size {new_total} does not match Content-Range total {}",
                    range.bytes_total()
                )));
            }
            if handler.content_range().is_none()
                && let Some(expected_total) = manifest.declared_total_bytes
                && new_total != expected_total
            {
                let _ = self.disk.delete(&temp_staging).await;
                return Err(ChunkUploadError::InvalidChunkParameters(format!(
                    "assembled size {new_total} does not match declared total size {expected_total}"
                )));
            }

            if let Err(err) = self.disk.move_to(&temp_staging, &merged_path).await {
                let _ = self.disk.delete(&temp_staging).await;
                return Err(ChunkUploadError::Storage(format!(
                    "failed to atomically finalize sequential upload: {err}"
                )));
            }
            manifest.completed = true;
            self.write_manifest(&key, &manifest).await?;
            if staging_exists {
                let _ = self.disk.delete(&staging_path).await;
            }

            let completion_id = allocate_completion_id(&key);
            Some(StoredUpload {
                disk: self.disk.clone(),
                disk_name: self.disk_name.clone(),
                storage_key: key,
                completion_id,
                path: merged_path,
                client_original_name: payload.client_original_name().to_owned(),
                client_mime_type: payload.client_mime_type().map(str::to_owned),
                size: new_total,
            })
        } else {
            // Persist the updated manifest first and restore the previous manifest if promoting
            // `temp_staging` fails, preserving the last committed offset across failures.
            self.write_manifest(&key, &manifest).await?;
            if let Err(err) = self.disk.move_to(&temp_staging, &staging_path).await {
                let _ = self.disk.delete(&temp_staging).await;
                match prev_manifest {
                    Some(ref prev) => {
                        let _ = self.write_manifest(&key, prev).await;
                    }
                    None => {
                        let manifest_path = key.manifest_path(&self.chunks_root);
                        let _ = self.disk.delete(&manifest_path).await;
                    }
                }
                return Err(ChunkUploadError::Storage(format!(
                    "failed to commit sequential staging file: {err}"
                )));
            }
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
        let temp_part = key.part_temp_path(&self.chunks_root, chunk_index, next_disk_nonce());
        self.assert_inside_chunks(&part_path)?;
        self.assert_inside_chunks(&temp_part)?;

        let lock = async_stripe_lock(key.lock_stripe());

        let mut finished = false;
        let mut stored_upload: Option<StoredUpload> = None;

        let need_poll = {
            let _guard = lock.lock().await;

            let mut manifest = match self.read_manifest(&key).await? {
                Some(mut existing) => {
                    existing.validate_parallel_chunk(total_chunks, handler.declared_total_size())?;
                    existing
                }
                None => UploadManifest::new_parallel(total_chunks, handler.declared_total_size()),
            };

            // Stage incoming part to a temp path first to measure exact streamed bytes and enforce
            // `max_total_size` BEFORE installing `part_path`.
            let incoming_written = match self
                .write_payload_bounded(&temp_part, &payload, self.config.quotas.max_chunk_size)
                .await
            {
                Ok(n) => n,
                Err(err) => {
                    let _ = self.disk.delete(&temp_part).await;
                    return Err(err);
                }
            };

            let existing_parts = match self.list_parallel_parts_with_sizes(&key).await {
                Ok(parts) => parts,
                Err(err) => {
                    let _ = self.disk.delete(&temp_part).await;
                    return Err(err);
                }
            };
            let stored_total: u64 = existing_parts
                .iter()
                .fold(0u64, |acc, (_, _, size)| acc.saturating_add(*size));
            let prev_part_size = existing_parts
                .iter()
                .find(|(idx, _, _)| *idx == chunk_index)
                .map_or(0, |(_, _, size)| *size);
            let projected_total = stored_total
                .saturating_sub(prev_part_size)
                .saturating_add(incoming_written);

            if projected_total > self.config.quotas.max_total_size {
                let _ = self.disk.delete(&temp_part).await;
                return Err(ChunkUploadError::TotalSizeExceeded {
                    actual: projected_total,
                    max: self.config.quotas.max_total_size,
                });
            }

            if let Err(err) = self.disk.move_to(&temp_part, &part_path).await {
                let _ = self.disk.delete(&temp_part).await;
                return Err(ChunkUploadError::Storage(format!(
                    "failed to install parallel chunk part: {err}"
                )));
            }
            self.write_manifest(&key, &manifest).await?;

            let parts = self.list_parallel_parts(&key).await?;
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
                            self.merge_parallel_parts(&key, &parts, &mut manifest, &handler, &payload)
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
                    self.merge_parallel_parts(&key, &parts, &mut manifest, &handler, &payload)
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
                    let mut manifest = match self.read_manifest(&key).await? {
                        Some(m) if m.completed => return Err(ChunkUploadError::UploadAlreadyCompleted),
                        Some(m) => m,
                        None => UploadManifest::new_parallel(total_chunks, handler.declared_total_size()),
                    };

                    let parts = self.list_parallel_parts(&key).await?;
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
                            self.merge_parallel_parts(&key, &parts, &mut manifest, &handler, &payload)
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
                    let _guard = lock.lock().await;
                    let mut manifest = match self.read_manifest(&key).await? {
                        Some(m) if m.completed => return Err(ChunkUploadError::UploadAlreadyCompleted),
                        Some(m) => m,
                        None => UploadManifest::new_parallel(total_chunks, handler.declared_total_size()),
                    };
                    let parts = self.list_parallel_parts(&key).await?;
                    if has_contiguous_parts(&parts, total_chunks) {
                        stored_upload = Some(
                            self.merge_parallel_parts(&key, &parts, &mut manifest, &handler, &payload)
                                .await?,
                        );
                        finished = true;
                        break;
                    }
                    // Roll back the final chunk part so Flow.js / Resumable.js `testChunks` GET
                    // probes do not deadlock retries after a timeout; propagate rollback failures.
                    self.disk.delete(&part_path).await.map_err(|err| {
                        ChunkUploadError::Storage(format!(
                            "failed to roll back timed-out final chunk part: {err}"
                        ))
                    })?;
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
        manifest: &mut UploadManifest,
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
        let temp_merge = key.merge_temp_path(&self.chunks_root, next_disk_nonce());
        self.assert_inside_chunks(&merged_path)?;
        self.assert_inside_chunks(&temp_merge)?;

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
        let written_counter = Arc::new(AtomicU64::new(0));
        let stream =
            concat_disk_parts_stream(disk, part_paths.clone(), max_total, Arc::clone(&written_counter));

        if let Err(err) = self.disk.write_stream(&temp_merge, stream).await {
            let _ = self.disk.delete(&temp_merge).await;
            return Err(ChunkUploadError::Storage(format!(
                "failed to write merged chunk file: {err}"
            )));
        }

        let actual_total = written_counter.load(Ordering::Acquire);
        if let Some(expected_total) = manifest.declared_total_bytes
            && actual_total != expected_total
        {
            let _ = self.disk.delete(&temp_merge).await;
            return Err(ChunkUploadError::InvalidChunkParameters(format!(
                "assembled size {actual_total} does not match declared total size {expected_total}"
            )));
        }

        if let Err(err) = self.disk.move_to(&temp_merge, &merged_path).await {
            let _ = self.disk.delete(&temp_merge).await;
            return Err(ChunkUploadError::Storage(format!(
                "failed to finalize merged chunk file: {err}"
            )));
        }

        manifest.completed = true;
        manifest.bytes_written = actual_total;
        self.write_manifest(key, manifest).await?;

        // Delete only the individual merged part files explicitly (never recursive delete_directory).
        for path in &part_paths {
            let _ = self.disk.delete(path).await;
        }

        if self.config.logging_enabled {
            info!(
                handler = %handler.kind(),
                chunk_files_count = parts.len(),
                total_bytes = actual_total,
                merged_path = %merged_path,
                "chunk-upload.parallel.merge-finished"
            );
        }

        let completion_id = allocate_completion_id(key);
        Ok(StoredUpload {
            disk: self.disk.clone(),
            disk_name: self.disk_name.clone(),
            storage_key: key.clone(),
            completion_id,
            path: merged_path,
            client_original_name: payload.client_original_name().to_owned(),
            client_mime_type: payload.client_mime_type().map(str::to_owned),
            size: actual_total,
        })
    }

    async fn list_parallel_parts(&self, key: &StorageKey) -> Result<Vec<(u64, String)>, ChunkUploadError> {
        let upload_dir = key.upload_dir(&self.chunks_root);
        self.assert_inside_chunks(&upload_dir)?;

        let mut stream = self.disk.files(&upload_dir);
        let suffix = format!(".{CHUNK_EXTENSION}");
        let mut parts = Vec::new();

        while let Some(item) = stream.next().await {
            let path = item.map_err(|err| {
                ChunkUploadError::Storage(format!("failed to list parallel chunk parts: {err}"))
            })?;
            let file_name = path.rsplit('/').next().unwrap_or("");
            if let Some(stem) = file_name.strip_suffix(&suffix)
                && !stem.is_empty()
                && stem.bytes().all(|b| b.is_ascii_digit())
                && let Ok(idx) = stem.parse::<u64>()
                && idx >= 1
            {
                parts.push((idx, path));
            }
        }

        parts.sort_by_key(|(idx, _)| *idx);
        Ok(parts)
    }

    async fn list_parallel_parts_with_sizes(
        &self,
        key: &StorageKey,
    ) -> Result<Vec<(u64, String, u64)>, ChunkUploadError> {
        let parts = self.list_parallel_parts(key).await?;
        let mut out = Vec::with_capacity(parts.len());
        for (idx, path) in parts {
            let meta = self.disk.metadata(&path).await.map_err(|err| {
                ChunkUploadError::Storage(format!("failed to stat parallel part {path}: {err}"))
            })?;
            out.push((idx, path, meta.size));
        }
        Ok(out)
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
                let file = open_async_regular_nofollow(path).await?;
                let written = Arc::new(AtomicU64::new(0));
                let stream = bounded_file_stream(file, max_bytes, Arc::clone(&written));
                self.disk.write_stream(dest_path, stream).await.map_err(|err| {
                    let actual = written.load(Ordering::Acquire);
                    if actual > max_bytes {
                        ChunkUploadError::ChunkTooLarge {
                            actual,
                            max: max_bytes,
                        }
                    } else {
                        ChunkUploadError::Storage(format!("failed to stream chunk to disk: {err}"))
                    }
                })?;
                Ok(written.load(Ordering::Acquire))
            }
            other => Err(ChunkUploadError::Storage(format!(
                "unsupported upload source {other:?}"
            ))),
        }
    }

    async fn append_payload_to_temp(
        &self,
        staging_path: &str,
        temp_path: &str,
        payload: &UploadPayload,
        max_chunk_bytes: u64,
        max_total_bytes: u64,
    ) -> Result<(u64, u64), ChunkUploadError> {
        let existing_read = self.disk.read_stream(staging_path).await.map_err(|err| {
            ChunkUploadError::Storage(format!("failed to read existing staging chunk: {err}"))
        })?;

        let tail_source = match payload.source() {
            UploadSource::Bytes(b) => {
                let len = u64::try_from(b.len()).unwrap_or(u64::MAX);
                if len > max_chunk_bytes {
                    return Err(ChunkUploadError::ChunkTooLarge {
                        actual: len,
                        max: max_chunk_bytes,
                    });
                }
                TailSource::Bytes(Some(Bytes::from(b.clone())))
            }
            UploadSource::FilePath(path) => {
                let file = open_async_regular_nofollow(path).await?;
                TailSource::File {
                    file,
                    buf: vec![0u8; 64 * 1024],
                }
            }
            other => {
                return Err(ChunkUploadError::Storage(format!(
                    "unsupported upload source {other:?}"
                )));
            }
        };

        let chunk_written = Arc::new(AtomicU64::new(0));
        let total_written = Arc::new(AtomicU64::new(0));

        let stream = AppendStream {
            existing: Some(existing_read.stream),
            tail: tail_source,
            chunk_written: Arc::clone(&chunk_written),
            total_written: Arc::clone(&total_written),
            max_chunk_bytes,
            max_total_bytes,
            failed: false,
        };

        self.disk.write_stream(temp_path, stream).await.map_err(|err| {
            let chunk_bytes = chunk_written.load(Ordering::Acquire);
            let total_bytes = total_written.load(Ordering::Acquire);
            if chunk_bytes > max_chunk_bytes {
                ChunkUploadError::ChunkTooLarge {
                    actual: chunk_bytes,
                    max: max_chunk_bytes,
                }
            } else if total_bytes > max_total_bytes {
                ChunkUploadError::TotalSizeExceeded {
                    actual: total_bytes,
                    max: max_total_bytes,
                }
            } else {
                ChunkUploadError::Storage(format!("failed to append sequential chunk: {err}"))
            }
        })?;

        Ok((
            chunk_written.load(Ordering::Acquire),
            total_written.load(Ordering::Acquire),
        ))
    }

    /// Lists all `.part` files strictly inside `chunks_root` older than `cutoff`.
    ///
    /// Propagates disk listing and metadata errors instead of skipping them.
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
        self.list_stale_with_suffix(&format!(".{CHUNK_EXTENSION}"), cutoff)
            .await
    }

    async fn list_stale_with_suffix(
        &self,
        suffix: &str,
        cutoff: SystemTime,
    ) -> Result<Vec<DiskChunkFile>, ChunkUploadError> {
        let mut stream = self.disk.all_files(&self.chunks_root);
        let prefix = format!("{}/", self.chunks_root);
        let locks_prefix = format!("{}/{LOCKS_DIR_NAME}/", self.chunks_root);
        let mut stale = Vec::new();

        while let Some(item) = stream.next().await {
            let path = item.map_err(|err| {
                ChunkUploadError::Storage(format!("failed to scan chunks directory: {err}"))
            })?;
            if !path.starts_with(&prefix) || path.starts_with(&locks_prefix) || !path.ends_with(suffix) {
                continue;
            }
            if let Some(modified) = self.disk.last_modified(&path).await.map_err(|err| {
                ChunkUploadError::Storage(format!("failed to inspect mtime for {path}: {err}"))
            })? && modified < cutoff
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

    /// Deletes all stale `.part` files strictly inside `chunks_root` older than `cutoff`.
    ///
    /// Each candidate is re-verified (`last_modified < cutoff`) while holding its fixed async
    /// lock stripe so concurrently refreshed active chunks are never deleted. Does not invoke
    /// recursive `Disk::delete_directory` because `laravel::storage::Disk` does not expose an
    /// atomic non-recursive directory remove operation.
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError::UnsafePath`] or [`ChunkUploadError::Storage`].
    pub async fn clear_before(&self, cutoff: SystemTime) -> Result<ClearReport, ChunkUploadError> {
        let stale = self.old_chunk_files_before(cutoff).await?;
        let mut report = ClearReport::default();

        for entry in stale {
            let stripe = StorageKey::stripe_for_relative_path(&self.chunks_root, &entry.path);
            let _guard = async_stripe_lock(stripe).lock().await;

            if let Err(err) = self.assert_inside_chunks(&entry.path) {
                report.found += 1;
                report.failed.push((entry.path, err.to_string()));
                continue;
            }

            // Re-check modification time under the lock so a concurrently refreshed chunk is
            // never deleted.
            match self.disk.last_modified(&entry.path).await {
                Ok(Some(modified)) if modified < cutoff => {}
                Ok(_) => continue,
                Err(err) => {
                    report.found += 1;
                    report.failed.push((entry.path, err.to_string()));
                    continue;
                }
            }

            report.found += 1;
            match self.disk.delete(&entry.path).await {
                Ok(()) => {
                    report.deleted += 1;
                    report.deleted_paths.push(entry.path);
                }
                Err(err) => {
                    report.failed.push((entry.path, err.to_string()));
                }
            }
        }

        // Reclaim stale internal manifest and abandoned `.tmp` staging files without modifying
        // `.part` `found`/`deleted` counts, while reporting any recheck/deletion failures.
        for suffix in [format!(".{MANIFEST_EXTENSION}"), ".tmp".to_owned()] {
            let stale_internal = self.list_stale_with_suffix(&suffix, cutoff).await?;
            for entry in stale_internal {
                let stripe = StorageKey::stripe_for_relative_path(&self.chunks_root, &entry.path);
                let _guard = async_stripe_lock(stripe).lock().await;
                if let Err(err) = self.assert_inside_chunks(&entry.path) {
                    report.failed.push((entry.path, err.to_string()));
                    continue;
                }
                match self.disk.last_modified(&entry.path).await {
                    Ok(Some(modified)) if modified < cutoff => {
                        if let Err(err) = self.disk.delete(&entry.path).await {
                            report.failed.push((entry.path, err.to_string()));
                        }
                    }
                    Ok(_) => {}
                    Err(err) => {
                        report.failed.push((entry.path, err.to_string()));
                    }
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

    /// Validates that `directory` is strictly inside `chunks_root`.
    ///
    /// Because [`laravel::storage::Disk`] exposes only recursive `delete_directory` (not an
    /// atomic non-recursive `rmdir`), [`DiskChunkStorage`] intentionally leaves empty shard
    /// directories in place rather than issuing recursive deletions that could race with
    /// concurrent uploads or remove non-`.part` entries. Use [`laravel_rust_chunk_upload_core::LocalChunkStorage`]
    /// when local non-recursive empty-directory pruning is required.
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError::UnsafePath`] if `directory` escapes `chunks_root`.
    pub async fn delete_empty_directories(&self, directory: &str) -> Result<(), ChunkUploadError> {
        let current = directory.trim_matches('/');
        self.assert_inside_chunks(current)
    }

    fn assert_inside_chunks(&self, relative: &str) -> Result<(), ChunkUploadError> {
        let prefix = format!("{}/", self.chunks_root);
        if relative != self.chunks_root && !relative.starts_with(&prefix) {
            return Err(ChunkUploadError::UnsafePath(format!(
                "path {relative:?} is outside chunks root {:?}",
                self.chunks_root
            )));
        }
        if relative.contains("..")
            || relative.contains('\\')
            || relative.bytes().any(|b| b == 0 || b < 0x20 || b == 0x7f)
        {
            return Err(ChunkUploadError::UnsafePath(format!(
                "unsafe path rejected: {relative:?}"
            )));
        }
        Ok(())
    }
}

fn allocate_completion_id(key: &StorageKey) -> String {
    let now_nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    StorageKey::unique_single(key.as_hex(), next_disk_nonce(), now_nanos)
        .as_hex()
        .to_owned()
}

fn map_remaining_quota_err(
    err: ChunkUploadError,
    existing_size: u64,
    max_chunk_size: u64,
    max_total_size: u64,
) -> ChunkUploadError {
    match err {
        ChunkUploadError::ChunkTooLarge { actual, .. } if actual <= max_chunk_size => {
            ChunkUploadError::TotalSizeExceeded {
                actual: existing_size.saturating_add(actual),
                max: max_total_size,
            }
        }
        other => other,
    }
}

async fn open_async_regular_nofollow(path: &std::path::Path) -> Result<tokio::fs::File, ChunkUploadError> {
    let mut opts = tokio::fs::OpenOptions::new();
    opts.read(true);
    #[cfg(unix)]
    {
        opts.custom_flags(libc::O_NOFOLLOW);
    }
    let file = opts.open(path).await.map_err(|err| {
        #[cfg(unix)]
        if err.raw_os_error() == Some(libc::ELOOP) {
            return ChunkUploadError::UnsafePath("uploaded source file is a symbolic link".to_owned());
        }
        ChunkUploadError::Storage(format!("failed to open chunk upload file: {err}"))
    })?;

    let meta = file
        .metadata()
        .await
        .map_err(|err| ChunkUploadError::Storage(format!("failed to inspect opened upload file: {err}")))?;
    if !meta.file_type().is_file() {
        return Err(ChunkUploadError::UnsafePath(
            "uploaded source path must be a regular file".to_owned(),
        ));
    }
    Ok(file)
}

fn bounded_file_stream(
    file: tokio::fs::File,
    max_bytes: u64,
    written_out: Arc<AtomicU64>,
) -> Pin<Box<dyn Stream<Item = Result<Bytes, std::io::Error>> + Send + 'static>> {
    struct FileChunkStream {
        file: tokio::fs::File,
        written: u64,
        written_out: Arc<AtomicU64>,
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
                    this.written = next;
                    this.written_out.store(next, Ordering::Release);
                    if next > this.max_bytes {
                        this.done = true;
                        return Poll::Ready(Some(Err(std::io::Error::other(
                            "chunk payload exceeded max_chunk_size quota",
                        ))));
                    }
                    Poll::Ready(Some(Ok(Bytes::copy_from_slice(filled))))
                }
            }
        }
    }

    Box::pin(FileChunkStream {
        file,
        written: 0,
        written_out,
        max_bytes,
        buf: vec![0u8; 64 * 1024],
        done: false,
    })
}

enum TailSource {
    Bytes(Option<Bytes>),
    File { file: tokio::fs::File, buf: Vec<u8> },
    Done,
}

struct AppendStream {
    existing: Option<laravel::storage::ByteStream>,
    tail: TailSource,
    chunk_written: Arc<AtomicU64>,
    total_written: Arc<AtomicU64>,
    max_chunk_bytes: u64,
    max_total_bytes: u64,
    failed: bool,
}

impl Stream for AppendStream {
    type Item = Result<Bytes, laravel::Error>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if this.failed {
            return Poll::Ready(None);
        }

        if let Some(stream) = this.existing.as_mut() {
            match stream.as_mut().poll_next(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Some(Ok(chunk))) => {
                    let next_total = this
                        .total_written
                        .load(Ordering::Acquire)
                        .saturating_add(u64::try_from(chunk.len()).unwrap_or(u64::MAX));
                    this.total_written.store(next_total, Ordering::Release);
                    if next_total > this.max_total_bytes {
                        this.failed = true;
                        return Poll::Ready(Some(Err(laravel::abort_with(
                            413,
                            "upload exceeded max_total_size quota",
                        ))));
                    }
                    return Poll::Ready(Some(Ok(chunk)));
                }
                Poll::Ready(Some(Err(err))) => {
                    this.failed = true;
                    return Poll::Ready(Some(Err(err)));
                }
                Poll::Ready(None) => {
                    this.existing = None;
                }
            }
        }

        match &mut this.tail {
            TailSource::Bytes(opt) => {
                let Some(tail) = opt.take() else {
                    this.tail = TailSource::Done;
                    return Poll::Ready(None);
                };
                let added = u64::try_from(tail.len()).unwrap_or(u64::MAX);
                let next_chunk = this.chunk_written.load(Ordering::Acquire).saturating_add(added);
                let next_total = this.total_written.load(Ordering::Acquire).saturating_add(added);
                this.chunk_written.store(next_chunk, Ordering::Release);
                this.total_written.store(next_total, Ordering::Release);
                if next_chunk > this.max_chunk_bytes || next_total > this.max_total_bytes {
                    this.failed = true;
                    return Poll::Ready(Some(Err(laravel::abort_with(
                        413,
                        "upload exceeded configured size quota",
                    ))));
                }
                this.tail = TailSource::Done;
                Poll::Ready(Some(Ok(tail)))
            }
            TailSource::File { file, buf } => {
                let mut read_buf = tokio::io::ReadBuf::new(buf);
                match Pin::new(file).poll_read(cx, &mut read_buf) {
                    Poll::Pending => Poll::Pending,
                    Poll::Ready(Err(err)) => {
                        this.failed = true;
                        Poll::Ready(Some(Err(laravel::abort_with(
                            500,
                            format!("failed to read chunk upload stream: {err}"),
                        ))))
                    }
                    Poll::Ready(Ok(())) => {
                        let filled = read_buf.filled();
                        if filled.is_empty() {
                            this.tail = TailSource::Done;
                            return Poll::Ready(None);
                        }
                        let added = u64::try_from(filled.len()).unwrap_or(u64::MAX);
                        let next_chunk = this.chunk_written.load(Ordering::Acquire).saturating_add(added);
                        let next_total = this.total_written.load(Ordering::Acquire).saturating_add(added);
                        this.chunk_written.store(next_chunk, Ordering::Release);
                        this.total_written.store(next_total, Ordering::Release);
                        if next_chunk > this.max_chunk_bytes || next_total > this.max_total_bytes {
                            this.failed = true;
                            return Poll::Ready(Some(Err(laravel::abort_with(
                                413,
                                "upload exceeded configured size quota",
                            ))));
                        }
                        Poll::Ready(Some(Ok(Bytes::copy_from_slice(filled))))
                    }
                }
            }
            TailSource::Done => Poll::Ready(None),
        }
    }
}

fn concat_disk_parts_stream(
    disk: Disk,
    part_paths: Vec<String>,
    max_total: u64,
    written_out: Arc<AtomicU64>,
) -> Pin<Box<dyn Stream<Item = Result<Bytes, laravel::Error>> + Send + 'static>> {
    type OpenFuture =
        Pin<Box<dyn std::future::Future<Output = laravel::Result<laravel::storage::ReadFile>> + Send>>;

    struct ConcatPartsStream {
        disk: Disk,
        remaining: std::collections::VecDeque<String>,
        opening: Option<OpenFuture>,
        current: Option<laravel::storage::ByteStream>,
        written: u64,
        written_out: Arc<AtomicU64>,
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
                            this.written = next;
                            this.written_out.store(next, Ordering::Release);
                            if next > this.max_total {
                                this.failed = true;
                                return Poll::Ready(Some(Err(laravel::abort_with(
                                    413,
                                    "merged upload exceeded max_total_size quota",
                                ))));
                            }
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
        written_out,
        max_total,
        failed: false,
    })
}

#[cfg(test)]
mod fault_tests {
    use super::*;
    use laravel::{Application, config::filesystems};
    use std::fs;

    #[tokio::test]
    async fn disk_manifest_and_listing_faults() -> Result<(), Box<dyn std::error::Error>> {
        let tmp = tempfile::tempdir()?;
        let root = tmp.path().to_owned();
        let app = Application::configure()
            .with_env("APP_ENV", "testing")
            .with_config(move |cfg, _| {
                cfg.filesystems.disks.insert(
                    "local".into(),
                    filesystems::DiskConfig::Local(filesystems::LocalDisk::new(root.clone())),
                );
            })
            .with_providers(|providers| {
                providers.add(crate::ChunkUploadServiceProvider::new());
            })
            .create();
        app.scope(async || {
            let store = app.resolve::<DiskChunkStorage>().await;
            let key = StorageKey::unique_single("sample.bin", 1, 1);
            let state = UploadManifest::new_parallel(2, None);
            store.write_manifest(&key, &state).await?;
            let path = tmp.path().join(key.manifest_path(store.chunks_root()));
            let bytes = fs::read(&path)?;
            fs::write(&path, &bytes[..bytes.len() / 2])?;
            assert!(store.read_manifest(&key).await.is_err());
            fs::remove_file(&path)?;
            fs::create_dir(&path)?;
            assert!(store.write_manifest(&key, &state).await.is_err());
            fs::remove_dir(&path)?;
            store.write_manifest(&key, &state).await?;
            let dir = tmp.path().join(key.upload_dir(store.chunks_root()));
            fs::write(&dir, b"not a directory")?;
            assert!(store.list_parallel_parts_with_sizes(&key).await.is_err());
            assert_eq!(fs::read(path)?, bytes);
            assert!(
                !tmp.path()
                    .join(key.merged_file_path(store.chunks_root()))
                    .exists()
            );
            Ok(())
        })
        .await
    }
}

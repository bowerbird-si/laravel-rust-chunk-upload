//! Local filesystem chunk storage, fixed-stripe locking, atomic staging, and stale chunk cleanup.
//!
//! Ported from `pion/laravel-chunk-upload` v1.6.3 (MIT), `src/Storage/ChunkStorage.php`,
//! `src/ChunkFile.php`, and `src/Commands/ClearChunksCommand.php`.

use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::{
    CHUNK_EXTENSION, ChunkUploadError, CoreConfig, LOCK_STRIPES, LOCKS_DIR_NAME, MANIFEST_EXTENSION,
    StorageKey, UploadManifest, validate_chunks_directory,
};

static TEMP_NONCE: AtomicU64 = AtomicU64::new(1);

const MAX_MANIFEST_BYTES: u64 = 16 * 1024;

pub(crate) fn next_nonce() -> u64 {
    let pid = u64::from(std::process::id());
    let seq = TEMP_NONCE.fetch_add(1, Ordering::Relaxed);
    (pid << 32) ^ seq
}

/// Fixed-size array of in-process mutex stripes so concurrent threads serialize with strictly
/// bounded process memory regardless of how many distinct upload keys are processed over time.
fn in_process_stripe_lock(stripe: usize) -> &'static Mutex<()> {
    static STRIPES: OnceLock<[Mutex<()>; LOCK_STRIPES]> = OnceLock::new();
    let array = STRIPES.get_or_init(|| std::array::from_fn(|_| Mutex::new(())));
    &array[stripe % LOCK_STRIPES]
}

/// Metadata for a single stored `.part` chunk file discovered in [`LocalChunkStorage`].
///
/// PHP equivalent: `Pion\Laravel\ChunkUpload\ChunkFile`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChunkFileEntry {
    relative_path: String,
    absolute_path: PathBuf,
    modified_at: SystemTime,
}

impl ChunkFileEntry {
    /// Creates a `ChunkFileEntry`.
    #[must_use]
    pub fn new(relative_path: String, absolute_path: PathBuf, modified_at: SystemTime) -> Self {
        Self {
            relative_path,
            absolute_path,
            modified_at,
        }
    }

    /// Returns the path relative to the disk root (using forward slashes).
    ///
    /// PHP equivalent: `ChunkFile::getPath()`.
    #[must_use]
    pub fn relative_path(&self) -> &str {
        &self.relative_path
    }

    /// Returns the absolute filesystem path.
    ///
    /// PHP equivalent: `ChunkFile::getAbsolutePath()`.
    #[must_use]
    pub fn absolute_path(&self) -> &Path {
        &self.absolute_path
    }

    /// Returns the file's last-modified timestamp.
    ///
    /// PHP equivalent: `ChunkFile::getModifiedTime()`.
    #[must_use]
    pub const fn modified_at(&self) -> SystemTime {
        self.modified_at
    }

    /// Returns the last-modified Unix timestamp in seconds.
    #[must_use]
    pub fn modified_unix_secs(&self) -> u64 {
        self.modified_at
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_secs())
    }
}

impl fmt::Display for ChunkFileEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "ChunkFile {} uploaded at {}",
            self.relative_path,
            self.modified_unix_secs()
        )
    }
}

/// Summary returned by stale chunk cleanup (`uploads:clear`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ClearReport {
    /// Total number of expired `.part` files confirmed stale.
    pub found: usize,
    /// Number of expired `.part` files deleted.
    pub deleted: usize,
    /// Relative paths of deleted `.part` files.
    pub deleted_paths: Vec<String>,
    /// Files that could not be deleted `(relative_path, error_message)`.
    pub failed: Vec<(String, String)>,
}

impl ClearReport {
    /// Formats the summary line matching PHP `ClearChunksCommand::handle()`:
    /// - `"Chunks: no old files"` when `found == 0`
    /// - `"Chunks: cleared 1 file"` when `deleted == 1`
    /// - `"Chunks: cleared N files"` otherwise
    #[must_use]
    pub fn summary_message(&self) -> String {
        if self.found == 0 {
            "Chunks: no old files".to_owned()
        } else if self.deleted == 1 {
            "Chunks: cleared 1 file".to_owned()
        } else {
            format!("Chunks: cleared {} files", self.deleted)
        }
    }
}

/// Local filesystem storage for chunked uploads.
///
/// Enforces that all writes, reads, merges, and stale-file deletions stay strictly inside
/// `<disk_root>/<chunks_root>`, refuses symbolic links (`O_NOFOLLOW` on Unix + component and
/// canonical-root checks), and serializes concurrent writes, merges, and stale-chunk cleanup on
/// bounded fixed lock stripes.
///
/// PHP equivalent: `Pion\Laravel\ChunkUpload\Storage\ChunkStorage`.
#[derive(Debug, Clone)]
pub struct LocalChunkStorage {
    disk_root: PathBuf,
    chunks_root: String,
    config: CoreConfig,
}

impl LocalChunkStorage {
    /// Creates a `LocalChunkStorage` rooted at `disk_root` using settings from `config`.
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError::InvalidConfig`] if `config` or `storage_chunks` is invalid,
    /// or [`ChunkUploadError::UnsafePath`] if `disk_root` is empty.
    pub fn new(disk_root: impl Into<PathBuf>, config: CoreConfig) -> Result<Self, ChunkUploadError> {
        config.validate()?;
        let disk_root = disk_root.into();
        if disk_root.as_os_str().is_empty() {
            return Err(ChunkUploadError::UnsafePath(
                "disk_root must not be empty".to_owned(),
            ));
        }
        let chunks_root = validate_chunks_directory(&config.storage_chunks)?;
        Ok(Self {
            disk_root,
            chunks_root,
            config,
        })
    }

    /// Returns the disk root directory.
    #[must_use]
    pub fn disk_root(&self) -> &Path {
        &self.disk_root
    }

    /// Returns the validated chunks directory relative to the disk root (without trailing slash).
    #[must_use]
    pub fn chunks_root(&self) -> &str {
        &self.chunks_root
    }

    /// Returns the chunks directory with a trailing slash, matching PHP `ChunkStorage::directory()`.
    #[must_use]
    pub fn directory(&self) -> String {
        format!("{}/", self.chunks_root)
    }

    /// Returns the absolute path to `<disk_root>/<chunks_root>`.
    #[must_use]
    pub fn chunks_root_path(&self) -> PathBuf {
        self.disk_root.join(&self.chunks_root)
    }

    /// Returns the active [`CoreConfig`].
    #[must_use]
    pub const fn config(&self) -> &CoreConfig {
        &self.config
    }

    /// Resolves a relative path safely under `disk_root`, ensuring it stays strictly inside
    /// `<disk_root>/<chunks_root>`, contains no traversal segments or symlinks along the path,
    /// and that its deepest existing ancestor canonicalizes inside the canonical chunks root.
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError::UnsafePath`] if `relative` escapes `chunks_root` or encounters
    /// a symbolic link.
    pub fn resolve_inside_chunks(&self, relative: &str) -> Result<PathBuf, ChunkUploadError> {
        let normalized = normalize_relative_subpath(relative)?;
        let prefix = format!("{}/", self.chunks_root);
        if normalized != self.chunks_root && !normalized.starts_with(&prefix) {
            return Err(ChunkUploadError::UnsafePath(format!(
                "path {relative:?} is outside chunks root {:?}",
                self.chunks_root
            )));
        }

        let mut current = self.disk_root.clone();
        let mut deepest_existing: Option<PathBuf> = None;

        for segment in normalized.split('/') {
            current.push(segment);
            match fs::symlink_metadata(&current) {
                Ok(meta) if meta.file_type().is_symlink() => {
                    return Err(ChunkUploadError::UnsafePath(format!(
                        "symbolic link rejected inside chunks directory: {}",
                        current.display()
                    )));
                }
                Ok(_) => {
                    deepest_existing = Some(current.clone());
                }
                Err(err) if err.kind() == io::ErrorKind::NotFound => {
                    // Remaining components do not exist yet; syntax has already been validated.
                }
                Err(err) => {
                    return Err(ChunkUploadError::Storage(format!(
                        "failed to inspect path {}: {err}",
                        current.display()
                    )));
                }
            }
        }

        let chunks_root_abs = self.chunks_root_path();
        if chunks_root_abs.exists()
            && let Some(existing) = deepest_existing
        {
            let canon_root = fs::canonicalize(&chunks_root_abs).map_err(|err| {
                ChunkUploadError::Storage(format!("failed to canonicalize chunks root: {err}"))
            })?;
            let canon_existing = fs::canonicalize(&existing).map_err(|err| {
                ChunkUploadError::Storage(format!("failed to canonicalize chunk path: {err}"))
            })?;
            if !canon_existing.starts_with(&canon_root) {
                return Err(ChunkUploadError::UnsafePath(format!(
                    "resolved path {} escaped canonical chunks root {}",
                    canon_existing.display(),
                    canon_root.display()
                )));
            }
        }

        Ok(current)
    }

    /// Ensures `<disk_root>/<relative_dir>` exists inside `chunks_root` without following symlinks.
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError::UnsafePath`] or [`ChunkUploadError::Storage`] on failure.
    pub fn ensure_dir_inside_chunks(&self, relative_dir: &str) -> Result<PathBuf, ChunkUploadError> {
        let normalized = normalize_relative_subpath(relative_dir)?;
        let prefix = format!("{}/", self.chunks_root);
        if normalized != self.chunks_root && !normalized.starts_with(&prefix) {
            return Err(ChunkUploadError::UnsafePath(format!(
                "directory {relative_dir:?} is outside chunks root {:?}",
                self.chunks_root
            )));
        }

        let mut current = self.disk_root.clone();
        if !current.exists() {
            fs::create_dir_all(&current).map_err(|err| {
                ChunkUploadError::Storage(format!("failed to create disk root {}: {err}", current.display()))
            })?;
        }

        for segment in normalized.split('/') {
            current.push(segment);
            match fs::symlink_metadata(&current) {
                Ok(meta) => {
                    if meta.file_type().is_symlink() {
                        return Err(ChunkUploadError::UnsafePath(format!(
                            "symbolic link rejected at {}",
                            current.display()
                        )));
                    }
                    if !meta.file_type().is_dir() {
                        return Err(ChunkUploadError::Storage(format!(
                            "expected directory at {}, found non-directory",
                            current.display()
                        )));
                    }
                }
                Err(err) if err.kind() == io::ErrorKind::NotFound => {
                    if let Err(create_err) = fs::create_dir(&current) {
                        if create_err.kind() != io::ErrorKind::AlreadyExists {
                            return Err(ChunkUploadError::Storage(format!(
                                "failed to create directory {}: {create_err}",
                                current.display()
                            )));
                        }
                        let meta = fs::symlink_metadata(&current).map_err(|e| {
                            ChunkUploadError::Storage(format!(
                                "failed to re-check directory {}: {e}",
                                current.display()
                            ))
                        })?;
                        if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
                            return Err(ChunkUploadError::UnsafePath(format!(
                                "unsafe entry created concurrently at {}",
                                current.display()
                            )));
                        }
                    }
                }
                Err(err) => {
                    return Err(ChunkUploadError::Storage(format!(
                        "failed to inspect directory {}: {err}",
                        current.display()
                    )));
                }
            }
        }

        let canon_root = fs::canonicalize(self.chunks_root_path())
            .map_err(|err| ChunkUploadError::Storage(format!("failed to canonicalize chunks root: {err}")))?;
        let canon_dir = fs::canonicalize(&current).map_err(|err| {
            ChunkUploadError::Storage(format!("failed to canonicalize chunk directory: {err}"))
        })?;
        if !canon_dir.starts_with(&canon_root) {
            return Err(ChunkUploadError::UnsafePath(format!(
                "created directory {} escaped canonical chunks root",
                canon_dir.display()
            )));
        }

        Ok(current)
    }

    /// Executes `f` while holding both an in-process mutex stripe and an OS exclusive file lock
    /// on the fixed lock stripe file `<chunks_root>/.locks/stripe-<NN>.lock`.
    ///
    /// Lock stripe files are fixed in number (`LOCK_STRIPES = 64`) and are never unlinked,
    /// avoiding inode-unlink races across processes and keeping lock memory and file count
    /// strictly bounded.
    ///
    /// # Errors
    ///
    /// Returns lock acquisition errors or the error returned by `f`.
    pub fn with_stripe_lock<T>(
        &self,
        stripe: usize,
        f: impl FnOnce() -> Result<T, ChunkUploadError>,
    ) -> Result<T, ChunkUploadError> {
        let stripe_idx = stripe % LOCK_STRIPES;
        let mutex = in_process_stripe_lock(stripe_idx);
        let _in_proc_guard = match mutex.lock() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };

        let locks_dir_rel = format!("{}/{LOCKS_DIR_NAME}", self.chunks_root);
        self.ensure_dir_inside_chunks(&locks_dir_rel)?;

        let lock_rel = StorageKey::lock_stripe_path(&self.chunks_root, stripe_idx);
        let lock_abs = self.resolve_inside_chunks(&lock_rel)?;

        let mut opts = OpenOptions::new();
        opts.create(true).read(true).write(true).truncate(false);
        let lock_file = open_regular_nofollow(&lock_abs, &mut opts)?;

        lock_file
            .lock()
            .map_err(|err| ChunkUploadError::Storage(format!("failed to acquire upload file lock: {err}")))?;

        let result = f();
        let _ = lock_file.unlock();
        result
    }

    /// Executes `f` while holding both an in-process mutex stripe and an OS exclusive file lock
    /// for `key`.
    ///
    /// # Errors
    ///
    /// Returns lock acquisition errors or the error returned by `f`.
    pub fn with_upload_lock<T>(
        &self,
        key: &StorageKey,
        f: impl FnOnce() -> Result<T, ChunkUploadError>,
    ) -> Result<T, ChunkUploadError> {
        self.with_stripe_lock(key.lock_stripe(), f)
    }

    /// Reads the persisted [`UploadManifest`] for `key`, returning `Ok(None)` only when no
    /// manifest exists yet.
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError::UnsafePath`] or [`ChunkUploadError::Storage`] on I/O or
    /// corruption errors.
    pub fn read_manifest(&self, key: &StorageKey) -> Result<Option<UploadManifest>, ChunkUploadError> {
        let rel = key.manifest_path(&self.chunks_root);
        let abs = self.resolve_inside_chunks(&rel)?;
        let mut opts = OpenOptions::new();
        opts.read(true);
        let file = match open_regular_nofollow_opt(&abs, &mut opts)? {
            Some(f) => f,
            None => return Ok(None),
        };

        let mut bytes = Vec::new();
        let mut limited = file.take(MAX_MANIFEST_BYTES + 1);
        limited
            .read_to_end(&mut bytes)
            .map_err(|err| ChunkUploadError::Storage(format!("failed to read upload manifest: {err}")))?;
        if u64::try_from(bytes.len()).unwrap_or(u64::MAX) > MAX_MANIFEST_BYTES {
            return Err(ChunkUploadError::Storage(
                "upload manifest exceeded maximum allowed size".to_owned(),
            ));
        }

        UploadManifest::from_json_bytes(&bytes).map(Some)
    }

    /// Persists `manifest` for `key` atomically via sibling temp file and rename.
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError::UnsafePath`] or [`ChunkUploadError::Storage`] on failure.
    pub fn write_manifest_atomic(
        &self,
        key: &StorageKey,
        manifest: &UploadManifest,
    ) -> Result<(), ChunkUploadError> {
        let parent_rel = key.merged_parent_dir(&self.chunks_root);
        self.ensure_dir_inside_chunks(&parent_rel)?;

        let dest_rel = key.manifest_path(&self.chunks_root);
        let temp_rel = key.manifest_temp_path(&self.chunks_root, next_nonce());
        let dest_abs = self.resolve_inside_chunks(&dest_rel)?;
        let temp_abs = self.resolve_inside_chunks(&temp_rel)?;

        let bytes = manifest.to_json_bytes()?;
        let mut opts = OpenOptions::new();
        opts.create_new(true).write(true);
        let mut tmp_file = open_regular_nofollow(&temp_abs, &mut opts)?;

        if let Err(err) = tmp_file.write_all(&bytes).and_then(|()| tmp_file.flush()) {
            drop(tmp_file);
            let _ = fs::remove_file(&temp_abs);
            return Err(ChunkUploadError::Storage(format!(
                "failed to write upload manifest: {err}"
            )));
        }
        drop(tmp_file);

        if let Ok(meta) = fs::symlink_metadata(&dest_abs)
            && meta.file_type().is_symlink()
        {
            let _ = fs::remove_file(&temp_abs);
            return Err(ChunkUploadError::UnsafePath(
                "upload manifest destination is a symbolic link".to_owned(),
            ));
        }

        if let Err(err) = fs::rename(&temp_abs, &dest_abs) {
            let _ = fs::remove_file(&temp_abs);
            return Err(ChunkUploadError::Storage(format!(
                "failed to atomically install upload manifest: {err}"
            )));
        }

        Ok(())
    }

    /// Stages `payload` into a unique temporary file `temp_rel` inside `chunks_root`, enforcing
    /// `max_bytes`, and returns `(temp_abs, actual_bytes_written)`.
    ///
    /// The caller can validate total quotas before renaming `temp_abs` into place, or remove
    /// `temp_abs` on rejection.
    ///
    /// # Errors
    ///
    /// Returns quota, unsafe-path, or storage errors (and cleans up `temp_rel` on failure).
    pub(crate) fn stage_payload_temp(
        &self,
        temp_rel: &str,
        payload: &crate::UploadPayload,
        max_bytes: u64,
    ) -> Result<(PathBuf, u64), ChunkUploadError> {
        let temp_abs = self.resolve_inside_chunks(temp_rel)?;
        if let Some(parent) = temp_abs.parent()
            && let Ok(rel_parent) = parent.strip_prefix(&self.disk_root)
        {
            let rel_str = path_to_slash_string(rel_parent)?;
            self.ensure_dir_inside_chunks(&rel_str)?;
        }

        let mut opts = OpenOptions::new();
        opts.create_new(true).write(true);
        let mut tmp_file = open_regular_nofollow(&temp_abs, &mut opts)?;

        let written = match payload.copy_bounded_to(&mut tmp_file, max_bytes) {
            Ok(n) => n,
            Err(err) => {
                drop(tmp_file);
                let _ = fs::remove_file(&temp_abs);
                return Err(err);
            }
        };

        if let Err(err) = tmp_file.flush() {
            drop(tmp_file);
            let _ = fs::remove_file(&temp_abs);
            return Err(ChunkUploadError::Storage(format!(
                "failed to flush chunk staging file: {err}"
            )));
        }
        drop(tmp_file);

        Ok((temp_abs, written))
    }

    /// Atomically installs an already-staged temporary file `temp_abs` to `dest_rel` inside
    /// `chunks_root`, refusing symbolic links at the destination.
    pub(crate) fn install_staged_temp(
        &self,
        temp_abs: &Path,
        dest_rel: &str,
    ) -> Result<PathBuf, ChunkUploadError> {
        let dest_abs = self.resolve_inside_chunks(dest_rel)?;
        if let Some(parent) = dest_abs.parent()
            && let Ok(rel_parent) = parent.strip_prefix(&self.disk_root)
        {
            let rel_str = path_to_slash_string(rel_parent)?;
            self.ensure_dir_inside_chunks(&rel_str)?;
        }

        if let Ok(meta) = fs::symlink_metadata(&dest_abs)
            && meta.file_type().is_symlink()
        {
            let _ = fs::remove_file(temp_abs);
            return Err(ChunkUploadError::UnsafePath(
                "destination chunk path is a symbolic link".to_owned(),
            ));
        }

        if let Err(err) = fs::rename(temp_abs, &dest_abs) {
            let _ = fs::remove_file(temp_abs);
            return Err(ChunkUploadError::Storage(format!(
                "failed to atomically install chunk file: {err}"
            )));
        }

        Ok(dest_abs)
    }

    /// Writes `payload` atomically to `dest_rel` inside `chunks_root` using a sibling temporary
    /// file and atomic rename, enforcing `max_bytes`.
    ///
    /// # Errors
    ///
    /// Returns quota, unsafe path, or storage errors.
    pub fn write_payload_atomic(
        &self,
        dest_rel: &str,
        temp_rel: &str,
        payload: &crate::UploadPayload,
        max_bytes: u64,
    ) -> Result<u64, ChunkUploadError> {
        let (temp_abs, written) = self.stage_payload_temp(temp_rel, payload, max_bytes)?;
        self.install_staged_temp(&temp_abs, dest_rel)?;
        Ok(written)
    }

    /// Streams validated parallel parts (`part_indices`, in exact order) belonging to `key` into a
    /// unique sibling temp file and atomically renames it to `key.merged_file_path(...)`,
    /// enforcing `max_total_size` before and during copy.
    ///
    /// Only parts stored under `key`'s validated upload directory are read; caller-supplied
    /// arbitrary paths are never accepted.
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError::TotalSizeExceeded`], [`ChunkUploadError::InvalidChunkParameters`],
    /// [`ChunkUploadError::UnsafePath`], or [`ChunkUploadError::Storage`].
    pub fn merge_parts_atomic(
        &self,
        key: &StorageKey,
        part_indices: &[u64],
        max_total_size: u64,
    ) -> Result<(PathBuf, u64), ChunkUploadError> {
        let mut resolved_parts = Vec::with_capacity(part_indices.len());
        let mut expected_total: u64 = 0;

        for &idx in part_indices {
            let part_rel = key.part_path(&self.chunks_root, idx)?;
            let part_abs = self.resolve_inside_chunks(&part_rel)?;
            let meta = fs::symlink_metadata(&part_abs)
                .map_err(|err| ChunkUploadError::Storage(format!("failed to stat chunk part: {err}")))?;
            if meta.file_type().is_symlink() || !meta.file_type().is_file() {
                return Err(ChunkUploadError::UnsafePath(
                    "chunk part must be a regular file".to_owned(),
                ));
            }
            expected_total = expected_total.saturating_add(meta.len());
            if expected_total > max_total_size {
                return Err(ChunkUploadError::TotalSizeExceeded {
                    actual: expected_total,
                    max: max_total_size,
                });
            }
            resolved_parts.push(part_abs);
        }

        let merged_rel = key.merged_file_path(&self.chunks_root);
        let temp_rel = key.merge_temp_path(&self.chunks_root, next_nonce());
        let merged_abs = self.resolve_inside_chunks(&merged_rel)?;
        let temp_abs = self.resolve_inside_chunks(&temp_rel)?;

        let mut out_opts = OpenOptions::new();
        out_opts.create_new(true).write(true);
        let mut out = open_regular_nofollow(&temp_abs, &mut out_opts)?;

        let mut buf = [0u8; 64 * 1024];
        let mut total_written: u64 = 0;

        for part in &resolved_parts {
            let mut in_opts = OpenOptions::new();
            in_opts.read(true);
            let mut input = match open_regular_nofollow(part, &mut in_opts) {
                Ok(f) => f,
                Err(err) => {
                    drop(out);
                    let _ = fs::remove_file(&temp_abs);
                    return Err(err);
                }
            };

            loop {
                let n = match input.read(&mut buf) {
                    Ok(n) => n,
                    Err(err) => {
                        drop(out);
                        let _ = fs::remove_file(&temp_abs);
                        return Err(ChunkUploadError::Storage(format!(
                            "failed to read chunk part during merge: {err}"
                        )));
                    }
                };
                if n == 0 {
                    break;
                }
                let next = total_written.saturating_add(u64::try_from(n).unwrap_or(u64::MAX));
                if next > max_total_size {
                    drop(out);
                    let _ = fs::remove_file(&temp_abs);
                    return Err(ChunkUploadError::TotalSizeExceeded {
                        actual: next,
                        max: max_total_size,
                    });
                }
                if let Err(err) = out.write_all(&buf[..n]) {
                    drop(out);
                    let _ = fs::remove_file(&temp_abs);
                    return Err(ChunkUploadError::Storage(format!(
                        "failed to write merged output: {err}"
                    )));
                }
                total_written = next;
            }
        }

        if let Err(err) = out.flush() {
            drop(out);
            let _ = fs::remove_file(&temp_abs);
            return Err(ChunkUploadError::Storage(format!(
                "failed to flush merged output: {err}"
            )));
        }
        drop(out);

        if let Ok(meta) = fs::symlink_metadata(&merged_abs)
            && meta.file_type().is_symlink()
        {
            let _ = fs::remove_file(&temp_abs);
            return Err(ChunkUploadError::UnsafePath(
                "merged target path is a symbolic link".to_owned(),
            ));
        }

        if let Err(err) = fs::rename(&temp_abs, &merged_abs) {
            let _ = fs::remove_file(&temp_abs);
            return Err(ChunkUploadError::Storage(format!(
                "failed to atomically finalize merged file: {err}"
            )));
        }

        Ok((merged_abs, total_written))
    }

    /// Checks whether a specific parallel chunk index exists on disk (used for Resumable.js and
    /// Flow.js `GET` `testChunks` probes).
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError::InvalidChunkParameters`] or [`ChunkUploadError::UnsafePath`].
    pub fn has_chunk_part(&self, key: &StorageKey, chunk_index: u64) -> Result<bool, ChunkUploadError> {
        let part_rel = key.part_path(&self.chunks_root, chunk_index)?;
        let part_abs = self.resolve_inside_chunks(&part_rel)?;
        match fs::symlink_metadata(&part_abs) {
            Ok(meta) => Ok(!meta.file_type().is_symlink() && meta.file_type().is_file()),
            Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(err) => Err(ChunkUploadError::Storage(format!(
                "failed to check chunk part existence: {err}"
            ))),
        }
    }

    /// Lists all numeric `<index>.part` files inside `key`'s upload directory, sorted in
    /// ascending numeric order (`1, 2, ..., 10`, matching PHP's `natcasesort`), returning
    /// `(chunk_index, byte_size)`.
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError::UnsafePath`] or [`ChunkUploadError::Storage`].
    pub fn list_parallel_parts(&self, key: &StorageKey) -> Result<Vec<(u64, u64)>, ChunkUploadError> {
        let dir_rel = key.upload_dir(&self.chunks_root);
        let dir_abs = self.resolve_inside_chunks(&dir_rel)?;

        let read_dir = match fs::read_dir(&dir_abs) {
            Ok(rd) => rd,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(err) => {
                return Err(ChunkUploadError::Storage(format!(
                    "failed to list chunk upload directory: {err}"
                )));
            }
        };

        let mut parts = Vec::new();
        for entry_res in read_dir {
            let entry = entry_res.map_err(|err| {
                ChunkUploadError::Storage(format!("failed to read chunk directory entry: {err}"))
            })?;
            let path = entry.path();
            let meta = fs::symlink_metadata(&path)
                .map_err(|err| ChunkUploadError::Storage(format!("failed to stat chunk entry: {err}")))?;
            if meta.file_type().is_symlink() || !meta.file_type().is_file() {
                continue;
            }
            let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            let suffix = format!(".{CHUNK_EXTENSION}");
            let Some(stem) = name.strip_suffix(&suffix) else {
                continue;
            };
            if !stem.is_empty()
                && stem.bytes().all(|b| b.is_ascii_digit())
                && let Ok(idx) = stem.parse::<u64>()
                && idx >= 1
            {
                parts.push((idx, meta.len()));
            }
        }

        parts.sort_by_key(|(idx, _)| *idx);
        Ok(parts)
    }

    /// Lists all `.part` regular files recursively under `<disk_root>/<chunks_root>`, ignoring
    /// symlinks, `.locks/`, and non-`.part` files.
    ///
    /// PHP equivalent: `ChunkStorage::filesByDirectory($this->directory(), true)`.
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError::UnsafePath`] or [`ChunkUploadError::Storage`].
    pub fn all_chunk_files(&self) -> Result<Vec<ChunkFileEntry>, ChunkUploadError> {
        let root_abs = self.resolve_inside_chunks(&self.chunks_root)?;
        if !root_abs.exists() {
            return Ok(Vec::new());
        }

        let mut out = Vec::new();
        self.collect_files_with_suffix(&root_abs, &format!(".{CHUNK_EXTENSION}"), &mut out)?;
        out.sort_by(|a, b| a.relative_path.cmp(&b.relative_path));
        Ok(out)
    }

    /// Returns all `.part` files strictly older than `cutoff` inside `chunks_root`.
    ///
    /// PHP equivalent: `ChunkStorage::oldChunkFiles()`.
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError::UnsafePath`] or [`ChunkUploadError::Storage`].
    pub fn old_chunk_files_before(
        &self,
        cutoff: SystemTime,
    ) -> Result<Vec<ChunkFileEntry>, ChunkUploadError> {
        let all = self.all_chunk_files()?;
        Ok(all
            .into_iter()
            .filter(|entry| entry.modified_at < cutoff)
            .collect())
    }

    /// Returns all `.part` files older than `now - config.clear_age()` inside `chunks_root`.
    ///
    /// PHP equivalent: `ChunkStorage::oldChunkFiles()`.
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError::InvalidConfig`], [`ChunkUploadError::UnsafePath`], or
    /// [`ChunkUploadError::Storage`].
    pub fn old_chunk_files(&self, now: SystemTime) -> Result<Vec<ChunkFileEntry>, ChunkUploadError> {
        let age = self.config.clear_age()?;
        let cutoff = now.checked_sub(age).unwrap_or(UNIX_EPOCH);
        self.old_chunk_files_before(cutoff)
    }

    /// Deletes all `.part` files older than `cutoff` strictly inside `chunks_root` and removes
    /// parent directories emptied by those deletions up to (never including) `chunks_root`.
    ///
    /// Each candidate file is re-checked (`symlink_metadata` + modification time `< cutoff`)
    /// while holding its fixed lock stripe so concurrently refreshed active chunks are never
    /// deleted. Stale internal `.chunk-upload-meta` state files older than `cutoff` are also
    /// cleaned under their stripe lock without affecting `ClearReport` `.part` counts.
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError::UnsafePath`] or [`ChunkUploadError::Storage`] if scanning the
    /// chunks root fails. Individual file deletion errors are collected in [`ClearReport::failed`].
    pub fn clear_before(&self, cutoff: SystemTime) -> Result<ClearReport, ChunkUploadError> {
        let stale = self.old_chunk_files_before(cutoff)?;
        let mut report = ClearReport::default();

        for entry in stale {
            let stripe = StorageKey::stripe_for_relative_path(&self.chunks_root, &entry.relative_path);
            let rel = entry.relative_path.clone();

            let outcome = self.with_stripe_lock(stripe, || {
                let verified = self.resolve_inside_chunks(&rel)?;
                let meta = match fs::symlink_metadata(&verified) {
                    Ok(m) => m,
                    Err(err) if err.kind() == io::ErrorKind::NotFound => {
                        return Ok(ClearItemOutcome::Skipped);
                    }
                    Err(err) => {
                        return Err(ChunkUploadError::Storage(format!(
                            "failed to stat stale chunk: {err}"
                        )));
                    }
                };
                if meta.file_type().is_symlink() || !meta.file_type().is_file() {
                    return Err(ChunkUploadError::UnsafePath(
                        "refused to delete non-regular or symlink entry".to_owned(),
                    ));
                }

                // Re-verify modification time under the lock so a concurrently refreshed chunk
                // is never removed.
                let modified = meta
                    .modified()
                    .map_err(|err| ChunkUploadError::Storage(format!("failed to read chunk mtime: {err}")))?;
                if modified >= cutoff {
                    return Ok(ClearItemOutcome::Skipped);
                }

                fs::remove_file(&verified).map_err(|err| {
                    ChunkUploadError::Storage(format!("failed to delete stale chunk: {err}"))
                })?;

                if let Some((parent, _)) = rel.rsplit_once('/') {
                    let _ = self.delete_empty_directories(parent);
                }

                Ok(ClearItemOutcome::Deleted)
            });

            match outcome {
                Ok(ClearItemOutcome::Deleted) => {
                    report.found += 1;
                    report.deleted += 1;
                    report.deleted_paths.push(rel);
                }
                Ok(ClearItemOutcome::Skipped) => {}
                Err(err) => {
                    report.found += 1;
                    report.failed.push((rel, err.to_string()));
                }
            }
        }

        // Reclaim stale internal manifest and abandoned `.tmp` staging files without modifying
        // `.part` `found`/`deleted` counts, while reporting any deletion failures in `report.failed`.
        self.clear_stale_internal_files_before(cutoff, &mut report)?;

        Ok(report)
    }

    /// Deletes stale `.part` files older than `now - config.clear_age()` inside `chunks_root`.
    ///
    /// PHP equivalent: `ClearChunksCommand::handle()`.
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError::InvalidConfig`], [`ChunkUploadError::UnsafePath`], or
    /// [`ChunkUploadError::Storage`].
    pub fn clear_old_chunks(&self, now: SystemTime) -> Result<ClearReport, ChunkUploadError> {
        let age = self.config.clear_age()?;
        let cutoff = now.checked_sub(age).unwrap_or(UNIX_EPOCH);
        self.clear_before(cutoff)
    }

    /// Deletes empty subdirectories starting at `relative_dir` walking upward until (and never
    /// including) `chunks_root` or `.locks`.
    ///
    /// Uses atomic non-recursive `fs::remove_dir`, so directories containing newly created
    /// entries or non-`.part` files are never removed.
    ///
    /// PHP equivalent: `ChunkStorage::deleteEmptyDirectories()`.
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError::UnsafePath`] if a symlink or path outside `chunks_root` is
    /// encountered.
    pub fn delete_empty_directories(&self, relative_dir: &str) -> Result<(), ChunkUploadError> {
        let mut current = normalize_relative_subpath(relative_dir)?;
        let prefix = format!("{}/", self.chunks_root);
        let locks_dir = format!("{}/{LOCKS_DIR_NAME}", self.chunks_root);

        while !current.is_empty()
            && current != self.chunks_root
            && current != locks_dir
            && current.starts_with(&prefix)
        {
            let abs = self.resolve_inside_chunks(&current)?;
            let meta = match fs::symlink_metadata(&abs) {
                Ok(m) => m,
                Err(err) if err.kind() == io::ErrorKind::NotFound => break,
                Err(err) => {
                    return Err(ChunkUploadError::Storage(format!(
                        "failed to inspect directory for cleanup: {err}"
                    )));
                }
            };
            if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
                return Err(ChunkUploadError::UnsafePath(format!(
                    "refused to remove non-directory or symlink {current:?}"
                )));
            }

            // Atomic non-recursive rmdir: fails safely with DirectoryNotEmpty if anything exists.
            match fs::remove_dir(&abs) {
                Ok(()) => {}
                Err(err) if err.kind() == io::ErrorKind::NotFound => {}
                Err(_) => break,
            }

            match current.rsplit_once('/') {
                Some((parent, _)) => current = parent.to_owned(),
                None => break,
            }
        }

        Ok(())
    }

    /// Removes regular chunk/temp files inside `key`'s upload parts directory and removes the
    /// directory with non-recursive `fs::remove_dir` (refusing symlinks).
    pub(crate) fn cleanup_upload_dir(&self, key: &StorageKey) {
        let dir_rel = key.upload_dir(&self.chunks_root);
        let Ok(dir_abs) = self.resolve_inside_chunks(&dir_rel) else {
            return;
        };
        let Ok(meta) = fs::symlink_metadata(&dir_abs) else {
            return;
        };
        if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
            return;
        }
        if let Ok(entries) = fs::read_dir(&dir_abs) {
            for entry in entries.flatten() {
                let path = entry.path();
                if let Ok(em) = fs::symlink_metadata(&path)
                    && !em.file_type().is_symlink()
                    && em.file_type().is_file()
                {
                    let _ = fs::remove_file(&path);
                }
            }
        }
        let _ = fs::remove_dir(&dir_abs);
    }

    pub(crate) fn next_temp_nonce(&self) -> u64 {
        next_nonce()
    }

    fn clear_stale_internal_files_before(
        &self,
        cutoff: SystemTime,
        report: &mut ClearReport,
    ) -> Result<(), ChunkUploadError> {
        let root_abs = self.resolve_inside_chunks(&self.chunks_root)?;
        if !root_abs.exists() {
            return Ok(());
        }
        for suffix in [format!(".{MANIFEST_EXTENSION}"), ".tmp".to_owned()] {
            let mut entries = Vec::new();
            self.collect_files_with_suffix(&root_abs, &suffix, &mut entries)?;
            for entry in entries {
                if entry.modified_at >= cutoff {
                    continue;
                }
                let stripe = StorageKey::stripe_for_relative_path(&self.chunks_root, &entry.relative_path);
                let rel = entry.relative_path;
                let res = self.with_stripe_lock(stripe, || {
                    let verified = self.resolve_inside_chunks(&rel)?;
                    let meta = match fs::symlink_metadata(&verified) {
                        Ok(m) => m,
                        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(()),
                        Err(err) => {
                            return Err(ChunkUploadError::Storage(format!(
                                "failed to stat stale internal file: {err}"
                            )));
                        }
                    };
                    if meta.file_type().is_symlink() || !meta.file_type().is_file() {
                        return Err(ChunkUploadError::UnsafePath(
                            "refused to delete non-regular or symlink internal file".to_owned(),
                        ));
                    }
                    let modified = meta.modified().map_err(|err| {
                        ChunkUploadError::Storage(format!("failed to read internal file mtime: {err}"))
                    })?;
                    if modified >= cutoff {
                        return Ok(());
                    }
                    fs::remove_file(&verified).map_err(|err| {
                        ChunkUploadError::Storage(format!("failed to delete stale internal file: {err}"))
                    })?;
                    if let Some((parent, _)) = rel.rsplit_once('/') {
                        let _ = self.delete_empty_directories(parent);
                    }
                    Ok(())
                });
                if let Err(err) = res {
                    report.failed.push((rel, err.to_string()));
                }
            }
        }
        Ok(())
    }

    fn collect_files_with_suffix(
        &self,
        dir: &Path,
        suffix: &str,
        out: &mut Vec<ChunkFileEntry>,
    ) -> Result<(), ChunkUploadError> {
        let read_dir = fs::read_dir(dir).map_err(|err| {
            ChunkUploadError::Storage(format!(
                "failed to scan chunks directory {}: {err}",
                dir.display()
            ))
        })?;

        for entry_res in read_dir {
            let entry = entry_res.map_err(|err| {
                ChunkUploadError::Storage(format!("failed to read chunks directory entry: {err}"))
            })?;
            let path = entry.path();
            let meta = fs::symlink_metadata(&path).map_err(|err| {
                ChunkUploadError::Storage(format!("failed to stat {}: {err}", path.display()))
            })?;
            if meta.file_type().is_symlink() {
                continue;
            }
            let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            if meta.file_type().is_dir() {
                if name == LOCKS_DIR_NAME {
                    continue;
                }
                self.collect_files_with_suffix(&path, suffix, out)?;
                continue;
            }
            if !meta.file_type().is_file() || !name.ends_with(suffix) {
                continue;
            }
            let rel = path.strip_prefix(&self.disk_root).map_err(|_| {
                ChunkUploadError::UnsafePath("discovered chunk file escaped disk root".to_owned())
            })?;
            let rel_str = path_to_slash_string(rel)?;
            let modified = meta.modified().map_err(|err| {
                ChunkUploadError::Storage(format!("failed to read mtime for {}: {err}", path.display()))
            })?;
            out.push(ChunkFileEntry::new(rel_str, path, modified));
        }

        Ok(())
    }
}

enum ClearItemOutcome {
    Deleted,
    Skipped,
}

pub(crate) fn open_regular_nofollow(path: &Path, opts: &mut OpenOptions) -> Result<File, ChunkUploadError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.custom_flags(libc::O_NOFOLLOW);
    }
    let file = opts.open(path).map_err(|err| {
        #[cfg(unix)]
        if err.raw_os_error() == Some(libc::ELOOP) {
            return ChunkUploadError::UnsafePath(format!("symbolic link rejected at {}", path.display()));
        }
        ChunkUploadError::Storage(format!("failed to open {}: {err}", path.display()))
    })?;

    let meta = file.metadata().map_err(|err| {
        ChunkUploadError::Storage(format!("failed to inspect opened file {}: {err}", path.display()))
    })?;
    if !meta.file_type().is_file() {
        return Err(ChunkUploadError::UnsafePath(format!(
            "expected regular file at {}",
            path.display()
        )));
    }
    Ok(file)
}

fn open_regular_nofollow_opt(path: &Path, opts: &mut OpenOptions) -> Result<Option<File>, ChunkUploadError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.custom_flags(libc::O_NOFOLLOW);
    }
    let file = match opts.open(path) {
        Ok(f) => f,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(err) => {
            #[cfg(unix)]
            if err.raw_os_error() == Some(libc::ELOOP) {
                return Err(ChunkUploadError::UnsafePath(format!(
                    "symbolic link rejected at {}",
                    path.display()
                )));
            }
            return Err(ChunkUploadError::Storage(format!(
                "failed to open {}: {err}",
                path.display()
            )));
        }
    };

    let meta = file.metadata().map_err(|err| {
        ChunkUploadError::Storage(format!("failed to inspect opened file {}: {err}", path.display()))
    })?;
    if !meta.file_type().is_file() {
        return Err(ChunkUploadError::UnsafePath(format!(
            "expected regular file at {}",
            path.display()
        )));
    }
    Ok(Some(file))
}

/// Validates and normalizes a relative path using `/` separators with no `.` or `..` segments.
pub(crate) fn normalize_relative_subpath(raw: &str) -> Result<String, ChunkUploadError> {
    if raw.is_empty() || raw.starts_with('/') || raw.contains('\\') {
        return Err(ChunkUploadError::UnsafePath(format!(
            "unsafe relative path {raw:?}"
        )));
    }
    if raw.bytes().any(|b| b == 0 || b < 0x20 || b == 0x7f) {
        return Err(ChunkUploadError::UnsafePath(
            "path contains NUL or control characters".to_owned(),
        ));
    }

    let trimmed = raw.trim_end_matches('/');
    let mut parts = Vec::new();
    for seg in trimmed.split('/') {
        if seg.is_empty() || seg == "." || seg == ".." || seg.contains(':') {
            return Err(ChunkUploadError::UnsafePath(format!(
                "unsafe path segment {seg:?} in {raw:?}"
            )));
        }
        parts.push(seg);
    }

    if parts.is_empty() {
        return Err(ChunkUploadError::UnsafePath(
            "relative path resolved to empty".to_owned(),
        ));
    }

    Ok(parts.join("/"))
}

fn path_to_slash_string(path: &Path) -> Result<String, ChunkUploadError> {
    let mut segments = Vec::new();
    for comp in path.components() {
        match comp {
            Component::Normal(os) => {
                let s = os
                    .to_str()
                    .ok_or_else(|| ChunkUploadError::UnsafePath("non-UTF-8 path component".to_owned()))?;
                segments.push(s);
            }
            _ => {
                return Err(ChunkUploadError::UnsafePath(format!(
                    "unexpected path component in {}",
                    path.display()
                )));
            }
        }
    }
    Ok(segments.join("/"))
}

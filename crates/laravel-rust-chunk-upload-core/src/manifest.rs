//! Immutable per-upload state manifest shared by local and disk chunk storage backends.

use serde::{Deserialize, Serialize};

use crate::ChunkUploadError;

/// Current schema version for serialized [`UploadManifest`] state files.
pub const MANIFEST_SCHEMA_VERSION: u32 = 1;

/// Upload assembly mode recorded in an [`UploadManifest`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ManifestMode {
    /// Parallel/out-of-order chunk upload (`Dropzone`, `Resumable.js`, `Flow.js`).
    Parallel,
    /// Sequential RFC 7233 `Content-Range` upload.
    SequentialRange,
    /// Sequential 1-based indexed upload (`Plupload`, `simple-uploader`, `ng-file-upload`).
    SequentialIndexed,
}

/// Persistent per-upload state enforcing immutable chunk counts, contiguous progression, and
/// single-completion generation semantics under the upload lock.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UploadManifest {
    /// Manifest format version.
    pub version: u32,
    /// Active upload assembly mode.
    pub mode: ManifestMode,
    /// Immutable expected total chunk count for indexed/parallel uploads.
    pub total_chunks: Option<u64>,
    /// Immutable declared total byte size (from `Content-Range` or client metadata, when provided).
    pub declared_total_bytes: Option<u64>,
    /// Next expected 1-based chunk index for sequential indexed uploads.
    pub next_chunk_index: Option<u64>,
    /// Number of sequential chunks successfully committed so far.
    pub received_chunks: u64,
    /// Cumulative bytes committed in sequential staging so far.
    pub bytes_written: u64,
    /// Whether this upload key has already been finalized and issued to the caller.
    pub completed: bool,
}

impl UploadManifest {
    /// Creates a new in-progress parallel upload manifest bound to `total_chunks` and optional
    /// `declared_total_bytes`.
    #[must_use]
    pub const fn new_parallel(total_chunks: u64, declared_total_bytes: Option<u64>) -> Self {
        Self {
            version: MANIFEST_SCHEMA_VERSION,
            mode: ManifestMode::Parallel,
            total_chunks: Some(total_chunks),
            declared_total_bytes,
            next_chunk_index: None,
            received_chunks: 0,
            bytes_written: 0,
            completed: false,
        }
    }

    /// Creates a new in-progress sequential `Content-Range` manifest bound to `total_bytes`.
    #[must_use]
    pub const fn new_sequential_range(total_bytes: u64) -> Self {
        Self {
            version: MANIFEST_SCHEMA_VERSION,
            mode: ManifestMode::SequentialRange,
            total_chunks: None,
            declared_total_bytes: Some(total_bytes),
            next_chunk_index: None,
            received_chunks: 0,
            bytes_written: 0,
            completed: false,
        }
    }

    /// Creates a new in-progress sequential indexed manifest bound to `total_chunks`.
    #[must_use]
    pub const fn new_sequential_indexed(total_chunks: u64, declared_total_bytes: Option<u64>) -> Self {
        Self {
            version: MANIFEST_SCHEMA_VERSION,
            mode: ManifestMode::SequentialIndexed,
            total_chunks: Some(total_chunks),
            declared_total_bytes,
            next_chunk_index: Some(1),
            received_chunks: 0,
            bytes_written: 0,
            completed: false,
        }
    }

    /// Validates an incoming parallel chunk against this existing manifest, binding a late
    /// `declared_total_bytes` if none was recorded yet.
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError::UploadAlreadyCompleted`] if the upload already finished, or
    /// [`ChunkUploadError::InvalidChunkParameters`] if `total_chunks` or `declared_total_bytes`
    /// conflict with the established upload.
    pub fn validate_parallel_chunk(
        &mut self,
        total_chunks: u64,
        declared_total_bytes: Option<u64>,
    ) -> Result<(), ChunkUploadError> {
        if self.completed {
            return Err(ChunkUploadError::UploadAlreadyCompleted);
        }
        if self.mode != ManifestMode::Parallel {
            return Err(ChunkUploadError::InvalidChunkParameters(
                "upload key is already bound to a sequential upload".to_owned(),
            ));
        }
        if self.total_chunks != Some(total_chunks) {
            return Err(ChunkUploadError::InvalidChunkParameters(format!(
                "parallel total chunks {total_chunks} does not match established upload count {:?}",
                self.total_chunks
            )));
        }
        match (self.declared_total_bytes, declared_total_bytes) {
            (Some(existing), Some(incoming)) if existing != incoming => {
                return Err(ChunkUploadError::InvalidChunkParameters(format!(
                    "declared total size {incoming} does not match established upload size {existing}"
                )));
            }
            (None, Some(incoming)) => {
                self.declared_total_bytes = Some(incoming);
            }
            _ => {}
        }
        Ok(())
    }

    /// Serializes the manifest to compact JSON bytes.
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError::Storage`] on serialization failure.
    pub fn to_json_bytes(&self) -> Result<Vec<u8>, ChunkUploadError> {
        serde_json::to_vec(self)
            .map_err(|err| ChunkUploadError::Storage(format!("failed to serialize upload manifest: {err}")))
    }

    /// Parses a manifest from JSON bytes.
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError::Storage`] if the manifest is malformed or unsupported.
    pub fn from_json_bytes(bytes: &[u8]) -> Result<Self, ChunkUploadError> {
        let parsed: Self = serde_json::from_slice(bytes)
            .map_err(|err| ChunkUploadError::Storage(format!("corrupt upload manifest: {err}")))?;
        if parsed.version != MANIFEST_SCHEMA_VERSION {
            return Err(ChunkUploadError::Storage(format!(
                "unsupported upload manifest schema version {}",
                parsed.version
            )));
        }
        Ok(parsed)
    }
}

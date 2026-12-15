//! Typed errors for chunked upload handling.
//!
//! Ported from `pion/laravel-chunk-upload` v1.6.3 (MIT), `src/Exceptions/*`.

use thiserror::Error;

/// Error returned by chunked upload detection, validation, storage, and assembly.
///
/// Maps PHP exceptions from `Pion\Laravel\ChunkUpload\Exceptions`:
/// - [`UploadMissingFileException`](Self::MissingFile)
/// - [`UploadFailedException`](Self::UploadFailed)
/// - [`ContentRangeValueToLargeException`](Self::ContentRangeTooLarge)
/// - [`ChunkInvalidValueException`](Self::InvalidChunkParameters)
/// - [`MissingChunkFilesException`](Self::MissingChunkFiles)
/// - [`ChunkSaveException`](Self::Storage)
#[derive(Debug, Error, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ChunkUploadError {
    /// The upload request did not include a file.
    ///
    /// PHP equivalent: `UploadMissingFileException` (HTTP 400).
    #[error("The request is missing a file")]
    MissingFile,

    /// The uploaded file failed transport or PHP-style upload validation.
    ///
    /// PHP equivalent: `UploadFailedException` (HTTP 500).
    #[error("Upload failed: {0}")]
    UploadFailed(String),

    /// A numeric value in the `Content-Range` header exceeded the representable range.
    ///
    /// PHP equivalent: `ContentRangeValueToLargeException`.
    #[error("The content range value is too large")]
    ContentRangeTooLarge,

    /// The `Content-Range` header is malformed, inverted, out of range, overlapping, or
    /// inconsistent with the uploaded chunk byte length.
    #[error("Invalid Content-Range header: {0}")]
    InvalidContentRange(String),

    /// Client-supplied chunk parameters are invalid (for example `_chunkSize < _currentChunkSize`,
    /// negative chunk numbers, zero total chunks, or chunk index out of bounds).
    ///
    /// PHP equivalent: `ChunkInvalidValueException`.
    #[error("The chunk parameters are invalid: {0}")]
    InvalidChunkParameters(String),

    /// A single chunk payload exceeded the configured `max_chunk_size` quota.
    #[error("Chunk size {actual} bytes exceeds maximum allowed chunk size of {max} bytes")]
    ChunkTooLarge {
        /// Actual or declared chunk size in bytes.
        actual: u64,
        /// Configured maximum chunk size in bytes.
        max: u64,
    },

    /// The declared or accumulated total upload size exceeded `max_total_size`.
    #[error("Upload size {actual} bytes exceeds maximum allowed total size of {max} bytes")]
    TotalSizeExceeded {
        /// Actual or declared total size in bytes.
        actual: u64,
        /// Configured maximum total size in bytes.
        max: u64,
    },

    /// The declared chunk count exceeded `max_chunk_count`.
    #[error("Chunk count {count} exceeds maximum allowed chunk count of {max}")]
    ChunkCountExceeded {
        /// Declared chunk count.
        count: u64,
        /// Configured maximum chunk count.
        max: u64,
    },

    /// A client-supplied upload identifier exceeded `max_identifier_bytes`.
    #[error("Upload identifier length {actual} bytes exceeds maximum allowed {max} bytes")]
    IdentifierTooLong {
        /// Actual identifier length in bytes.
        actual: usize,
        /// Configured maximum identifier length in bytes.
        max: usize,
    },

    /// The chunk upload configuration is invalid.
    #[error("Invalid chunk upload configuration: {0}")]
    InvalidConfig(String),

    /// Parallel merge could not find all expected chunk parts.
    ///
    /// PHP equivalent: `MissingChunkFilesException`.
    #[error("Missing chunk files for merge: expected {expected}, found {found}")]
    MissingChunkFiles {
        /// Total chunks expected.
        expected: u64,
        /// Distinct chunk files found.
        found: u64,
    },

    /// An upload with this storage key has already been completed and finalized.
    #[error("Upload has already been completed")]
    UploadAlreadyCompleted,

    /// A storage operation encountered a symbolic link or path outside the chunks root.
    #[error("Unsafe storage path rejected: {0}")]
    UnsafePath(String),

    /// A filesystem or disk storage operation failed.
    ///
    /// PHP equivalent: `ChunkSaveException`.
    #[error("Chunk storage error: {0}")]
    Storage(String),
}

impl ChunkUploadError {
    /// Suggested HTTP status code corresponding to this error.
    #[must_use]
    pub const fn http_status_code(&self) -> u16 {
        match self {
            Self::MissingFile
            | Self::ContentRangeTooLarge
            | Self::InvalidContentRange(_)
            | Self::InvalidChunkParameters(_)
            | Self::IdentifierTooLong { .. } => 400,
            Self::UploadAlreadyCompleted => 409,
            Self::ChunkTooLarge { .. } | Self::TotalSizeExceeded { .. } | Self::ChunkCountExceeded { .. } => {
                413
            }
            Self::UploadFailed(_)
            | Self::InvalidConfig(_)
            | Self::MissingChunkFiles { .. }
            | Self::UnsafePath(_)
            | Self::Storage(_) => 500,
        }
    }

    /// Returns a client-safe public error message suitable for HTTP responses without exposing
    /// internal storage paths or backend diagnostics.
    #[must_use]
    pub const fn public_message(&self) -> &'static str {
        match self {
            Self::MissingFile => "Missing upload file.",
            Self::ContentRangeTooLarge | Self::InvalidContentRange(_) => "Invalid Content-Range header.",
            Self::InvalidChunkParameters(_) => "Invalid chunk upload parameters.",
            Self::IdentifierTooLong { .. } => "Upload identifier is too long.",
            Self::UploadAlreadyCompleted => "This upload has already been completed.",
            Self::ChunkTooLarge { .. } => "Uploaded chunk exceeds the maximum allowed chunk size.",
            Self::TotalSizeExceeded { .. } => "Upload exceeds the maximum allowed total file size.",
            Self::ChunkCountExceeded { .. } => "Upload exceeds the maximum allowed chunk count.",
            Self::MissingChunkFiles { .. } => "Upload is missing required chunks.",
            Self::UploadFailed(_) | Self::InvalidConfig(_) | Self::UnsafePath(_) | Self::Storage(_) => {
                "Upload processing failed."
            }
        }
    }
}

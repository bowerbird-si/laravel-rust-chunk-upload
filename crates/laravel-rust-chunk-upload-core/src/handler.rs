//! Upload handlers and `HandlerFactory` auto-detection.
//!
//! Ported from `pion/laravel-chunk-upload` v1.6.3 (MIT), `src/Handler/*`.

use std::fmt;
use std::sync::Arc;

use crate::{ChunkRequest, ChunkUploadError, CoreConfig, NamingScope, StorageKey};

/// HTTP header name inspected by [`ContentRange`].
///
/// PHP equivalent: `ContentRangeUploadHandler::CONTENT_RANGE_INDEX`.
pub const CONTENT_RANGE_HEADER: &str = "content-range";

/// Plupload parameter name for 0-based chunk index.
///
/// PHP equivalent: `ChunksInRequestUploadHandler::KEY_CHUNK_NUMBER`.
pub const PLUPLOAD_CHUNK_KEY: &str = "chunk";

/// Plupload parameter name for total chunk count.
///
/// PHP equivalent: `ChunksInRequestUploadHandler::KEY_ALL_CHUNKS`.
pub const PLUPLOAD_CHUNKS_KEY: &str = "chunks";

/// Simple-uploader parameter name for 1-based chunk index.
///
/// PHP equivalent: `ChunksInRequestSimpleUploadHandler::KEY_CHUNK_NUMBER`.
pub const SIMPLE_CHUNK_KEY: &str = "chunkNumber";

/// Simple-uploader parameter name for total chunk count.
///
/// PHP equivalent: `ChunksInRequestSimpleUploadHandler::KEY_ALL_CHUNKS`.
pub const SIMPLE_TOTAL_CHUNKS_KEY: &str = "totalChunks";

/// Dropzone parameter name for the upload UUID.
///
/// PHP equivalent: `DropZoneUploadHandler::CHUNK_UUID_INDEX`.
pub const DROPZONE_UUID_KEY: &str = "dzuuid";

/// Dropzone parameter name for 0-based chunk index.
///
/// PHP equivalent: `DropZoneUploadHandler::CHUNK_INDEX`.
pub const DROPZONE_CHUNK_INDEX_KEY: &str = "dzchunkindex";

/// Dropzone parameter name for total file size in bytes.
///
/// PHP equivalent: `DropZoneUploadHandler::CHUNK_FILE_SIZE_INDEX`.
pub const DROPZONE_TOTAL_FILE_SIZE_KEY: &str = "dztotalfilesize";

/// Dropzone parameter name for nominal chunk size in bytes.
///
/// PHP equivalent: `DropZoneUploadHandler::CHUNK_SIZE_INDEX`.
pub const DROPZONE_CHUNK_SIZE_KEY: &str = "dzchunksize";

/// Dropzone parameter name for total chunk count.
///
/// PHP equivalent: `DropZoneUploadHandler::CHUNK_TOTAL_INDEX`.
pub const DROPZONE_TOTAL_CHUNKS_KEY: &str = "dztotalchunkcount";

/// Dropzone parameter name for chunk byte offset.
///
/// PHP equivalent: `DropZoneUploadHandler::CHUNK_OFFSET_INDEX`.
pub const DROPZONE_BYTE_OFFSET_KEY: &str = "dzchunkbyteoffset";

/// Resumable.js parameter name for upload identifier.
///
/// PHP equivalent: `ResumableJSUploadHandler::CHUNK_UUID_INDEX`.
pub const RESUMABLE_IDENTIFIER_KEY: &str = "resumableIdentifier";

/// Resumable.js parameter name for 1-based chunk number.
///
/// PHP equivalent: `ResumableJSUploadHandler::CHUNK_NUMBER_INDEX`.
pub const RESUMABLE_CHUNK_NUMBER_KEY: &str = "resumableChunkNumber";

/// Resumable.js parameter name for total chunks.
///
/// PHP equivalent: `ResumableJSUploadHandler::TOTAL_CHUNKS_INDEX`.
pub const RESUMABLE_TOTAL_CHUNKS_KEY: &str = "resumableTotalChunks";

/// Flow.js (`ng-flow`) parameter name for upload identifier.
///
/// PHP equivalent: `FlowJSUploadHandler::CHUNK_UUID_INDEX`.
pub const FLOW_IDENTIFIER_KEY: &str = "flowIdentifier";

/// Flow.js (`ng-flow`) parameter name for 1-based chunk number.
///
/// PHP equivalent: `FlowJSUploadHandler::CHUNK_NUMBER_INDEX`.
pub const FLOW_CHUNK_NUMBER_KEY: &str = "flowChunkNumber";

/// Flow.js (`ng-flow`) parameter name for total chunks.
///
/// PHP equivalent: `FlowJSUploadHandler::TOTAL_CHUNKS_INDEX`.
pub const FLOW_TOTAL_CHUNKS_KEY: &str = "flowTotalChunks";

/// ng-file-upload parameter name for 0-based chunk number.
///
/// PHP equivalent: `NgFileUploadHandler::KEY_CHUNK_NUMBER`.
pub const NG_CHUNK_NUMBER_KEY: &str = "_chunkNumber";

/// ng-file-upload parameter name for total file size.
///
/// PHP equivalent: `NgFileUploadHandler::KEY_TOTAL_SIZE`.
pub const NG_TOTAL_SIZE_KEY: &str = "_totalSize";

/// ng-file-upload parameter name for nominal chunk size.
///
/// PHP equivalent: `NgFileUploadHandler::KEY_CHUNK_SIZE`.
pub const NG_CHUNK_SIZE_KEY: &str = "_chunkSize";

/// ng-file-upload parameter name for current chunk size.
///
/// PHP equivalent: `NgFileUploadHandler::KEY_CHUNK_CURRENT_SIZE`.
pub const NG_CURRENT_CHUNK_SIZE_KEY: &str = "_currentChunkSize";

/// Built-in or custom upload handler kind.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum HandlerKind {
    /// RFC 7233 `Content-Range` header (Blueimp `jQuery-File-Upload`).
    ///
    /// PHP equivalent: `ContentRangeUploadHandler`.
    ContentRange,
    /// Zero-indexed `chunk` / `chunks` parameters (Plupload).
    ///
    /// PHP equivalent: `ChunksInRequestUploadHandler`.
    ChunksInRequest,
    /// Flow.js / ng-flow parallel chunked uploads.
    ///
    /// PHP equivalent: `FlowJSUploadHandler`.
    FlowJs,
    /// Resumable.js parallel chunked uploads.
    ///
    /// PHP equivalent: `ResumableJSUploadHandler`.
    ResumableJs,
    /// Dropzone.js parallel chunked uploads.
    ///
    /// PHP equivalent: `DropZoneUploadHandler`.
    DropZone,
    /// One-indexed `chunkNumber` / `totalChunks` parameters (`simple-uploader`).
    ///
    /// PHP equivalent: `ChunksInRequestSimpleUploadHandler`.
    ChunksInRequestSimple,
    /// `ng-file-upload` chunked uploads.
    ///
    /// PHP equivalent: `NgFileUploadHandler`.
    NgFileUpload,
    /// Non-chunked single-request fallback upload.
    ///
    /// PHP equivalent: `SingleUploadHandler`.
    Single,
    /// User-registered custom handler identified by name.
    Custom(String),
}

impl HandlerKind {
    /// Returns the short handler ID prefix matching upstream PHP (`AbstractHandler::createChunkFileName`).
    #[must_use]
    pub fn handler_id(&self) -> &str {
        match self {
            Self::ContentRange => "cr",
            Self::ChunksInRequest | Self::ChunksInRequestSimple | Self::NgFileUpload => "cnr",
            Self::FlowJs => "fjs",
            Self::ResumableJs => "rjs",
            Self::DropZone => "dz",
            Self::Single => "single",
            Self::Custom(name) => name.as_str(),
        }
    }

    /// Returns a distinct canonical handler tag used in [`StorageKey`] derivation so handlers that
    /// share the upstream `"cnr"` prefix (`ChunksInRequest`, `ChunksInRequestSimple`,
    /// `NgFileUpload`) never collide on storage keys.
    #[must_use]
    pub fn storage_key_tag(&self) -> String {
        match self {
            Self::ContentRange => "cr".to_owned(),
            Self::ChunksInRequest => "cnr:plupload".to_owned(),
            Self::ChunksInRequestSimple => "cnr:simple".to_owned(),
            Self::NgFileUpload => "cnr:ng".to_owned(),
            Self::FlowJs => "fjs".to_owned(),
            Self::ResumableJs => "rjs".to_owned(),
            Self::DropZone => "dz".to_owned(),
            Self::Single => "single".to_owned(),
            Self::Custom(name) => format!("custom:{name}"),
        }
    }

    /// Returns the upstream PHP short class name for built-in handlers.
    #[must_use]
    pub fn php_class_name(&self) -> &str {
        match self {
            Self::ContentRange => "ContentRangeUploadHandler",
            Self::ChunksInRequest => "ChunksInRequestUploadHandler",
            Self::FlowJs => "FlowJSUploadHandler",
            Self::ResumableJs => "ResumableJSUploadHandler",
            Self::DropZone => "DropZoneUploadHandler",
            Self::ChunksInRequestSimple => "ChunksInRequestSimpleUploadHandler",
            Self::NgFileUpload => "NgFileUploadHandler",
            Self::Single => "SingleUploadHandler",
            Self::Custom(name) => name.as_str(),
        }
    }

    /// Parses a built-in handler kind from either its PHP class name, snake_case name, or short ID.
    #[must_use]
    pub fn parse_builtin(name: &str) -> Option<Self> {
        match name.trim() {
            "ContentRangeUploadHandler" | "content_range" | "content-range" | "blueimp" | "cr" => {
                Some(Self::ContentRange)
            }
            "ChunksInRequestUploadHandler" | "chunks_in_request" | "plupload" | "cnr" => {
                Some(Self::ChunksInRequest)
            }
            "FlowJSUploadHandler" | "flow_js" | "flowjs" | "flow" | "fjs" => Some(Self::FlowJs),
            "ResumableJSUploadHandler" | "resumable_js" | "resumablejs" | "resumable" | "rjs" => {
                Some(Self::ResumableJs)
            }
            "DropZoneUploadHandler" | "dropzone" | "drop_zone" | "dz" => Some(Self::DropZone),
            "ChunksInRequestSimpleUploadHandler" | "chunks_in_request_simple" | "simple" => {
                Some(Self::ChunksInRequestSimple)
            }
            "NgFileUploadHandler" | "ng_file_upload" | "ng-file-upload" => Some(Self::NgFileUpload),
            "SingleUploadHandler" | "single" => Some(Self::Single),
            _ => None,
        }
    }
}

impl fmt::Display for HandlerKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.php_class_name())
    }
}

/// Strategy used to persist and assemble chunks for a detected handler.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum SaveMode {
    /// Non-chunked single upload (`SingleSave`).
    Single,
    /// Sequential append-and-finalize upload (`ChunkSave`).
    Sequential,
    /// Parallel/out-of-order per-part save and atomic merge (`ParallelSave`).
    Parallel,
}

/// Parsed and validated RFC 7233 `Content-Range` byte range (`bytes start-end/total`).
///
/// Invariant enforced at construction: `bytes_total > 0` and `bytes_start <= bytes_end < bytes_total`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ContentRange {
    bytes_start: u64,
    bytes_end: u64,
    bytes_total: u64,
}

impl ContentRange {
    /// Constructs a validated [`ContentRange`], enforcing `bytes_total > 0` and
    /// `bytes_start <= bytes_end < bytes_total`.
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError::InvalidContentRange`] if bounds are invalid.
    pub fn new(bytes_start: u64, bytes_end: u64, bytes_total: u64) -> Result<Self, ChunkUploadError> {
        if bytes_total == 0 {
            return Err(ChunkUploadError::InvalidContentRange(
                "total size in Content-Range must be greater than zero".to_owned(),
            ));
        }
        if bytes_start > bytes_end {
            return Err(ChunkUploadError::InvalidContentRange(format!(
                "start byte {bytes_start} exceeds end byte {bytes_end}"
            )));
        }
        if bytes_end >= bytes_total {
            return Err(ChunkUploadError::InvalidContentRange(format!(
                "end byte {bytes_end} is out of range for total size {bytes_total}"
            )));
        }

        Ok(Self {
            bytes_start,
            bytes_end,
            bytes_total,
        })
    }

    /// Parses a present `Content-Range` header strictly according to RFC 7233
    /// `bytes <start>-<end>/<total>`.
    ///
    /// Rejects empty headers, non-`bytes` units, unsatisfied ranges (`bytes */total`),
    /// trailing characters, non-digit tokens, integer overflow, zero totals, inverted bounds,
    /// and `bytes_end >= bytes_total`.
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError::ContentRangeTooLarge`] on integer overflow or
    /// [`ChunkUploadError::InvalidContentRange`] on malformed syntax or out-of-range byte bounds.
    pub fn parse(header: &str) -> Result<Self, ChunkUploadError> {
        let trimmed = header.trim();
        if trimmed.is_empty() {
            return Err(ChunkUploadError::InvalidContentRange(
                "Content-Range header must not be empty".to_owned(),
            ));
        }

        let Some(rest) = trimmed.strip_prefix("bytes ") else {
            return Err(ChunkUploadError::InvalidContentRange(
                "Content-Range header must use 'bytes <start>-<end>/<total>' syntax".to_owned(),
            ));
        };
        let Some((range_part, total_str)) = rest.split_once('/') else {
            return Err(ChunkUploadError::InvalidContentRange(
                "Content-Range header is missing '/<total>'".to_owned(),
            ));
        };
        let Some((start_str, end_str)) = range_part.split_once('-') else {
            return Err(ChunkUploadError::InvalidContentRange(
                "Content-Range header is missing '<start>-<end>' byte range".to_owned(),
            ));
        };

        if !is_ascii_digits(start_str) || !is_ascii_digits(end_str) || !is_ascii_digits(total_str) {
            return Err(ChunkUploadError::InvalidContentRange(
                "Content-Range bounds and total must be unsigned ASCII integers".to_owned(),
            ));
        }

        let bytes_start: u64 = start_str
            .parse()
            .map_err(|_| ChunkUploadError::ContentRangeTooLarge)?;
        let bytes_end: u64 = end_str
            .parse()
            .map_err(|_| ChunkUploadError::ContentRangeTooLarge)?;
        let bytes_total: u64 = total_str
            .parse()
            .map_err(|_| ChunkUploadError::ContentRangeTooLarge)?;

        Self::new(bytes_start, bytes_end, bytes_total)
    }

    /// Returns the inclusive first byte offset (`0`-based).
    #[must_use]
    pub const fn bytes_start(&self) -> u64 {
        self.bytes_start
    }

    /// Returns the inclusive last byte offset (`bytes_start <= bytes_end < bytes_total`).
    #[must_use]
    pub const fn bytes_end(&self) -> u64 {
        self.bytes_end
    }

    /// Returns the total file size in bytes (`> 0`).
    #[must_use]
    pub const fn bytes_total(&self) -> u64 {
        self.bytes_total
    }

    /// Returns the expected inclusive byte length of this chunk (`bytes_end - bytes_start + 1`).
    #[must_use]
    pub const fn expected_chunk_len(&self) -> u64 {
        (self.bytes_end - self.bytes_start).saturating_add(1)
    }

    /// Returns whether this range starts at byte offset `0`.
    #[must_use]
    pub const fn is_first_chunk(&self) -> bool {
        self.bytes_start == 0
    }

    /// Returns whether this range ends at the final byte (`bytes_total - 1`).
    #[must_use]
    pub const fn is_last_chunk(&self) -> bool {
        self.bytes_end >= self.bytes_total.saturating_sub(1)
    }

    /// Computes upload progress percentage matching PHP `ContentRangeUploadHandler::getPercentageDone()`:
    /// `ceil(bytes_end / bytes_total * 100)`.
    #[must_use]
    pub fn percentage_done(&self) -> u8 {
        if self.bytes_total == 0 {
            return 0;
        }
        ceil_percentage(self.bytes_end, self.bytes_total)
    }
}

/// Resolved handler state for one upload request.
///
/// Carries all metadata needed by `ChunkSave`, `ParallelSave`, `SingleSave`, and controllers
/// (`is_first_chunk`, `is_last_chunk`, `is_chunked_upload`, `percentage_done`, storage key,
/// declared sizes, and save mode).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DetectedHandler {
    kind: HandlerKind,
    save_mode: SaveMode,
    is_first_chunk: bool,
    is_last_chunk: bool,
    is_chunked_upload: bool,
    requires_final_chunk_on_last_chunk: bool,
    percentage_done: u8,
    current_chunk: Option<u64>,
    total_chunks: Option<u64>,
    content_range: Option<ContentRange>,
    declared_total_size: Option<u64>,
    declared_chunk_size: Option<u64>,
    storage_key: Option<StorageKey>,
}

impl DetectedHandler {
    /// Constructs a `DetectedHandler` for a custom handler implementation.
    #[allow(clippy::too_many_arguments)]
    #[must_use]
    pub fn custom(
        name: impl Into<String>,
        save_mode: SaveMode,
        is_first_chunk: bool,
        is_last_chunk: bool,
        is_chunked_upload: bool,
        requires_final_chunk_on_last_chunk: bool,
        percentage_done: u8,
        current_chunk: Option<u64>,
        total_chunks: Option<u64>,
        storage_key: Option<StorageKey>,
    ) -> Self {
        Self {
            kind: HandlerKind::Custom(name.into()),
            save_mode,
            is_first_chunk,
            is_last_chunk,
            is_chunked_upload,
            requires_final_chunk_on_last_chunk,
            percentage_done: percentage_done.min(100),
            current_chunk,
            total_chunks,
            content_range: None,
            declared_total_size: None,
            declared_chunk_size: None,
            storage_key,
        }
    }

    /// Returns the detected [`HandlerKind`].
    #[must_use]
    pub const fn kind(&self) -> &HandlerKind {
        &self.kind
    }

    /// Returns the [`SaveMode`] (`Single`, `Sequential`, or `Parallel`).
    #[must_use]
    pub const fn save_mode(&self) -> SaveMode {
        self.save_mode
    }

    /// Returns whether this request carries the first chunk.
    ///
    /// PHP equivalent: `AbstractHandler::isFirstChunk()`.
    #[must_use]
    pub const fn is_first_chunk(&self) -> bool {
        self.is_first_chunk
    }

    /// Returns whether this request carries the last chunk.
    ///
    /// PHP equivalent: `AbstractHandler::isLastChunk()`.
    #[must_use]
    pub const fn is_last_chunk(&self) -> bool {
        self.is_last_chunk
    }

    /// Returns whether this request is a multi-chunk upload.
    ///
    /// PHP equivalent: `AbstractHandler::isChunkedUpload()`.
    #[must_use]
    pub const fn is_chunked_upload(&self) -> bool {
        self.is_chunked_upload
    }

    /// Returns whether the frontend expects final-file assembly on the last chunk request.
    ///
    /// PHP equivalent: `AbstractHandler::requiresFinalChunkOnLastChunk()`.
    #[must_use]
    pub const fn requires_final_chunk_on_last_chunk(&self) -> bool {
        self.requires_final_chunk_on_last_chunk
    }

    /// Returns the upload completion percentage (`0..=100`).
    ///
    /// PHP equivalent: `AbstractHandler::getPercentageDone()`.
    #[must_use]
    pub const fn percentage_done(&self) -> u8 {
        self.percentage_done
    }

    /// Updates `percentage_done` (used by parallel save after scanning stored parts).
    ///
    /// PHP equivalent: `HandleParallelUploadTrait::setPercentageDone()`.
    pub fn set_percentage_done(&mut self, percentage: u8) {
        self.percentage_done = percentage.min(100);
    }

    /// Returns the 1-based current chunk index for chunk-indexed handlers.
    ///
    /// PHP equivalent: `ChunksInRequestUploadHandler::getCurrentChunk()`.
    #[must_use]
    pub const fn current_chunk(&self) -> Option<u64> {
        self.current_chunk
    }

    /// Returns the total chunk count for chunk-indexed handlers.
    ///
    /// PHP equivalent: `ChunksInRequestUploadHandler::getTotalChunks()`.
    #[must_use]
    pub const fn total_chunks(&self) -> Option<u64> {
        self.total_chunks
    }

    /// Returns the parsed RFC 7233 [`ContentRange`] when handled by [`HandlerKind::ContentRange`].
    #[must_use]
    pub const fn content_range(&self) -> Option<ContentRange> {
        self.content_range
    }

    /// Returns the client-declared total file size in bytes, if provided by the protocol.
    #[must_use]
    pub const fn declared_total_size(&self) -> Option<u64> {
        self.declared_total_size
    }

    /// Returns the client-declared nominal chunk size in bytes, if provided by the protocol.
    #[must_use]
    pub const fn declared_chunk_size(&self) -> Option<u64> {
        self.declared_chunk_size
    }

    /// Returns the derived SHA-256 [`StorageKey`] (`None` for [`HandlerKind::Single`]).
    #[must_use]
    pub const fn storage_key(&self) -> Option<&StorageKey> {
        self.storage_key.as_ref()
    }

    /// Validates handler-level chunk indices and declared sizes against `config.quotas` before
    /// any bytes are written to disk.
    ///
    /// # Errors
    ///
    /// Returns quota or parameter errors if chunk counts, indices, or declared sizes are invalid.
    pub fn validate_for_save(&self, config: &CoreConfig) -> Result<(), ChunkUploadError> {
        if self.save_mode == SaveMode::Single {
            return Ok(());
        }

        if let Some(total_size) = self.declared_total_size
            && total_size > config.quotas.max_total_size
        {
            return Err(ChunkUploadError::TotalSizeExceeded {
                actual: total_size,
                max: config.quotas.max_total_size,
            });
        }

        if let Some(chunk_size) = self.declared_chunk_size
            && chunk_size > config.quotas.max_chunk_size
        {
            return Err(ChunkUploadError::ChunkTooLarge {
                actual: chunk_size,
                max: config.quotas.max_chunk_size,
            });
        }

        if let Some(range) = self.content_range {
            if range.bytes_total > config.quotas.max_total_size {
                return Err(ChunkUploadError::TotalSizeExceeded {
                    actual: range.bytes_total,
                    max: config.quotas.max_total_size,
                });
            }
            let expected = range.expected_chunk_len();
            if expected > config.quotas.max_chunk_size {
                return Err(ChunkUploadError::ChunkTooLarge {
                    actual: expected,
                    max: config.quotas.max_chunk_size,
                });
            }
        }

        if let (Some(current), Some(total)) = (self.current_chunk, self.total_chunks) {
            if total == 0 {
                return Err(ChunkUploadError::InvalidChunkParameters(
                    "total chunks must be greater than zero".to_owned(),
                ));
            }
            if total > config.quotas.max_chunk_count {
                return Err(ChunkUploadError::ChunkCountExceeded {
                    count: total,
                    max: config.quotas.max_chunk_count,
                });
            }
            if current == 0 || current > total {
                return Err(ChunkUploadError::InvalidChunkParameters(format!(
                    "chunk index {current} is outside valid range 1..={total}"
                )));
            }
        } else if self.save_mode == SaveMode::Parallel {
            return Err(ChunkUploadError::InvalidChunkParameters(
                "parallel upload requires current_chunk and total_chunks".to_owned(),
            ));
        }

        Ok(())
    }
}

/// Extension point for registering custom chunk upload handlers with [`HandlerFactory`].
///
/// PHP equivalent: subclassing `AbstractHandler` and registering it via `HandlerFactory::register()`.
pub trait CustomHandlerDetector: Send + Sync {
    /// Unique name of this custom handler.
    fn name(&self) -> &str;

    /// Returns `true` if this handler should handle `request`.
    ///
    /// # Errors
    ///
    /// Returns a [`ChunkUploadError`] if the request contains invalid parameters for this handler.
    fn can_be_used_for_request(&self, request: &ChunkRequest) -> Result<bool, ChunkUploadError>;

    /// Builds a [`DetectedHandler`] for `request`.
    ///
    /// # Errors
    ///
    /// Returns a [`ChunkUploadError`] if parameters or quotas are invalid.
    fn build(
        &self,
        request: &ChunkRequest,
        filename: &str,
        config: &CoreConfig,
    ) -> Result<DetectedHandler, ChunkUploadError>;
}

#[derive(Clone)]
enum HandlerEntry {
    Builtin(HandlerKind),
    Custom(Arc<dyn CustomHandlerDetector>),
}

impl fmt::Debug for HandlerEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Builtin(kind) => f.debug_tuple("Builtin").field(kind).finish(),
            Self::Custom(det) => f.debug_tuple("Custom").field(&det.name()).finish(),
        }
    }
}

/// Detects the appropriate chunk upload handler for an incoming [`ChunkRequest`].
///
/// PHP equivalent: `Pion\Laravel\ChunkUpload\Handler\HandlerFactory`.
#[derive(Debug, Clone)]
pub struct HandlerFactory {
    handlers: Vec<HandlerEntry>,
    fallback: HandlerKind,
}

impl Default for HandlerFactory {
    /// Creates a factory with the exact default priority order from `pion/laravel-chunk-upload`:
    /// 1. [`HandlerKind::ContentRange`] (Blueimp / RFC 7233)
    /// 2. [`HandlerKind::ChunksInRequest`] (Plupload)
    /// 3. [`HandlerKind::FlowJs`] (Flow.js / ng-flow)
    /// 4. [`HandlerKind::ResumableJs`] (Resumable.js)
    /// 5. [`HandlerKind::DropZone`] (Dropzone.js)
    /// 6. [`HandlerKind::ChunksInRequestSimple`] (simple-uploader)
    /// 7. [`HandlerKind::NgFileUpload`] (ng-file-upload)
    ///
    /// Fallback: [`HandlerKind::Single`].
    fn default() -> Self {
        Self {
            handlers: vec![
                HandlerEntry::Builtin(HandlerKind::ContentRange),
                HandlerEntry::Builtin(HandlerKind::ChunksInRequest),
                HandlerEntry::Builtin(HandlerKind::FlowJs),
                HandlerEntry::Builtin(HandlerKind::ResumableJs),
                HandlerEntry::Builtin(HandlerKind::DropZone),
                HandlerEntry::Builtin(HandlerKind::ChunksInRequestSimple),
                HandlerEntry::Builtin(HandlerKind::NgFileUpload),
            ],
            fallback: HandlerKind::Single,
        }
    }
}

impl HandlerFactory {
    /// Creates a factory with the default handler list and [`HandlerKind::Single`] fallback.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Appends a built-in handler to the detection list.
    ///
    /// PHP equivalent: `HandlerFactory::register()`.
    pub fn register_builtin(&mut self, kind: HandlerKind) -> &mut Self {
        self.handlers.push(HandlerEntry::Builtin(kind));
        self
    }

    /// Appends a custom handler detector to the detection list.
    ///
    /// PHP equivalent: `HandlerFactory::register()`.
    pub fn register_custom(&mut self, detector: Arc<dyn CustomHandlerDetector>) -> &mut Self {
        self.handlers.push(HandlerEntry::Custom(detector));
        self
    }

    /// Replaces the active handler list with an override list.
    ///
    /// PHP equivalent: `HandlerFactory::setHandlers()` / `config('chunk-upload.handlers.override')`.
    pub fn set_handlers(&mut self, kinds: impl IntoIterator<Item = HandlerKind>) -> &mut Self {
        self.handlers = kinds.into_iter().map(HandlerEntry::Builtin).collect();
        self
    }

    /// Sets the fallback handler used when no registered handler matches.
    ///
    /// PHP equivalent: `HandlerFactory::setFallbackHandler()`.
    pub fn set_fallback(&mut self, fallback: HandlerKind) -> &mut Self {
        self.fallback = fallback;
        self
    }

    /// Returns the ordered list of registered handler kinds.
    ///
    /// PHP equivalent: `HandlerFactory::getHandlers()`.
    #[must_use]
    pub fn handlers(&self) -> Vec<HandlerKind> {
        self.handlers
            .iter()
            .map(|entry| match entry {
                HandlerEntry::Builtin(kind) => kind.clone(),
                HandlerEntry::Custom(det) => HandlerKind::Custom(det.name().to_owned()),
            })
            .collect()
    }

    /// Returns the configured fallback handler kind.
    #[must_use]
    pub const fn fallback(&self) -> &HandlerKind {
        &self.fallback
    }

    /// Detects which handler matches `request`, falling back to `fallback_override` or
    /// [`fallback`](Self::fallback).
    ///
    /// PHP equivalent: `HandlerFactory::classFromRequest()`.
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError::ContentRangeTooLarge`], [`ChunkUploadError::InvalidContentRange`],
    /// or [`ChunkUploadError::InvalidChunkParameters`] when a matching handler rejects invalid
    /// client parameters.
    pub fn detect(
        &self,
        request: &ChunkRequest,
        fallback_override: Option<HandlerKind>,
    ) -> Result<HandlerKind, ChunkUploadError> {
        // Always validate any present `Content-Range` header before handler selection so even an
        // override list that omits `ContentRange` fails closed on malformed or overflowing headers.
        if let Some(header) = request.header(CONTENT_RANGE_HEADER) {
            let _ = ContentRange::parse(header)?;
        }

        for entry in &self.handlers {
            match entry {
                HandlerEntry::Builtin(kind) => {
                    if builtin_can_be_used(kind, request)? {
                        return Ok(kind.clone());
                    }
                }
                HandlerEntry::Custom(det) => {
                    if det.can_be_used_for_request(request)? {
                        return Ok(HandlerKind::Custom(det.name().to_owned()));
                    }
                }
            }
        }

        Ok(fallback_override.unwrap_or_else(|| self.fallback.clone()))
    }

    /// Detects the handler and constructs a [`DetectedHandler`] for `request` and `filename`.
    ///
    /// # Errors
    ///
    /// Returns a [`ChunkUploadError`] if detection, parameter parsing, or key derivation fails.
    pub fn resolve(
        &self,
        request: &ChunkRequest,
        filename: &str,
        config: &CoreConfig,
        fallback_override: Option<HandlerKind>,
    ) -> Result<DetectedHandler, ChunkUploadError> {
        let kind = self.detect(request, fallback_override)?;
        self.build(&kind, request, filename, config)
    }

    /// Constructs a [`DetectedHandler`] for a specific [`HandlerKind`].
    ///
    /// # Errors
    ///
    /// Returns a [`ChunkUploadError`] if parameters or key derivation fail.
    pub fn build(
        &self,
        kind: &HandlerKind,
        request: &ChunkRequest,
        filename: &str,
        config: &CoreConfig,
    ) -> Result<DetectedHandler, ChunkUploadError> {
        if let HandlerKind::Custom(name) = kind {
            for entry in &self.handlers {
                if let HandlerEntry::Custom(det) = entry
                    && det.name() == name
                {
                    return det.build(request, filename, config);
                }
            }
            return Err(ChunkUploadError::InvalidConfig(format!(
                "custom handler {name:?} is not registered"
            )));
        }

        build_builtin(kind, request, filename, config)
    }
}

/// Checks whether a specific built-in handler matches `request`.
///
/// PHP equivalent: `<Handler>::canBeUsedForRequest($request)`.
///
/// # Errors
///
/// Propagates validation errors for malformed `Content-Range` or invalid `ng-file-upload`
/// parameters.
pub fn builtin_can_be_used(kind: &HandlerKind, request: &ChunkRequest) -> Result<bool, ChunkUploadError> {
    match kind {
        HandlerKind::ContentRange => {
            let Some(header) = request.header(CONTENT_RANGE_HEADER) else {
                return Ok(false);
            };
            let _ = ContentRange::parse(header)?;
            Ok(true)
        }
        HandlerKind::ChunksInRequest => {
            Ok(request.has_param(PLUPLOAD_CHUNK_KEY) && request.has_param(PLUPLOAD_CHUNKS_KEY))
        }
        HandlerKind::FlowJs => Ok(request.has_param(FLOW_CHUNK_NUMBER_KEY)
            && request.has_param(FLOW_TOTAL_CHUNKS_KEY)
            && request.has_param(FLOW_IDENTIFIER_KEY)),
        HandlerKind::ResumableJs => Ok(request.has_param(RESUMABLE_CHUNK_NUMBER_KEY)
            && request.has_param(RESUMABLE_TOTAL_CHUNKS_KEY)
            && request.has_param(RESUMABLE_IDENTIFIER_KEY)),
        HandlerKind::DropZone => Ok(request.has_param(DROPZONE_UUID_KEY)
            && request.has_param(DROPZONE_TOTAL_CHUNKS_KEY)
            && request.has_param(DROPZONE_CHUNK_INDEX_KEY)),
        HandlerKind::ChunksInRequestSimple => {
            Ok(request.has_param(SIMPLE_CHUNK_KEY) && request.has_param(SIMPLE_TOTAL_CHUNKS_KEY))
        }
        HandlerKind::NgFileUpload => ng_can_be_used(request),
        HandlerKind::Single | HandlerKind::Custom(_) => Ok(false),
    }
}

/// Builds a [`DetectedHandler`] for one of the built-in handler kinds.
///
/// # Errors
///
/// Returns a [`ChunkUploadError`] if parameters, `Content-Range`, or storage key derivation fail.
pub fn build_builtin(
    kind: &HandlerKind,
    request: &ChunkRequest,
    filename: &str,
    config: &CoreConfig,
) -> Result<DetectedHandler, ChunkUploadError> {
    let scope = NamingScope::resolve(config, request);

    match kind {
        HandlerKind::Single => Ok(DetectedHandler {
            kind: HandlerKind::Single,
            save_mode: SaveMode::Single,
            is_first_chunk: true,
            is_last_chunk: true,
            is_chunked_upload: false,
            requires_final_chunk_on_last_chunk: true,
            percentage_done: 100,
            current_chunk: None,
            total_chunks: None,
            content_range: None,
            declared_total_size: None,
            declared_chunk_size: None,
            storage_key: None,
        }),
        HandlerKind::ContentRange => {
            let parsed = match request.header(CONTENT_RANGE_HEADER) {
                Some(header) => Some(ContentRange::parse(header)?),
                None => None,
            };
            let (is_first, is_last, is_chunked, pct, total_str, declared_total) = match parsed {
                Some(r) => (
                    r.is_first_chunk(),
                    r.is_last_chunk(),
                    true,
                    r.percentage_done(),
                    r.bytes_total().to_string(),
                    Some(r.bytes_total()),
                ),
                None => (true, true, false, 0, "0".to_owned(), None),
            };
            let key = StorageKey::derive(
                &kind.storage_key_tag(),
                filename,
                &scope,
                Some(&total_str),
                config,
            )?;
            Ok(DetectedHandler {
                kind: HandlerKind::ContentRange,
                save_mode: SaveMode::Sequential,
                is_first_chunk: is_first,
                is_last_chunk: is_last,
                is_chunked_upload: is_chunked,
                requires_final_chunk_on_last_chunk: true,
                percentage_done: pct,
                current_chunk: None,
                total_chunks: None,
                content_range: parsed,
                declared_total_size: declared_total,
                declared_chunk_size: parsed.map(|r| r.expected_chunk_len()),
                storage_key: Some(key),
            })
        }
        HandlerKind::ChunksInRequest => {
            let zero_based = parse_optional_u64(request.param(PLUPLOAD_CHUNK_KEY), 0)?;
            let current = zero_based
                .checked_add(1)
                .ok_or_else(|| ChunkUploadError::InvalidChunkParameters("chunk index overflow".to_owned()))?;
            let total = parse_optional_u64(request.param(PLUPLOAD_CHUNKS_KEY), 0)?;
            let total_str = total.to_string();
            let key = StorageKey::derive(
                &kind.storage_key_tag(),
                filename,
                &scope,
                Some(&total_str),
                config,
            )?;
            Ok(DetectedHandler {
                kind: HandlerKind::ChunksInRequest,
                save_mode: SaveMode::Sequential,
                is_first_chunk: current == 1,
                is_last_chunk: total > 0 && current == total,
                is_chunked_upload: total > 1,
                requires_final_chunk_on_last_chunk: true,
                percentage_done: ceil_percentage(current, total),
                current_chunk: Some(current),
                total_chunks: Some(total),
                content_range: None,
                declared_total_size: None,
                declared_chunk_size: None,
                storage_key: Some(key),
            })
        }
        HandlerKind::ChunksInRequestSimple => {
            let current = parse_optional_u64(request.param(SIMPLE_CHUNK_KEY), 0)?;
            let total = parse_optional_u64(request.param(SIMPLE_TOTAL_CHUNKS_KEY), 0)?;
            let total_str = total.to_string();
            let key = StorageKey::derive(
                &kind.storage_key_tag(),
                filename,
                &scope,
                Some(&total_str),
                config,
            )?;
            Ok(DetectedHandler {
                kind: HandlerKind::ChunksInRequestSimple,
                save_mode: SaveMode::Sequential,
                is_first_chunk: current == 1,
                is_last_chunk: total > 0 && current == total,
                is_chunked_upload: total > 1,
                requires_final_chunk_on_last_chunk: true,
                percentage_done: ceil_percentage(current, total),
                current_chunk: Some(current),
                total_chunks: Some(total),
                content_range: None,
                declared_total_size: None,
                declared_chunk_size: None,
                storage_key: Some(key),
            })
        }
        HandlerKind::DropZone => {
            let zero_based = parse_optional_u64(request.param(DROPZONE_CHUNK_INDEX_KEY), 0)?;
            let current = zero_based.checked_add(1).ok_or_else(|| {
                ChunkUploadError::InvalidChunkParameters("dzchunkindex overflow".to_owned())
            })?;
            let total = parse_optional_u64(request.param(DROPZONE_TOTAL_CHUNKS_KEY), 1)?;
            let uuid = request.param(DROPZONE_UUID_KEY);
            let declared_total = parse_declared_opt_u64(request.param(DROPZONE_TOTAL_FILE_SIZE_KEY))?;
            let declared_chunk = parse_declared_opt_u64(request.param(DROPZONE_CHUNK_SIZE_KEY))?;
            let key = StorageKey::derive(&kind.storage_key_tag(), filename, &scope, uuid, config)?;
            Ok(DetectedHandler {
                kind: HandlerKind::DropZone,
                save_mode: SaveMode::Parallel,
                is_first_chunk: current == 1,
                is_last_chunk: total > 0 && current == total,
                is_chunked_upload: total > 1,
                requires_final_chunk_on_last_chunk: false,
                percentage_done: 0,
                current_chunk: Some(current),
                total_chunks: Some(total),
                content_range: None,
                declared_total_size: declared_total,
                declared_chunk_size: declared_chunk,
                storage_key: Some(key),
            })
        }
        HandlerKind::ResumableJs => {
            let current = match request.param(RESUMABLE_CHUNK_NUMBER_KEY) {
                Some(val) => Some(parse_strict_u64(val, RESUMABLE_CHUNK_NUMBER_KEY)?),
                None => None,
            };
            let total = match request.param(RESUMABLE_TOTAL_CHUNKS_KEY) {
                Some(val) => Some(parse_strict_u64(val, RESUMABLE_TOTAL_CHUNKS_KEY)?),
                None => None,
            };
            let uuid = request.param(RESUMABLE_IDENTIFIER_KEY);
            let declared_total = parse_declared_opt_u64(request.param("resumableTotalSize"))?;
            let declared_chunk = parse_declared_opt_u64(request.param("resumableCurrentChunkSize"))?;
            let key = StorageKey::derive(&kind.storage_key_tag(), filename, &scope, uuid, config)?;
            let (is_first, is_last, is_chunked) = match (current, total) {
                (Some(c), Some(t)) => (c == 1, t > 0 && c == t, t > 1),
                _ => (false, false, false),
            };
            Ok(DetectedHandler {
                kind: HandlerKind::ResumableJs,
                save_mode: SaveMode::Parallel,
                is_first_chunk: is_first,
                is_last_chunk: is_last,
                is_chunked_upload: is_chunked,
                requires_final_chunk_on_last_chunk: true,
                percentage_done: 0,
                current_chunk: current,
                total_chunks: total,
                content_range: None,
                declared_total_size: declared_total,
                declared_chunk_size: declared_chunk,
                storage_key: Some(key),
            })
        }
        HandlerKind::FlowJs => {
            let current = match request.param(FLOW_CHUNK_NUMBER_KEY) {
                Some(val) => Some(parse_strict_u64(val, FLOW_CHUNK_NUMBER_KEY)?),
                None => None,
            };
            let total = match request.param(FLOW_TOTAL_CHUNKS_KEY) {
                Some(val) => Some(parse_strict_u64(val, FLOW_TOTAL_CHUNKS_KEY)?),
                None => None,
            };
            let uuid = request.param(FLOW_IDENTIFIER_KEY);
            let declared_total = parse_declared_opt_u64(request.param("flowTotalSize"))?;
            let declared_chunk = parse_declared_opt_u64(request.param("flowCurrentChunkSize"))?;
            let key = StorageKey::derive(&kind.storage_key_tag(), filename, &scope, uuid, config)?;
            let (is_first, is_last, is_chunked) = match (current, total) {
                (Some(c), Some(t)) => (c == 1, t > 0 && c == t, t > 1),
                _ => (false, false, false),
            };
            Ok(DetectedHandler {
                kind: HandlerKind::FlowJs,
                save_mode: SaveMode::Parallel,
                is_first_chunk: is_first,
                is_last_chunk: is_last,
                is_chunked_upload: is_chunked,
                requires_final_chunk_on_last_chunk: true,
                percentage_done: 0,
                current_chunk: current,
                total_chunks: total,
                content_range: None,
                declared_total_size: declared_total,
                declared_chunk_size: declared_chunk,
                storage_key: Some(key),
            })
        }
        HandlerKind::NgFileUpload => {
            if request.has_param(NG_CHUNK_NUMBER_KEY)
                && request.has_param(NG_TOTAL_SIZE_KEY)
                && request.has_param(NG_CHUNK_SIZE_KEY)
                && request.has_param(NG_CURRENT_CHUNK_SIZE_KEY)
            {
                let _ = ng_can_be_used(request)?;
            }
            let zero_based = parse_optional_u64(request.param(NG_CHUNK_NUMBER_KEY), 0)?;
            let current = zero_based.checked_add(1).ok_or_else(|| {
                ChunkUploadError::InvalidChunkParameters("_chunkNumber overflow".to_owned())
            })?;
            let total_size = parse_optional_u64(request.param(NG_TOTAL_SIZE_KEY), 0)?;
            let chunk_size = parse_optional_u64(request.param(NG_CHUNK_SIZE_KEY), 0)?;
            let current_chunk_size = parse_optional_u64(request.param(NG_CURRENT_CHUNK_SIZE_KEY), 0)?;

            let total_chunks = if chunk_size == 0 {
                0
            } else {
                total_size.div_ceil(chunk_size)
            };
            let total_str = total_chunks.to_string();
            let key = StorageKey::derive(
                &kind.storage_key_tag(),
                filename,
                &scope,
                Some(&total_str),
                config,
            )?;

            Ok(DetectedHandler {
                kind: HandlerKind::NgFileUpload,
                save_mode: SaveMode::Sequential,
                is_first_chunk: current == 1,
                is_last_chunk: total_chunks > 0 && current == total_chunks,
                is_chunked_upload: total_chunks > 1,
                requires_final_chunk_on_last_chunk: true,
                percentage_done: if total_chunks == 0 {
                    0
                } else {
                    ceil_percentage(current, total_chunks)
                },
                current_chunk: Some(current),
                total_chunks: Some(total_chunks),
                content_range: None,
                declared_total_size: if total_size > 0 { Some(total_size) } else { None },
                declared_chunk_size: if current_chunk_size > 0 {
                    Some(current_chunk_size)
                } else {
                    None
                },
                storage_key: Some(key),
            })
        }
        HandlerKind::Custom(name) => Err(ChunkUploadError::InvalidConfig(format!(
            "custom handler {name:?} must be constructed through HandlerFactory"
        ))),
    }
}

fn ng_can_be_used(request: &ChunkRequest) -> Result<bool, ChunkUploadError> {
    let (Some(chunk_num), Some(total_size), Some(chunk_size), Some(current_size)) = (
        request.param(NG_CHUNK_NUMBER_KEY),
        request.param(NG_TOTAL_SIZE_KEY),
        request.param(NG_CHUNK_SIZE_KEY),
        request.param(NG_CURRENT_CHUNK_SIZE_KEY),
    ) else {
        return Ok(false);
    };

    // Match PHP NgFileUploadHandler::checkChunkParams validation order:
    // 1. _chunkSize < _currentChunkSize -> ChunkInvalidValueException
    // 2. _chunkNumber < 0 -> ChunkInvalidValueException
    // 3. _totalSize < 0 -> ChunkInvalidValueException
    // 4. All four must be non-empty ASCII digits (ctype_digit)
    if let (Ok(cs), Ok(ccs)) = (
        chunk_size.trim().parse::<i128>(),
        current_size.trim().parse::<i128>(),
    ) && cs < ccs
    {
        return Err(ChunkUploadError::InvalidChunkParameters(
            "_currentChunkSize exceeds _chunkSize".to_owned(),
        ));
    }
    if let Ok(cn) = chunk_num.trim().parse::<i128>()
        && cn < 0
    {
        return Err(ChunkUploadError::InvalidChunkParameters(
            "_chunkNumber must not be negative".to_owned(),
        ));
    }
    if let Ok(ts) = total_size.trim().parse::<i128>()
        && ts < 0
    {
        return Err(ChunkUploadError::InvalidChunkParameters(
            "_totalSize must not be negative".to_owned(),
        ));
    }

    Ok(is_ascii_digits(chunk_num)
        && is_ascii_digits(total_size)
        && is_ascii_digits(chunk_size)
        && is_ascii_digits(current_size))
}

fn is_ascii_digits(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit())
}

fn parse_strict_u64(raw: &str, field: &str) -> Result<u64, ChunkUploadError> {
    let trimmed = raw.trim();
    if !is_ascii_digits(trimmed) {
        return Err(ChunkUploadError::InvalidChunkParameters(format!(
            "{field} must be a non-negative integer, got {raw:?}"
        )));
    }
    trimmed
        .parse::<u64>()
        .map_err(|_| ChunkUploadError::InvalidChunkParameters(format!("{field} integer overflow: {raw:?}")))
}

fn parse_optional_u64(raw: Option<&str>, default: u64) -> Result<u64, ChunkUploadError> {
    match raw {
        Some(v) if !v.trim().is_empty() => parse_strict_u64(v, "chunk parameter"),
        _ => Ok(default),
    }
}

fn parse_declared_opt_u64(raw: Option<&str>) -> Result<Option<u64>, ChunkUploadError> {
    match raw {
        Some(v) if !v.trim().is_empty() => Ok(Some(parse_strict_u64(v, "size parameter")?)),
        _ => Ok(None),
    }
}

/// Computes `ceil(numerator / denominator * 100)` clamped to `0..=100`, matching PHP's
/// `ContentRangeUploadHandler::getPercentageDone()` and `ChunksInRequestUploadHandler::getPercentageDone()`.
#[must_use]
pub fn ceil_percentage(numerator: u64, denominator: u64) -> u8 {
    if denominator == 0 || numerator == 0 {
        return 0;
    }
    // Use u128 integer ceiling division: ceil((numerator * 100) / denominator).
    let scaled = u128::from(numerator).saturating_mul(100);
    let pct = scaled.div_ceil(u128::from(denominator));
    u8::try_from(pct.min(100)).unwrap_or(100)
}

/// Computes `floor(numerator / denominator * 100)` clamped to `0..=100`, matching PHP's
/// `ParallelSave::chunkUploadPercentage()`.
#[must_use]
pub fn floor_percentage(numerator: u64, denominator: u64) -> u8 {
    if denominator == 0 || numerator == 0 {
        return 0;
    }
    let scaled = u128::from(numerator).saturating_mul(100);
    let pct = scaled / u128::from(denominator);
    u8::try_from(pct.min(100)).unwrap_or(100)
}

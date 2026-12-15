//! High-level `FileReceiver` coordinating handler detection and chunk saving.
//!
//! Ported from `pion/laravel-chunk-upload` v1.6.3 (MIT), `src/Receiver/FileReceiver.php`.

use crate::{
    ChunkRequest, ChunkUploadError, CoreConfig, DetectedHandler, HandlerFactory, HandlerKind,
    LocalChunkStorage, SaveResult, TestChunkStatus, UploadPayload, save_chunk_local,
};

/// Outcome of [`FileReceiver::receive`].
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum ReceiveOutcome {
    /// No file was uploaded in the request (`is_uploaded() == false`).
    ///
    /// PHP equivalent: `FileReceiver::receive()` returning `false`.
    Missing,
    /// A single file or chunk was received and processed.
    Saved(Box<SaveResult>),
}

impl ReceiveOutcome {
    /// Returns `Some(&SaveResult)` when a file or chunk was saved, or `None` when missing.
    #[must_use]
    pub fn as_saved(&self) -> Option<&SaveResult> {
        match self {
            Self::Missing => None,
            Self::Saved(res) => Some(res),
        }
    }

    /// Consumes the outcome, returning [`ChunkUploadError::MissingFile`] when no file was present.
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError::MissingFile`] if [`ReceiveOutcome::Missing`].
    pub fn into_saved(self) -> Result<SaveResult, ChunkUploadError> {
        match self {
            Self::Missing => Err(ChunkUploadError::MissingFile),
            Self::Saved(res) => Ok(*res),
        }
    }
}

/// Framework-free file upload receiver.
///
/// Mirrors PHP's `Pion\Laravel\ChunkUpload\Receiver\FileReceiver`: detects the upload handler
/// from the request, validates upload health and quotas, saves chunks to [`LocalChunkStorage`],
/// and merges them atomically when complete.
#[derive(Debug)]
pub struct FileReceiver<'a> {
    payload: Option<UploadPayload>,
    request: ChunkRequest,
    storage: &'a LocalChunkStorage,
    config: CoreConfig,
    handler: Option<DetectedHandler>,
}

impl<'a> FileReceiver<'a> {
    /// Creates a `FileReceiver` using auto-detection from `factory`.
    ///
    /// PHP equivalent: `new FileReceiver($file, $request, HandlerFactory::classFromRequest($request))`.
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError::UploadFailed`] when `payload` is marked invalid, or handler
    /// detection/parameter errors.
    pub fn new(
        payload: Option<UploadPayload>,
        request: ChunkRequest,
        storage: &'a LocalChunkStorage,
        config: CoreConfig,
        factory: &HandlerFactory,
    ) -> Result<Self, ChunkUploadError> {
        Self::with_fallback(payload, request, storage, config, factory, None)
    }

    /// Creates a `FileReceiver` with an explicit fallback [`HandlerKind`].
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError::UploadFailed`] when `payload` is marked invalid, or handler
    /// detection/parameter errors.
    pub fn with_fallback(
        payload: Option<UploadPayload>,
        request: ChunkRequest,
        storage: &'a LocalChunkStorage,
        config: CoreConfig,
        factory: &HandlerFactory,
        fallback: Option<HandlerKind>,
    ) -> Result<Self, ChunkUploadError> {
        let handler = if let Some(ref file) = payload {
            if !file.is_valid() {
                return Err(ChunkUploadError::UploadFailed(
                    file.error_message().unwrap_or("upload failed").to_owned(),
                ));
            }
            Some(factory.resolve(&request, file.client_original_name(), &config, fallback)?)
        } else {
            None
        };

        Ok(Self {
            payload,
            request,
            storage,
            config,
            handler,
        })
    }

    /// Creates a `FileReceiver` forcing a specific [`HandlerKind`] instead of auto-detecting.
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError::UploadFailed`] when `payload` is invalid, or handler build
    /// errors.
    pub fn with_handler(
        payload: Option<UploadPayload>,
        request: ChunkRequest,
        handler_kind: &HandlerKind,
        storage: &'a LocalChunkStorage,
        config: CoreConfig,
        factory: &HandlerFactory,
    ) -> Result<Self, ChunkUploadError> {
        let handler = if let Some(ref file) = payload {
            if !file.is_valid() {
                return Err(ChunkUploadError::UploadFailed(
                    file.error_message().unwrap_or("upload failed").to_owned(),
                ));
            }
            Some(factory.build(handler_kind, &request, file.client_original_name(), &config)?)
        } else {
            None
        };

        Ok(Self {
            payload,
            request,
            storage,
            config,
            handler,
        })
    }

    /// Returns `true` if the request included an uploaded file.
    ///
    /// PHP equivalent: `FileReceiver::isUploaded()`.
    #[must_use]
    pub const fn is_uploaded(&self) -> bool {
        self.payload.is_some()
    }

    /// Returns the detected handler metadata, if a file was uploaded.
    #[must_use]
    pub const fn handler(&self) -> Option<&DetectedHandler> {
        self.handler.as_ref()
    }

    /// Returns a reference to the underlying request.
    #[must_use]
    pub const fn request(&self) -> &ChunkRequest {
        &self.request
    }

    /// Handles the upload request, saving the single file or chunk and assembling on completion.
    ///
    /// PHP equivalent: `FileReceiver::receive()`.
    ///
    /// # Errors
    ///
    /// Returns quota, range, missing-chunk, unsafe-path, or storage errors.
    pub fn receive(self) -> Result<ReceiveOutcome, ChunkUploadError> {
        let (Some(payload), Some(handler)) = (self.payload, self.handler) else {
            return Ok(ReceiveOutcome::Missing);
        };

        let result = save_chunk_local(payload, handler, self.storage, &self.config)?;
        Ok(ReceiveOutcome::Saved(Box::new(result)))
    }

    /// Checks whether a specific parallel chunk already exists on disk for Resumable.js / Flow.js
    /// `GET` `testChunks` probes.
    ///
    /// # Errors
    ///
    /// Returns handler detection, parameter, or storage errors.
    pub fn test_chunk(
        request: &ChunkRequest,
        filename: &str,
        storage: &LocalChunkStorage,
        config: &CoreConfig,
        factory: &HandlerFactory,
    ) -> Result<(HandlerKind, TestChunkStatus), ChunkUploadError> {
        let detected = factory.resolve(request, filename, config, None)?;
        detected.validate_for_save(config)?;

        let kind = detected.kind().clone();
        let (Some(key), Some(index)) = (detected.storage_key(), detected.current_chunk()) else {
            return Ok((kind, TestChunkStatus::Missing));
        };

        let exists = storage.has_chunk_part(key, index)?;
        let status = if exists {
            TestChunkStatus::Exists
        } else {
            TestChunkStatus::Missing
        };
        Ok((kind, status))
    }
}

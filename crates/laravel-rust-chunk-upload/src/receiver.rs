//! High-level async [`LaravelFileReceiver`] for [`laravel::http::Request`] and
//! [`laravel::http::UploadedFile`].
//!
//! Ported from `pion/laravel-chunk-upload` v1.6.3 (MIT), `src/Receiver/FileReceiver.php`.

use laravel::http::{Json, Request, StatusCode, UploadedFile};
use laravel_rust_chunk_upload_core::{
    ChunkProgressResponse, ChunkRequest, ChunkUploadError, DetectedHandler, HandlerFactory, HandlerKind,
    TestChunkStatus, UploadPayload,
};

use crate::request_extract::{extract_request, uploaded_file_to_payload};
use crate::{DiskChunkStorage, DiskSaveResult};

/// Outcome of [`LaravelFileReceiver::receive`].
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum DiskReceiveOutcome {
    /// No file was present in the request (`is_uploaded() == false`).
    ///
    /// PHP equivalent: `FileReceiver::receive()` returning `false`.
    Missing,
    /// A file or chunk was received and processed onto the configured disk.
    Saved(Box<DiskSaveResult>),
}

impl DiskReceiveOutcome {
    /// Returns `Some(&DiskSaveResult)` when a file or chunk was saved.
    #[must_use]
    pub fn as_saved(&self) -> Option<&DiskSaveResult> {
        match self {
            Self::Missing => None,
            Self::Saved(res) => Some(res),
        }
    }

    /// Consumes the outcome, returning [`ChunkUploadError::MissingFile`] if no file was uploaded.
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError::MissingFile`] when [`DiskReceiveOutcome::Missing`].
    pub fn into_saved(self) -> Result<DiskSaveResult, ChunkUploadError> {
        match self {
            Self::Missing => Err(ChunkUploadError::MissingFile),
            Self::Saved(res) => Ok(*res),
        }
    }
}

/// Async Laravel file receiver that extracts uploaded files, headers, query/form params, IP, and
/// session ID from [`laravel::http::Request`] and stores chunks on [`DiskChunkStorage`].
///
/// PHP equivalent: `Pion\Laravel\ChunkUpload\Receiver\FileReceiver`.
#[derive(Debug)]
pub struct LaravelFileReceiver {
    payload: Option<UploadPayload>,
    request: ChunkRequest,
    storage: DiskChunkStorage,
    factory: HandlerFactory,
    handler: Option<DetectedHandler>,
    fallback: Option<HandlerKind>,
}

impl LaravelFileReceiver {
    /// Builds a receiver extracting the uploaded file at `field_name` from `request`.
    ///
    /// PHP equivalent: `new FileReceiver('file', $request, HandlerFactory::classFromRequest($request))`.
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError`] if request parsing, file inspection, or handler detection fails.
    pub async fn from_request(
        request: &Request,
        field_name: &str,
        storage: DiskChunkStorage,
        factory: HandlerFactory,
    ) -> Result<Self, ChunkUploadError> {
        let extracted = extract_request(request, storage.config().quotas.max_identifier_bytes).await?;
        let file = extracted
            .files
            .into_iter()
            .find(|(name, _)| name == field_name)
            .map(|(_, f)| f);
        Self::build_internal(file, extracted.chunk_request, storage, factory, None)
    }

    /// Builds a receiver using the first uploaded file found in `request`.
    ///
    /// PHP equivalent: `FileReceiver` container binding (`Arr::first($request->allFiles())`).
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError`] if request parsing, file inspection, or handler detection fails.
    pub async fn from_request_first_file(
        request: &Request,
        storage: DiskChunkStorage,
        factory: HandlerFactory,
    ) -> Result<Self, ChunkUploadError> {
        let extracted = extract_request(request, storage.config().quotas.max_identifier_bytes).await?;
        let file = extracted.files.into_iter().next().map(|(_, f)| f);
        Self::build_internal(file, extracted.chunk_request, storage, factory, None)
    }

    /// Builds a receiver from an already-validated [`UploadedFile`] and [`Request`].
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError`] if request parsing, file inspection, or handler detection fails.
    pub async fn from_uploaded_file(
        file: UploadedFile,
        request: &Request,
        storage: DiskChunkStorage,
        factory: HandlerFactory,
    ) -> Result<Self, ChunkUploadError> {
        let extracted = extract_request(request, storage.config().quotas.max_identifier_bytes).await?;
        Self::build_internal(Some(file), extracted.chunk_request, storage, factory, None)
    }

    fn build_internal(
        file: Option<UploadedFile>,
        chunk_request: ChunkRequest,
        storage: DiskChunkStorage,
        factory: HandlerFactory,
        fallback: Option<HandlerKind>,
    ) -> Result<Self, ChunkUploadError> {
        let payload = match file {
            Some(ref f) => Some(uploaded_file_to_payload(f)?),
            None => None,
        };
        let handler = match payload {
            Some(ref p) => Some(factory.resolve(
                &chunk_request,
                p.client_original_name(),
                storage.config(),
                fallback.clone(),
            )?),
            None => None,
        };
        Ok(Self {
            payload,
            request: chunk_request,
            storage,
            factory,
            handler,
            fallback,
        })
    }

    /// Applies an explicit caller-defined isolation scope (for example an authenticated user or
    /// tenant ID for stateless API endpoints) and recomputes the derived storage key.
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError`] if re-deriving the storage key fails.
    pub fn with_custom_scope(mut self, scope: impl Into<String>) -> Result<Self, ChunkUploadError> {
        self.request = self.request.with_custom_scope(scope);
        if let Some(ref p) = self.payload {
            self.handler = Some(self.factory.resolve(
                &self.request,
                p.client_original_name(),
                self.storage.config(),
                self.fallback.clone(),
            )?);
        }
        Ok(self)
    }

    /// Returns `true` if a file was uploaded in the request.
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

    /// Receives and saves the uploaded single file or chunk onto [`DiskChunkStorage`].
    ///
    /// PHP equivalent: `FileReceiver::receive()`.
    ///
    /// # Errors
    ///
    /// Returns quota, range, missing-chunk, already-completed, unsafe-path, or storage errors.
    pub async fn receive(self) -> Result<DiskReceiveOutcome, ChunkUploadError> {
        let (Some(payload), Some(handler)) = (self.payload, self.handler) else {
            return Ok(DiskReceiveOutcome::Missing);
        };
        let saved = self.storage.save_chunk(payload, handler).await?;
        Ok(DiskReceiveOutcome::Saved(Box::new(saved)))
    }

    /// Checks whether a parallel chunk already exists on disk for Resumable.js / Flow.js `GET`
    /// `testChunks` probes using the default session/browser scope.
    ///
    /// For endpoints that use [`with_custom_scope`](Self::with_custom_scope) on `POST`, call
    /// [`test_chunk_with_scope`](Self::test_chunk_with_scope) or
    /// [`test_chunk_from_request`](Self::test_chunk_from_request) with the exact same scope.
    ///
    /// # Errors
    ///
    /// Returns handler detection, parameter, or storage errors.
    pub async fn test_chunk(
        request: &Request,
        filename: &str,
        storage: &DiskChunkStorage,
        factory: &HandlerFactory,
    ) -> Result<(HandlerKind, TestChunkStatus), ChunkUploadError> {
        Self::test_chunk_with_scope(request, filename, None, storage, factory).await
    }

    /// Checks whether a parallel chunk already exists on disk for Resumable.js / Flow.js `GET`
    /// `testChunks` probes, applying the same optional `custom_scope` used on `POST`.
    ///
    /// # Errors
    ///
    /// Returns handler detection, parameter, or storage errors.
    pub async fn test_chunk_with_scope(
        request: &Request,
        filename: &str,
        custom_scope: Option<&str>,
        storage: &DiskChunkStorage,
        factory: &HandlerFactory,
    ) -> Result<(HandlerKind, TestChunkStatus), ChunkUploadError> {
        let extracted = extract_request(request, storage.config().quotas.max_identifier_bytes).await?;
        let chunk_request = match custom_scope {
            Some(scope) => extracted.chunk_request.with_custom_scope(scope),
            None => extracted.chunk_request,
        };
        Self::probe_chunk_request(&chunk_request, filename, storage, factory).await
    }

    /// Checks whether a parallel chunk already exists on disk for Resumable.js / Flow.js `GET`
    /// `testChunks` probes, automatically reading the percent-decoded `resumableFilename` or
    /// `flowFilename` query parameter and applying the optional `custom_scope`.
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError::InvalidChunkParameters`] if neither `resumableFilename` nor
    /// `flowFilename` is present, or handler/storage errors.
    pub async fn test_chunk_from_request(
        request: &Request,
        custom_scope: Option<&str>,
        storage: &DiskChunkStorage,
        factory: &HandlerFactory,
    ) -> Result<(HandlerKind, TestChunkStatus), ChunkUploadError> {
        let extracted = extract_request(request, storage.config().quotas.max_identifier_bytes).await?;
        let filename = extracted
            .chunk_request
            .param("resumableFilename")
            .or_else(|| extracted.chunk_request.param("flowFilename"))
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .ok_or_else(|| {
                ChunkUploadError::InvalidChunkParameters(
                    "missing resumableFilename or flowFilename parameter for chunk probe".to_owned(),
                )
            })?;
        let chunk_request = match custom_scope {
            Some(scope) => extracted.chunk_request.with_custom_scope(scope),
            None => extracted.chunk_request,
        };
        Self::probe_chunk_request(&chunk_request, &filename, storage, factory).await
    }

    async fn probe_chunk_request(
        chunk_request: &ChunkRequest,
        filename: &str,
        storage: &DiskChunkStorage,
        factory: &HandlerFactory,
    ) -> Result<(HandlerKind, TestChunkStatus), ChunkUploadError> {
        let detected = factory.resolve(chunk_request, filename, storage.config(), None)?;
        detected.validate_for_save(storage.config())?;

        let kind = detected.kind().clone();
        let (Some(key), Some(index)) = (detected.storage_key(), detected.current_chunk()) else {
            return Ok((kind, TestChunkStatus::Missing));
        };
        let exists = storage.has_chunk_part(key, index).await?;
        let status = if exists {
            TestChunkStatus::Exists
        } else {
            TestChunkStatus::Missing
        };
        Ok((kind, status))
    }
}

/// Builds a [`laravel::http::Json`] progress response (`{"done": <pct>, "status": true}`) for an
/// in-progress chunk upload.
pub fn progress_json_response(save: &DiskSaveResult) -> Json<ChunkProgressResponse> {
    Json(save.progress_response())
}

/// Converts a [`TestChunkStatus`] into a [`laravel::http::StatusCode`] (`200`, `204`, or `404`).
#[must_use]
pub fn test_chunk_status_code(kind: &HandlerKind, status: TestChunkStatus) -> StatusCode {
    StatusCode::from_u16(status.http_status_for(kind)).unwrap_or(StatusCode::NO_CONTENT)
}

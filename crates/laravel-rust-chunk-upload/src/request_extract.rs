//! Extracts [`ChunkRequest`] metadata and [`UploadedFile`]s from a [`laravel::http::Request`].

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use laravel::http::{Request, UploadedFile};
use laravel::validation::{Field, InputValue, Rule, RuleError, Validate, ValidatesRequest, ValidationRule};
use laravel_rust_chunk_upload_core::{
    ChunkRequest, ChunkUploadError, DROPZONE_BYTE_OFFSET_KEY, DROPZONE_CHUNK_INDEX_KEY,
    DROPZONE_CHUNK_SIZE_KEY, DROPZONE_TOTAL_CHUNKS_KEY, DROPZONE_TOTAL_FILE_SIZE_KEY, DROPZONE_UUID_KEY,
    FLOW_CHUNK_NUMBER_KEY, FLOW_IDENTIFIER_KEY, FLOW_TOTAL_CHUNKS_KEY, NG_CHUNK_NUMBER_KEY,
    NG_CHUNK_SIZE_KEY, NG_CURRENT_CHUNK_SIZE_KEY, NG_TOTAL_SIZE_KEY, PLUPLOAD_CHUNK_KEY, PLUPLOAD_CHUNKS_KEY,
    RESUMABLE_CHUNK_NUMBER_KEY, RESUMABLE_IDENTIFIER_KEY, RESUMABLE_TOTAL_CHUNKS_KEY, SIMPLE_CHUNK_KEY,
    SIMPLE_TOTAL_CHUNKS_KEY, UploadPayload, parse_query_pairs_bounded,
};

/// Maximum number of scalar request parameters captured from body/query metadata.
const MAX_CAPTURED_PARAMS: usize = 64;

/// Maximum byte length of any captured parameter name before skipping.
const MAX_CAPTURED_KEY_BYTES: usize = 128;

/// Maximum byte length of any single captured scalar parameter value before rejecting or skipping.
const MAX_CAPTURED_VALUE_BYTES: usize = 4096;

/// Known chunk-upload parameter keys (always captured with priority and validated for length).
const KNOWN_CHUNK_KEYS: &[&str] = &[
    PLUPLOAD_CHUNK_KEY,
    PLUPLOAD_CHUNKS_KEY,
    SIMPLE_CHUNK_KEY,
    SIMPLE_TOTAL_CHUNKS_KEY,
    DROPZONE_UUID_KEY,
    DROPZONE_CHUNK_INDEX_KEY,
    DROPZONE_TOTAL_FILE_SIZE_KEY,
    DROPZONE_CHUNK_SIZE_KEY,
    DROPZONE_TOTAL_CHUNKS_KEY,
    DROPZONE_BYTE_OFFSET_KEY,
    RESUMABLE_IDENTIFIER_KEY,
    RESUMABLE_CHUNK_NUMBER_KEY,
    RESUMABLE_TOTAL_CHUNKS_KEY,
    "resumableTotalSize",
    "resumableCurrentChunkSize",
    "resumableFilename",
    FLOW_IDENTIFIER_KEY,
    FLOW_CHUNK_NUMBER_KEY,
    FLOW_TOTAL_CHUNKS_KEY,
    "flowTotalSize",
    "flowCurrentChunkSize",
    "flowFilename",
    NG_CHUNK_NUMBER_KEY,
    NG_TOTAL_SIZE_KEY,
    NG_CHUNK_SIZE_KEY,
    NG_CURRENT_CHUNK_SIZE_KEY,
];

fn is_known_chunk_key(key: &str) -> bool {
    KNOWN_CHUNK_KEYS.contains(&key)
}

/// Snapshot of scalar parameters and uploaded files extracted from a [`laravel::http::Request`].
#[derive(Debug, Clone)]
pub(crate) struct ExtractedRequest {
    pub chunk_request: ChunkRequest,
    pub files: Vec<(String, UploadedFile)>,
}

/// Extracts bounded chunk headers, query/body parameters, IP, active session ID, and uploaded
/// files from `request`.
///
/// Propagates request/multipart extraction failures instead of falling back to partial metadata.
pub(crate) async fn extract_request(
    request: &Request,
    max_identifier_bytes: usize,
) -> Result<ExtractedRequest, ChunkUploadError> {
    let mut chunk_request = ChunkRequest::new().with_remote_addr(request.ip().to_string());

    let mut content_range_values = request.headers().get_all("content-range").iter();
    if let Some(first) = content_range_values.next() {
        if content_range_values.next().is_some() {
            return Err(ChunkUploadError::InvalidContentRange(
                "duplicate Content-Range header".to_owned(),
            ));
        }
        let header_str = first.to_str().map_err(|_| {
            ChunkUploadError::InvalidContentRange("Content-Range header is not valid UTF-8".to_owned())
        })?;
        chunk_request.insert_header("content-range", header_str);
    }
    if let Some(user_agent) = request.header("user-agent") {
        chunk_request.insert_header("user-agent", user_agent);
    }
    if let Ok(session) = request.session() {
        chunk_request = chunk_request.with_session_id(session.id());
    }

    let value_cap = max_identifier_bytes.max(MAX_CAPTURED_VALUE_BYTES);
    let mut captured_count = 0usize;

    // Parse query parameters from URI while enforcing key, value, and count bounds before
    // decoding or allocating unbounded pairs.
    if let Some(query) = request.uri().query() {
        for (k, v) in parse_query_pairs_bounded(
            query,
            MAX_CAPTURED_PARAMS,
            MAX_CAPTURED_KEY_BYTES,
            value_cap,
            is_known_chunk_key,
        ) {
            record_param(
                &mut chunk_request,
                k,
                v,
                &mut captured_count,
                max_identifier_bytes,
                value_cap,
            )?;
        }
    }

    // Capture bounded input tree (multipart fields, body params, and UploadedFile entries) through
    // a read-only validation probe whose rule always succeeds so any returned error reflects a
    // real request-parsing failure.
    let captured_params: Arc<Mutex<BTreeMap<String, String>>> = Arc::new(Mutex::new(BTreeMap::new()));
    let captured_files: Arc<Mutex<Vec<(String, UploadedFile)>>> = Arc::new(Mutex::new(Vec::new()));
    let capture_error: Arc<Mutex<Option<ChunkUploadError>>> = Arc::new(Mutex::new(None));

    let probe_rule = InputCaptureRule {
        params: Arc::clone(&captured_params),
        files: Arc::clone(&captured_files),
        error: Arc::clone(&capture_error),
        max_identifier_bytes,
        value_cap,
    };

    run_capture(request, probe_rule).await?;

    if let Some(err) = match capture_error.lock() {
        Ok(mut g) => g.take(),
        Err(p) => p.into_inner().take(),
    } {
        return Err(err);
    }

    let params = match captured_params.lock() {
        Ok(g) => g.clone(),
        Err(p) => p.into_inner().clone(),
    };
    for (k, v) in params {
        record_param(
            &mut chunk_request,
            k,
            v,
            &mut captured_count,
            max_identifier_bytes,
            value_cap,
        )?;
    }

    let files = match captured_files.lock() {
        Ok(list) => list.clone(),
        Err(poisoned) => poisoned.into_inner().clone(),
    };

    Ok(ExtractedRequest { chunk_request, files })
}

fn record_param(
    chunk_request: &mut ChunkRequest,
    key: String,
    value: String,
    captured_count: &mut usize,
    max_identifier_bytes: usize,
    value_cap: usize,
) -> Result<(), ChunkUploadError> {
    let known = is_known_chunk_key(&key);
    if is_identifier_key(&key) && value.len() > max_identifier_bytes {
        return Err(ChunkUploadError::IdentifierTooLong {
            actual: value.len(),
            max: max_identifier_bytes,
        });
    }
    if value.len() > value_cap {
        if known {
            return Err(ChunkUploadError::InvalidChunkParameters(format!(
                "parameter {key:?} exceeds maximum allowed length"
            )));
        }
        return Ok(());
    }
    if !known && *captured_count >= MAX_CAPTURED_PARAMS {
        return Ok(());
    }
    if !chunk_request.has_param(&key) {
        *captured_count += 1;
    }
    chunk_request.insert_param(key, value);
    Ok(())
}

fn is_identifier_key(key: &str) -> bool {
    matches!(
        key,
        DROPZONE_UUID_KEY | RESUMABLE_IDENTIFIER_KEY | FLOW_IDENTIFIER_KEY
    )
}

/// Converts a framework [`UploadedFile`] into a core [`UploadPayload`].
///
/// # Errors
///
/// Returns [`ChunkUploadError`] if the underlying temporary file is missing or unsafe.
pub(crate) fn uploaded_file_to_payload(file: &UploadedFile) -> Result<UploadPayload, ChunkUploadError> {
    let mut payload = UploadPayload::from_path(file.client_name(), file.path())?;
    if let Some(mime) = file.client_content_type().or_else(|| file.content_type()) {
        payload = payload.with_mime_type(mime);
    }
    Ok(payload)
}

#[derive(serde::Deserialize, Validate)]
struct EmptyCaptureForm {}

struct InputCaptureRule {
    params: Arc<Mutex<BTreeMap<String, String>>>,
    files: Arc<Mutex<Vec<(String, UploadedFile)>>>,
    error: Arc<Mutex<Option<ChunkUploadError>>>,
    max_identifier_bytes: usize,
    value_cap: usize,
}

impl ValidationRule for InputCaptureRule {
    fn implicit(&self) -> bool {
        true
    }

    async fn validate(&self, field: &Field<'_>) -> Result<(), RuleError> {
        let mut params = match self.params.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        let mut files = match self.files.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };

        for (key, value) in field.input {
            if key.len() > MAX_CAPTURED_KEY_BYTES {
                continue;
            }
            match value {
                InputValue::File(file) => {
                    files.push((key.clone(), file.clone()));
                }
                InputValue::String(s) => {
                    if is_identifier_key(key) && s.len() > self.max_identifier_bytes {
                        let mut err_slot = match self.error.lock() {
                            Ok(g) => g,
                            Err(p) => p.into_inner(),
                        };
                        *err_slot = Some(ChunkUploadError::IdentifierTooLong {
                            actual: s.len(),
                            max: self.max_identifier_bytes,
                        });
                        return Ok(());
                    }
                    if s.len() > self.value_cap {
                        if is_known_chunk_key(key) {
                            let mut err_slot = match self.error.lock() {
                                Ok(g) => g,
                                Err(p) => p.into_inner(),
                            };
                            *err_slot = Some(ChunkUploadError::InvalidChunkParameters(format!(
                                "parameter {key:?} exceeds maximum allowed length"
                            )));
                            return Ok(());
                        }
                        continue;
                    }
                    if is_known_chunk_key(key) || params.len() < MAX_CAPTURED_PARAMS {
                        params.insert(key.clone(), s.clone());
                    }
                }
                InputValue::Number(n) => {
                    if is_known_chunk_key(key) || params.len() < MAX_CAPTURED_PARAMS {
                        params.insert(key.clone(), n.as_str().to_owned());
                    }
                }
                InputValue::Bool(b) => {
                    if is_known_chunk_key(key) || params.len() < MAX_CAPTURED_PARAMS {
                        params.insert(key.clone(), if *b { "1".to_owned() } else { "0".to_owned() });
                    }
                }
                InputValue::Array(items) => {
                    for item in items {
                        if let InputValue::File(file) = item {
                            files.push((key.clone(), file.clone()));
                        }
                    }
                }
                InputValue::Null | InputValue::Object(_) => {}
            }
        }
        Ok(())
    }
}

tokio::task_local! {
    static ACTIVE_CAPTURE: std::sync::Mutex<Option<InputCaptureRule>>;
}

impl ValidatesRequest for EmptyCaptureForm {
    async fn authorize(_request: &Request) -> laravel::Result<bool> {
        Ok(true)
    }

    async fn rules(
        &self,
        _request: &Request,
        mut rules: laravel::validation::Rules,
    ) -> laravel::Result<laravel::validation::Rules> {
        let taken = ACTIVE_CAPTURE
            .try_with(|slot| {
                let mut guard = match slot.lock() {
                    Ok(g) => g,
                    Err(p) => p.into_inner(),
                };
                guard.take()
            })
            .ok()
            .flatten();
        if let Some(rule) = taken {
            rules = rules.field("__chunk_upload_capture", [Rule::custom(rule)]);
        }
        Ok(rules)
    }
}

async fn run_capture(request: &Request, rule: InputCaptureRule) -> Result<(), ChunkUploadError> {
    ACTIVE_CAPTURE
        .scope(std::sync::Mutex::new(Some(rule)), async {
            request.validate::<EmptyCaptureForm>().await
        })
        .await
        .map(|_| ())
        .map_err(|err| ChunkUploadError::UploadFailed(format!("failed to parse upload request: {err}")))
}

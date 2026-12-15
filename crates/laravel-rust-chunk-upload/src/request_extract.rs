//! Extracts [`ChunkRequest`] metadata and [`UploadedFile`]s from a [`laravel::http::Request`].

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use laravel::http::{Request, UploadedFile};
use laravel::validation::{Field, InputValue, Rule, RuleError, Validate, ValidatesRequest, ValidationRule};
use laravel_rust_chunk_upload_core::{ChunkRequest, ChunkUploadError, UploadPayload};

/// Snapshot of scalar parameters and uploaded files extracted from a [`laravel::http::Request`].
#[derive(Debug, Clone)]
pub(crate) struct ExtractedRequest {
    pub chunk_request: ChunkRequest,
    pub files: Vec<(String, UploadedFile)>,
}

/// Extracts all chunk headers, query/body parameters, IP, active session ID, and uploaded files
/// from `request`.
pub(crate) async fn extract_request(request: &Request) -> Result<ExtractedRequest, ChunkUploadError> {
    let mut chunk_request = ChunkRequest::new().with_remote_addr(request.ip().to_string());

    if let Some(content_range) = request.header("content-range") {
        chunk_request.insert_header("content-range", content_range);
    }
    if let Some(user_agent) = request.header("user-agent") {
        chunk_request.insert_header("user-agent", user_agent);
    }
    if let Ok(session) = request.session() {
        chunk_request = chunk_request.with_session_id(session.id());
    }

    // Parse query parameters from URI (for Resumable.js / Flow.js GET probes and query-string params).
    if let Some(query) = request.uri().query() {
        for (k, v) in parse_query_pairs(query) {
            chunk_request.insert_param(k, v);
        }
    }

    // Capture full input tree (multipart fields, body params, and UploadedFile entries) through a
    // read-only validation probe that always succeeds.
    let captured_params: Arc<Mutex<BTreeMap<String, String>>> = Arc::new(Mutex::new(BTreeMap::new()));
    let captured_files: Arc<Mutex<Vec<(String, UploadedFile)>>> = Arc::new(Mutex::new(Vec::new()));

    let probe_rule = InputCaptureRule {
        params: Arc::clone(&captured_params),
        files: Arc::clone(&captured_files),
    };

    // Execute the capture rule via `Request::validate` using a zero-field struct.
    // The capture rule attaches to a synthetic field path so `field.input` gives us the full
    // root `InputObject` containing both scalar fields and `InputValue::File` entries.
    let _ = run_capture(request, probe_rule).await;

    if let Ok(params) = captured_params.lock() {
        for (k, v) in params.iter() {
            chunk_request.insert_param(k.clone(), v.clone());
        }
    }

    let files = match captured_files.lock() {
        Ok(list) => list.clone(),
        Err(poisoned) => poisoned.into_inner().clone(),
    };

    Ok(ExtractedRequest { chunk_request, files })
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
            match value {
                InputValue::File(file) => {
                    files.push((key.clone(), file.clone()));
                }
                InputValue::String(s) => {
                    params.insert(key.clone(), s.clone());
                }
                InputValue::Number(n) => {
                    params.insert(key.clone(), n.as_str().to_owned());
                }
                InputValue::Bool(b) => {
                    params.insert(key.clone(), if *b { "1".to_owned() } else { "0".to_owned() });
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

async fn run_capture(request: &Request, rule: InputCaptureRule) {
    ACTIVE_CAPTURE
        .scope(std::sync::Mutex::new(Some(rule)), async {
            let _ = request.validate::<EmptyCaptureForm>().await;
        })
        .await;
}

fn parse_query_pairs(query: &str) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for pair in query.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (raw_k, raw_v) = match pair.split_once('=') {
            Some((k, v)) => (k, v),
            None => (pair, ""),
        };
        let k = percent_decode(raw_k);
        let v = percent_decode(raw_v);
        out.push((k, v));
    }
    out
}

fn percent_decode(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b'%' if i + 2 < bytes.len() => {
                if let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2])) {
                    out.push((hi << 4) | lo);
                    i += 3;
                } else {
                    out.push(b'%');
                    i += 1;
                }
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

const fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

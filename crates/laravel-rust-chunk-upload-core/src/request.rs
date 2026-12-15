//! Framework-free request and upload payload types.

use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::Read;
use std::path::{Path, PathBuf};

use crate::ChunkUploadError;

/// Framework-free representation of incoming HTTP headers, form/query parameters, and client
/// context needed for chunk handler detection and storage scoping.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ChunkRequest {
    headers: BTreeMap<String, String>,
    params: BTreeMap<String, String>,
    remote_addr: Option<String>,
    session_id: Option<String>,
    custom_scope: Option<String>,
}

impl ChunkRequest {
    /// Creates an empty request.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds or replaces an HTTP header (stored case-insensitively in ASCII lowercase).
    #[must_use]
    pub fn with_header(mut self, name: impl AsRef<str>, value: impl Into<String>) -> Self {
        self.headers
            .insert(name.as_ref().to_ascii_lowercase(), value.into());
        self
    }

    /// Inserts an HTTP header in place.
    pub fn insert_header(&mut self, name: impl AsRef<str>, value: impl Into<String>) {
        self.headers
            .insert(name.as_ref().to_ascii_lowercase(), value.into());
    }

    /// Adds or replaces a form or query parameter.
    #[must_use]
    pub fn with_param(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.params.insert(name.into(), value.into());
        self
    }

    /// Inserts a form or query parameter in place.
    pub fn insert_param(&mut self, name: impl Into<String>, value: impl Into<String>) {
        self.params.insert(name.into(), value.into());
    }

    /// Sets the client's remote IP address string (used when browser scoping is active).
    #[must_use]
    pub fn with_remote_addr(mut self, addr: impl Into<String>) -> Self {
        self.remote_addr = Some(addr.into());
        self
    }

    /// Sets the active session identifier (used when session scoping is active).
    #[must_use]
    pub fn with_session_id(mut self, session_id: impl Into<String>) -> Self {
        self.session_id = Some(session_id.into());
        self
    }

    /// Sets an explicit caller-defined isolation scope (for example an authenticated user or
    /// tenant ID for stateless API endpoints).
    #[must_use]
    pub fn with_custom_scope(mut self, scope: impl Into<String>) -> Self {
        self.custom_scope = Some(scope.into());
        self
    }

    /// Returns a header value by case-insensitive name.
    #[must_use]
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(&name.to_ascii_lowercase()).map(String::as_str)
    }

    /// Returns whether a parameter key is present in the request.
    #[must_use]
    pub fn has_param(&self, name: &str) -> bool {
        self.params.contains_key(name)
    }

    /// Returns a parameter value by exact key name.
    #[must_use]
    pub fn param(&self, name: &str) -> Option<&str> {
        self.params.get(name).map(String::as_str)
    }

    /// Returns the client remote address, if provided.
    #[must_use]
    pub fn remote_addr(&self) -> Option<&str> {
        self.remote_addr.as_deref()
    }

    /// Returns the active session ID, if provided.
    #[must_use]
    pub fn session_id(&self) -> Option<&str> {
        self.session_id.as_deref()
    }

    /// Returns the custom isolation scope, if provided.
    #[must_use]
    pub fn custom_scope(&self) -> Option<&str> {
        self.custom_scope.as_deref()
    }

    /// Iterates over all headers `(lowercase_name, value)`.
    pub fn headers(&self) -> impl Iterator<Item = (&str, &str)> {
        self.headers.iter().map(|(k, v)| (k.as_str(), v.as_str()))
    }

    /// Iterates over all parameters `(name, value)`.
    pub fn params(&self) -> impl Iterator<Item = (&str, &str)> {
        self.params.iter().map(|(k, v)| (k.as_str(), v.as_str()))
    }
}

/// Backing data source for an [`UploadPayload`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum UploadSource {
    /// Chunk bytes live on disk at the given temporary path.
    FilePath(PathBuf),
    /// Chunk bytes live in memory.
    Bytes(Vec<u8>),
}

/// Framework-free representation of a single uploaded file or chunk payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UploadPayload {
    client_original_name: String,
    client_mime_type: Option<String>,
    size: u64,
    source: UploadSource,
    valid: bool,
    error_message: Option<String>,
}

impl UploadPayload {
    /// Creates an upload payload backed by in-memory bytes.
    #[must_use]
    pub fn from_bytes(client_original_name: impl Into<String>, bytes: impl Into<Vec<u8>>) -> Self {
        let data = bytes.into();
        let size = u64::try_from(data.len()).unwrap_or(u64::MAX);
        Self {
            client_original_name: client_original_name.into(),
            client_mime_type: None,
            size,
            source: UploadSource::Bytes(data),
            valid: true,
            error_message: None,
        }
    }

    /// Creates an upload payload backed by a regular file on disk.
    ///
    /// Rejects symbolic links and non-regular files.
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError::UnsafePath`] if `path` is a symbolic link or not a regular
    /// file, or [`ChunkUploadError::Storage`] if metadata cannot be read.
    pub fn from_path(
        client_original_name: impl Into<String>,
        path: impl Into<PathBuf>,
    ) -> Result<Self, ChunkUploadError> {
        let path = path.into();
        let meta = fs::symlink_metadata(&path)
            .map_err(|err| ChunkUploadError::Storage(format!("failed to inspect uploaded file: {err}")))?;
        if meta.file_type().is_symlink() {
            return Err(ChunkUploadError::UnsafePath(
                "uploaded source file must not be a symbolic link".to_owned(),
            ));
        }
        if !meta.file_type().is_file() {
            return Err(ChunkUploadError::UnsafePath(
                "uploaded source path must be a regular file".to_owned(),
            ));
        }

        Ok(Self {
            client_original_name: client_original_name.into(),
            client_mime_type: None,
            size: meta.len(),
            source: UploadSource::FilePath(path),
            valid: true,
            error_message: None,
        })
    }

    /// Creates an upload payload marked invalid with an upload error message (matching PHP
    /// `$file->isValid() === false`).
    #[must_use]
    pub fn invalid(client_original_name: impl Into<String>, error_message: impl Into<String>) -> Self {
        Self {
            client_original_name: client_original_name.into(),
            client_mime_type: None,
            size: 0,
            source: UploadSource::Bytes(Vec::new()),
            valid: false,
            error_message: Some(error_message.into()),
        }
    }

    /// Attaches the client-reported MIME type metadata.
    #[must_use]
    pub fn with_mime_type(mut self, mime: impl Into<String>) -> Self {
        self.client_mime_type = Some(mime.into());
        self
    }

    /// Returns the raw client-provided original filename (untrusted metadata).
    ///
    /// Never join this directly onto a filesystem path; use [`safe_client_name`](Self::safe_client_name)
    /// for display or generate a random name when storing the completed upload.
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

    /// Returns the size of this chunk payload in bytes.
    #[must_use]
    pub const fn size(&self) -> u64 {
        self.size
    }

    /// Returns whether the underlying upload succeeded.
    #[must_use]
    pub const fn is_valid(&self) -> bool {
        self.valid
    }

    /// Returns the upload error message if [`is_valid`](Self::is_valid) is `false`.
    #[must_use]
    pub fn error_message(&self) -> Option<&str> {
        self.error_message.as_deref()
    }

    /// Returns the underlying data source.
    #[must_use]
    pub const fn source(&self) -> &UploadSource {
        &self.source
    }

    /// Returns the source file path if backed by a file on disk.
    #[must_use]
    pub fn path(&self) -> Option<&Path> {
        match &self.source {
            UploadSource::FilePath(p) => Some(p.as_path()),
            UploadSource::Bytes(_) => None,
        }
    }

    /// Streams the payload bytes into `writer`, refusing to copy more than `max_bytes`.
    ///
    /// Returns the exact number of bytes copied.
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError::ChunkTooLarge`] if the source yields more than `max_bytes`,
    /// [`ChunkUploadError::UnsafePath`] if a file source became a symlink, or
    /// [`ChunkUploadError::Storage`] on I/O failure.
    pub fn copy_bounded_to<W: std::io::Write>(
        &self,
        writer: &mut W,
        max_bytes: u64,
    ) -> Result<u64, ChunkUploadError> {
        if self.size > max_bytes {
            return Err(ChunkUploadError::ChunkTooLarge {
                actual: self.size,
                max: max_bytes,
            });
        }

        match &self.source {
            UploadSource::Bytes(bytes) => {
                let len = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
                if len > max_bytes {
                    return Err(ChunkUploadError::ChunkTooLarge {
                        actual: len,
                        max: max_bytes,
                    });
                }
                writer.write_all(bytes).map_err(|err| {
                    ChunkUploadError::Storage(format!("failed to write chunk bytes: {err}"))
                })?;
                Ok(len)
            }
            UploadSource::FilePath(path) => {
                let mut file = open_regular_file_nofollow(path)?;
                let mut buf = [0u8; 64 * 1024];
                let mut copied: u64 = 0;

                loop {
                    let read = file.read(&mut buf).map_err(|err| {
                        ChunkUploadError::Storage(format!("failed to read chunk input: {err}"))
                    })?;
                    if read == 0 {
                        break;
                    }
                    let next = copied.saturating_add(u64::try_from(read).unwrap_or(u64::MAX));
                    if next > max_bytes {
                        return Err(ChunkUploadError::ChunkTooLarge {
                            actual: next,
                            max: max_bytes,
                        });
                    }
                    writer.write_all(&buf[..read]).map_err(|err| {
                        ChunkUploadError::Storage(format!("failed to write chunk output: {err}"))
                    })?;
                    copied = next;
                }

                Ok(copied)
            }
        }
    }
}

/// Produces a display-safe basename from an untrusted client filename.
///
/// Strips directory components, control/format characters, and leading dots so the result is
/// never empty, `.` or `..`.
#[must_use]
pub fn sanitize_display_name(raw: &str) -> String {
    let base = raw.rsplit(['/', '\\']).next().unwrap_or("");
    let cleaned: String = base
        .chars()
        .filter(|c| !c.is_control() && !is_unicode_format(*c) && *c != '/' && *c != '\\')
        .collect();
    let trimmed = cleaned.trim().trim_start_matches('.');
    if trimmed.is_empty() || trimmed == "." || trimmed == ".." {
        "upload".to_owned()
    } else {
        trimmed.chars().take(200).collect()
    }
}

const fn is_unicode_format(c: char) -> bool {
    matches!(
        c,
        '\u{00AD}'
            | '\u{061C}'
            | '\u{180E}'
            | '\u{200B}'..='\u{200F}'
            | '\u{202A}'..='\u{202E}'
            | '\u{2060}'..='\u{206F}'
            | '\u{FEFF}'
    )
}

/// Parses an `application/x-www-form-urlencoded` query string into decoded `(key, value)` pairs.
///
/// Treats `+` as a space and decodes valid `%XX` escapes lossily into UTF-8.
#[must_use]
pub fn parse_query_pairs(query: &str) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for pair in query.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (raw_k, raw_v) = match pair.split_once('=') {
            Some((k, v)) => (k, v),
            None => (pair, ""),
        };
        out.push((percent_decode(raw_k), percent_decode(raw_v)));
    }
    out
}

/// Parses an `application/x-www-form-urlencoded` query string while enforcing key-length,
/// value-length, and pair-count bounds BEFORE decoding and allocating.
///
/// Pairs whose key matches `is_priority_key` are still checked against `max_key_bytes` and
/// decoded up to `max_value_bytes + 1` bytes so callers can reject oversized known parameters
/// without allocating unbounded memory for arbitrary query data.
#[must_use]
pub fn parse_query_pairs_bounded<F>(
    query: &str,
    max_pairs: usize,
    max_key_bytes: usize,
    max_value_bytes: usize,
    mut is_priority_key: F,
) -> Vec<(String, String)>
where
    F: FnMut(&str) -> bool,
{
    let mut out = Vec::with_capacity(max_pairs.min(64));
    for pair in query.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (raw_k, raw_v) = match pair.split_once('=') {
            Some((k, v)) => (k, v),
            None => (pair, ""),
        };
        // Each decoded byte takes at most 3 raw bytes (`%XX`), so skip grossly oversized keys
        // before decoding.
        if raw_k.len() > max_key_bytes.saturating_mul(3) {
            continue;
        }
        let k = percent_decode_bounded(raw_k, max_key_bytes.saturating_add(1));
        if k.len() > max_key_bytes {
            continue;
        }
        let priority = is_priority_key(&k);
        if !priority && out.len() >= max_pairs {
            continue;
        }
        if !priority && raw_v.len() > max_value_bytes.saturating_mul(3) {
            continue;
        }
        let v = percent_decode_bounded(raw_v, max_value_bytes.saturating_add(1));
        if !priority && v.len() > max_value_bytes {
            continue;
        }
        out.push((k, v));
    }
    out
}

fn percent_decode(raw: &str) -> String {
    percent_decode_bounded(raw, usize::MAX)
}

fn percent_decode_bounded(raw: &str, max_decoded_bytes: usize) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len().min(max_decoded_bytes));
    let mut i = 0;
    while i < bytes.len() && out.len() < max_decoded_bytes {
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

pub(crate) fn open_regular_file_nofollow(path: &Path) -> Result<fs::File, ChunkUploadError> {
    let meta = fs::symlink_metadata(path)
        .map_err(|err| ChunkUploadError::Storage(format!("failed to inspect chunk input: {err}")))?;
    if meta.file_type().is_symlink() || !meta.file_type().is_file() {
        return Err(ChunkUploadError::UnsafePath(
            "chunk input path must be a regular file".to_owned(),
        ));
    }

    let mut opts = OpenOptions::new();
    opts.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.custom_flags(libc::O_NOFOLLOW);
    }
    let file = opts.open(path).map_err(|err| {
        #[cfg(unix)]
        if err.raw_os_error() == Some(libc::ELOOP) {
            return ChunkUploadError::UnsafePath("chunk input path is a symbolic link".to_owned());
        }
        ChunkUploadError::Storage(format!("failed to open chunk input stream: {err}"))
    })?;

    let fd_meta = file
        .metadata()
        .map_err(|err| ChunkUploadError::Storage(format!("failed to inspect opened chunk input: {err}")))?;
    if !fd_meta.file_type().is_file() {
        return Err(ChunkUploadError::UnsafePath(
            "chunk input path must be a regular file".to_owned(),
        ));
    }
    Ok(file)
}

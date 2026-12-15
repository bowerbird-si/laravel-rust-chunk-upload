//! Configuration and quota settings for chunked uploads.
//!
//! Ported from `pion/laravel-chunk-upload` v1.6.3 (MIT), `config/chunk-upload.php`,
//! `src/Config/AbstractConfig.php`, and `src/Config/FileConfig.php`.

use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::ChunkUploadError;

/// Default chunks subdirectory relative to the configured disk root.
///
/// PHP equivalent: `config('chunk-upload.storage.chunks')`.
pub const DEFAULT_STORAGE_CHUNKS: &str = "chunks";

/// Default storage disk name.
///
/// PHP equivalent: `config('chunk-upload.storage.disk')`.
pub const DEFAULT_STORAGE_DISK: &str = "local";

/// Default relative timestamp expression for stale chunk cleanup.
///
/// PHP equivalent: `config('chunk-upload.clear.timestamp')`.
pub const DEFAULT_CLEAR_TIMESTAMP: &str = "-3 HOURS";

/// Default whether the scheduled `uploads:clear` task is enabled.
///
/// PHP equivalent: `config('chunk-upload.clear.schedule.enabled')`.
pub const DEFAULT_CLEAR_SCHEDULE_ENABLED: bool = true;

/// Default cron expression for `uploads:clear`.
///
/// PHP equivalent: `config('chunk-upload.clear.schedule.cron')`.
pub const DEFAULT_CLEAR_SCHEDULE_CRON: &str = "25 * * * *";

/// Default whether the session ID scopes chunk storage keys.
///
/// PHP equivalent: `config('chunk-upload.chunk.name.use.session')`.
pub const DEFAULT_USE_SESSION_FOR_NAME: bool = true;

/// Default whether browser IP + `User-Agent` scopes chunk storage keys.
///
/// PHP equivalent: `config('chunk-upload.chunk.name.use.browser')`.
pub const DEFAULT_USE_BROWSER_FOR_NAME: bool = false;

/// Default whether debug/info tracing for parallel uploads is enabled.
///
/// PHP equivalent: `config('chunk-upload.logging.enabled')` / `CHUNK_UPLOAD_LOGGING_ENABLED`.
pub const DEFAULT_LOGGING_ENABLED: bool = false;

/// Default maximum total assembled upload size (512 MiB).
pub const DEFAULT_MAX_TOTAL_SIZE: u64 = 512 * 1024 * 1024;

/// Default maximum single chunk size (16 MiB).
pub const DEFAULT_MAX_CHUNK_SIZE: u64 = 16 * 1024 * 1024;

/// Default maximum number of chunks per upload.
pub const DEFAULT_MAX_CHUNK_COUNT: u64 = 10_000;

/// Default maximum byte length of a client-supplied upload identifier.
pub const DEFAULT_MAX_IDENTIFIER_BYTES: usize = 256;

/// Default maximum wait duration when a final parallel chunk arrives ahead of sibling chunks.
///
/// Matches PHP `ParallelSave::pollForAllChunks()` (500 ms).
pub const DEFAULT_PARALLEL_MERGE_WAIT: Duration = Duration::from_millis(500);

/// Default polling interval during parallel merge wait.
pub const DEFAULT_PARALLEL_POLL_INTERVAL: Duration = Duration::from_millis(50);

/// Security quotas enforced before chunk bytes are written or merged.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct UploadQuotas {
    /// Maximum total assembled upload size in bytes.
    pub max_total_size: u64,
    /// Maximum size of a single uploaded chunk in bytes.
    pub max_chunk_size: u64,
    /// Maximum number of chunks permitted for one upload.
    pub max_chunk_count: u64,
    /// Maximum byte length of client-supplied upload identifiers (`dzuuid`, `flowIdentifier`,
    /// `resumableIdentifier`).
    pub max_identifier_bytes: usize,
}

impl Default for UploadQuotas {
    fn default() -> Self {
        Self {
            max_total_size: DEFAULT_MAX_TOTAL_SIZE,
            max_chunk_size: DEFAULT_MAX_CHUNK_SIZE,
            max_chunk_count: DEFAULT_MAX_CHUNK_COUNT,
            max_identifier_bytes: DEFAULT_MAX_IDENTIFIER_BYTES,
        }
    }
}

impl UploadQuotas {
    /// Creates quotas with the default limits.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            max_total_size: DEFAULT_MAX_TOTAL_SIZE,
            max_chunk_size: DEFAULT_MAX_CHUNK_SIZE,
            max_chunk_count: DEFAULT_MAX_CHUNK_COUNT,
            max_identifier_bytes: DEFAULT_MAX_IDENTIFIER_BYTES,
        }
    }

    /// Sets `max_total_size`.
    #[must_use]
    pub const fn with_max_total_size(mut self, bytes: u64) -> Self {
        self.max_total_size = bytes;
        self
    }

    /// Sets `max_chunk_size`.
    #[must_use]
    pub const fn with_max_chunk_size(mut self, bytes: u64) -> Self {
        self.max_chunk_size = bytes;
        self
    }

    /// Sets `max_chunk_count`.
    #[must_use]
    pub const fn with_max_chunk_count(mut self, count: u64) -> Self {
        self.max_chunk_count = count;
        self
    }

    /// Sets `max_identifier_bytes`.
    #[must_use]
    pub const fn with_max_identifier_bytes(mut self, bytes: usize) -> Self {
        self.max_identifier_bytes = bytes;
        self
    }

    /// Validates that all quota values are strictly positive and consistent.
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError::InvalidConfig`] if any quota is zero or if
    /// `max_chunk_size > max_total_size`.
    pub fn validate(&self) -> Result<(), ChunkUploadError> {
        if self.max_total_size == 0 {
            return Err(ChunkUploadError::InvalidConfig(
                "max_total_size must be greater than zero".to_owned(),
            ));
        }
        if self.max_chunk_size == 0 {
            return Err(ChunkUploadError::InvalidConfig(
                "max_chunk_size must be greater than zero".to_owned(),
            ));
        }
        if self.max_chunk_count == 0 {
            return Err(ChunkUploadError::InvalidConfig(
                "max_chunk_count must be greater than zero".to_owned(),
            ));
        }
        if self.max_identifier_bytes == 0 {
            return Err(ChunkUploadError::InvalidConfig(
                "max_identifier_bytes must be greater than zero".to_owned(),
            ));
        }
        if self.max_chunk_size > self.max_total_size {
            return Err(ChunkUploadError::InvalidConfig(
                "max_chunk_size must not exceed max_total_size".to_owned(),
            ));
        }
        Ok(())
    }
}

/// Framework-free configuration for chunk storage, naming scope, cleanup, and quotas.
///
/// PHP equivalent: `Pion\Laravel\ChunkUpload\Config\AbstractConfig` / `config/chunk-upload.php`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct CoreConfig {
    /// Relative directory under the storage disk where chunks live (`storage.chunks`).
    pub storage_chunks: String,
    /// Storage disk name (`storage.disk`).
    pub storage_disk: String,
    /// Relative age threshold for `uploads:clear` (`clear.timestamp`, default `"-3 HOURS"`).
    pub clear_timestamp: String,
    /// Whether scheduled stale chunk cleanup is enabled (`clear.schedule.enabled`).
    pub clear_schedule_enabled: bool,
    /// Cron expression for scheduled cleanup (`clear.schedule.cron`, default `"25 * * * *"`).
    pub clear_schedule_cron: String,
    /// Whether to include the session ID in chunk key derivation (`chunk.name.use.session`).
    pub use_session_for_name: bool,
    /// Whether to include client IP and `User-Agent` in chunk key derivation (`chunk.name.use.browser`).
    pub use_browser_for_name: bool,
    /// Whether to emit tracing debug/info events for parallel chunk operations (`logging.enabled`).
    pub logging_enabled: bool,
    /// Upload size, chunk size, chunk count, and identifier quotas.
    pub quotas: UploadQuotas,
    /// Maximum wait time when the final parallel chunk arrives before other chunks finish writing.
    pub parallel_merge_wait: Duration,
    /// Poll interval while waiting for sibling parallel chunks.
    pub parallel_poll_interval: Duration,
}

impl Default for CoreConfig {
    fn default() -> Self {
        Self {
            storage_chunks: DEFAULT_STORAGE_CHUNKS.to_owned(),
            storage_disk: DEFAULT_STORAGE_DISK.to_owned(),
            clear_timestamp: DEFAULT_CLEAR_TIMESTAMP.to_owned(),
            clear_schedule_enabled: DEFAULT_CLEAR_SCHEDULE_ENABLED,
            clear_schedule_cron: DEFAULT_CLEAR_SCHEDULE_CRON.to_owned(),
            use_session_for_name: DEFAULT_USE_SESSION_FOR_NAME,
            use_browser_for_name: DEFAULT_USE_BROWSER_FOR_NAME,
            logging_enabled: DEFAULT_LOGGING_ENABLED,
            quotas: UploadQuotas::default(),
            parallel_merge_wait: DEFAULT_PARALLEL_MERGE_WAIT,
            parallel_poll_interval: DEFAULT_PARALLEL_POLL_INTERVAL,
        }
    }
}

impl CoreConfig {
    /// Creates a `CoreConfig` with PHP `config/chunk-upload.php` defaults.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the relative chunks directory (`storage.chunks`).
    #[must_use]
    pub fn with_storage_chunks(mut self, dir: impl Into<String>) -> Self {
        self.storage_chunks = dir.into();
        self
    }

    /// Sets the storage disk name (`storage.disk`).
    #[must_use]
    pub fn with_storage_disk(mut self, disk: impl Into<String>) -> Self {
        self.storage_disk = disk.into();
        self
    }

    /// Sets the stale chunk cutoff expression (`clear.timestamp`).
    #[must_use]
    pub fn with_clear_timestamp(mut self, expr: impl Into<String>) -> Self {
        self.clear_timestamp = expr.into();
        self
    }

    /// Sets whether chunk names scope by session ID (`chunk.name.use.session`).
    #[must_use]
    pub const fn with_use_session_for_name(mut self, enabled: bool) -> Self {
        self.use_session_for_name = enabled;
        self
    }

    /// Sets whether chunk names scope by IP + `User-Agent` (`chunk.name.use.browser`).
    #[must_use]
    pub const fn with_use_browser_for_name(mut self, enabled: bool) -> Self {
        self.use_browser_for_name = enabled;
        self
    }

    /// Sets whether parallel upload tracing logs are enabled (`logging.enabled`).
    #[must_use]
    pub const fn with_logging_enabled(mut self, enabled: bool) -> Self {
        self.logging_enabled = enabled;
        self
    }

    /// Sets the upload quotas.
    #[must_use]
    pub const fn with_quotas(mut self, quotas: UploadQuotas) -> Self {
        self.quotas = quotas;
        self
    }

    /// Sets the maximum parallel merge wait duration.
    #[must_use]
    pub const fn with_parallel_merge_wait(mut self, wait: Duration) -> Self {
        self.parallel_merge_wait = wait;
        self
    }

    /// Validates every setting in the configuration.
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError::InvalidConfig`] when `storage_chunks`, `storage_disk`,
    /// `clear_timestamp`, `clear_schedule_cron`, or `quotas` are invalid.
    pub fn validate(&self) -> Result<(), ChunkUploadError> {
        validate_chunks_directory(&self.storage_chunks)?;
        if self.storage_disk.trim().is_empty() {
            return Err(ChunkUploadError::InvalidConfig(
                "storage_disk must not be empty".to_owned(),
            ));
        }
        parse_clear_timestamp(&self.clear_timestamp)?;
        if self.clear_schedule_enabled && self.clear_schedule_cron.split_whitespace().count() != 5 {
            return Err(ChunkUploadError::InvalidConfig(
                "clear_schedule_cron must be a 5-field cron expression".to_owned(),
            ));
        }
        self.quotas.validate()?;
        Ok(())
    }

    /// Returns the validated, normalized chunks directory path (without leading or trailing `/`).
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError::InvalidConfig`] if `storage_chunks` is unsafe or empty.
    pub fn normalized_chunks_directory(&self) -> Result<String, ChunkUploadError> {
        validate_chunks_directory(&self.storage_chunks)
    }

    /// Parses `clear_timestamp` into the age duration before `now` at which chunks expire.
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError::InvalidConfig`] if `clear_timestamp` cannot be parsed.
    pub fn clear_age(&self) -> Result<Duration, ChunkUploadError> {
        parse_clear_timestamp(&self.clear_timestamp)
    }
}

/// Validates and normalizes a configured chunks directory path.
///
/// Rejects empty paths, leading `/`, backslashes, NUL or control characters, Windows drive
/// prefixes (`C:`), and `.` or `..` segments.
///
/// # Errors
///
/// Returns [`ChunkUploadError::InvalidConfig`] if the directory path is unsafe.
pub fn validate_chunks_directory(dir: &str) -> Result<String, ChunkUploadError> {
    if dir.is_empty() {
        return Err(ChunkUploadError::InvalidConfig(
            "storage_chunks must not be empty".to_owned(),
        ));
    }
    if dir.starts_with('/') {
        return Err(ChunkUploadError::InvalidConfig(
            "storage_chunks must be a relative path, not absolute".to_owned(),
        ));
    }
    if dir.contains('\\') {
        return Err(ChunkUploadError::InvalidConfig(
            "storage_chunks must not contain backslashes".to_owned(),
        ));
    }
    if dir.bytes().any(|b| b == 0 || b < 0x20 || b == 0x7f) {
        return Err(ChunkUploadError::InvalidConfig(
            "storage_chunks must not contain NUL or control characters".to_owned(),
        ));
    }

    let trimmed = dir.trim_end_matches('/');
    if trimmed.is_empty() {
        return Err(ChunkUploadError::InvalidConfig(
            "storage_chunks must not be empty".to_owned(),
        ));
    }

    let mut segments = Vec::new();
    for seg in trimmed.split('/') {
        if seg.is_empty() || seg == "." || seg == ".." {
            return Err(ChunkUploadError::InvalidConfig(format!(
                "storage_chunks contains unsafe segment {seg:?}"
            )));
        }
        if seg.contains(':') {
            return Err(ChunkUploadError::InvalidConfig(format!(
                "storage_chunks segment {seg:?} must not contain ':'"
            )));
        }
        segments.push(seg);
    }

    Ok(segments.join("/"))
}

/// Parses a PHP-style relative clear timestamp expression such as `"-3 HOURS"`, `"-30 minutes"`,
/// `"-1 day"`, or `"-45 seconds"` into a positive [`Duration`] representing how old a `.part`
/// file must be to be cleared.
///
/// Only past-directed offsets (`-<N> <unit>` or `<N> <unit> ago`) are accepted; future offsets
/// (such as `"+1 minute"`) are rejected so misconfiguration cannot delete active uploads.
///
/// # Errors
///
/// Returns [`ChunkUploadError::InvalidConfig`] if the expression is malformed, non-past, zero, or
/// overflows `u64` seconds.
pub fn parse_clear_timestamp(expr: &str) -> Result<Duration, ChunkUploadError> {
    let trimmed = expr.trim();
    if trimmed.is_empty() {
        return Err(ChunkUploadError::InvalidConfig(
            "clear.timestamp must not be empty".to_owned(),
        ));
    }

    let tokens: Vec<&str> = trimmed.split_whitespace().collect();
    let (amount_str, unit_str) = match tokens.as_slice() {
        [num, unit] => {
            let Some(rest) = num.strip_prefix('-') else {
                return Err(ChunkUploadError::InvalidConfig(format!(
                    "clear.timestamp must be a past offset like '-3 HOURS', got {expr:?}"
                )));
            };
            (rest, *unit)
        }
        ["-", num, unit] => (*num, *unit),
        [num, unit, ago] if ago.eq_ignore_ascii_case("ago") => {
            if num.starts_with('-') || num.starts_with('+') {
                return Err(ChunkUploadError::InvalidConfig(format!(
                    "clear.timestamp {expr:?} has invalid sign with 'ago'"
                )));
            }
            (*num, *unit)
        }
        _ => {
            return Err(ChunkUploadError::InvalidConfig(format!(
                "unsupported clear.timestamp expression {expr:?}"
            )));
        }
    };

    if amount_str.is_empty() || !amount_str.bytes().all(|b| b.is_ascii_digit()) {
        return Err(ChunkUploadError::InvalidConfig(format!(
            "clear.timestamp amount must be a positive integer, got {expr:?}"
        )));
    }

    let amount: u64 = amount_str.parse().map_err(|_| {
        ChunkUploadError::InvalidConfig(format!("clear.timestamp amount overflow in {expr:?}"))
    })?;
    if amount == 0 {
        return Err(ChunkUploadError::InvalidConfig(
            "clear.timestamp offset must be greater than zero".to_owned(),
        ));
    }

    let unit_lower = unit_str.to_ascii_lowercase();
    let unit_seconds: u64 = match unit_lower.as_str() {
        "s" | "sec" | "secs" | "second" | "seconds" => 1,
        "m" | "min" | "mins" | "minute" | "minutes" => 60,
        "h" | "hr" | "hrs" | "hour" | "hours" => 3_600,
        "d" | "day" | "days" => 86_400,
        "w" | "week" | "weeks" => 604_800,
        _ => {
            return Err(ChunkUploadError::InvalidConfig(format!(
                "unsupported clear.timestamp unit {unit_str:?}"
            )));
        }
    };

    let total_secs = amount.checked_mul(unit_seconds).ok_or_else(|| {
        ChunkUploadError::InvalidConfig(format!("clear.timestamp duration overflow in {expr:?}"))
    })?;

    Ok(Duration::from_secs(total_secs))
}

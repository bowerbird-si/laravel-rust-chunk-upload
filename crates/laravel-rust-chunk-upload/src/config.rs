//! The `chunk_upload` configuration section. PHP: `config/chunk-upload.php`.

use std::time::Duration;

use laravel::config::{Env, Section};
use laravel_rust_chunk_upload_core::{
    ChunkUploadError, CoreConfig, DEFAULT_CLEAR_SCHEDULE_CRON, DEFAULT_CLEAR_SCHEDULE_ENABLED,
    DEFAULT_CLEAR_TIMESTAMP, DEFAULT_LOGGING_ENABLED, DEFAULT_MAX_CHUNK_COUNT, DEFAULT_MAX_CHUNK_SIZE,
    DEFAULT_MAX_IDENTIFIER_BYTES, DEFAULT_MAX_SINGLE_FILE_SIZE, DEFAULT_MAX_TOTAL_SIZE,
    DEFAULT_PARALLEL_MERGE_WAIT, DEFAULT_STORAGE_CHUNKS, DEFAULT_STORAGE_DISK, DEFAULT_USE_BROWSER_FOR_NAME,
    DEFAULT_USE_SESSION_FOR_NAME, HandlerFactory, HandlerKind, UploadQuotas,
};

/// Parses a boolean environment variable using PHP `FILTER_VALIDATE_BOOLEAN` semantics.
#[must_use]
pub fn parse_bool_flag(raw: &str) -> Option<bool> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "on" | "yes" => Some(true),
        "0" | "false" | "off" | "no" | "" => Some(false),
        _ => None,
    }
}

fn read_bool_env(env: &Env, name: &str) -> Option<bool> {
    let raw: String = env.get(name)?;
    parse_bool_flag(&raw)
}

fn read_clear_schedule_enabled(env: &Env) -> Option<bool> {
    read_bool_env(env, "CHUNK_UPLOAD_CLEAR_SCHEDULE_ENABLED")
}

fn read_use_session(env: &Env) -> Option<bool> {
    read_bool_env(env, "CHUNK_UPLOAD_USE_SESSION")
}

fn read_use_browser(env: &Env) -> Option<bool> {
    read_bool_env(env, "CHUNK_UPLOAD_USE_BROWSER")
}

fn read_logging_enabled(env: &Env) -> Option<bool> {
    read_bool_env(env, "CHUNK_UPLOAD_LOGGING_ENABLED")
}

fn read_csv_list(env: &Env, name: &str) -> Option<Vec<String>> {
    let raw: String = env.get(name)?;
    let list: Vec<String> = raw
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .collect();
    Some(list)
}

fn read_handlers_custom(env: &Env) -> Option<Vec<String>> {
    read_csv_list(env, "CHUNK_UPLOAD_HANDLERS_CUSTOM")
}

fn read_handlers_override(env: &Env) -> Option<Vec<String>> {
    read_csv_list(env, "CHUNK_UPLOAD_HANDLERS_OVERRIDE")
}

/// Application settings for chunked uploads, read from `CHUNK_UPLOAD_*` environment variables.
///
/// Mirrors PHP's `config/chunk-upload.php` (`storage.chunks`, `storage.disk`, `clear.timestamp`,
/// `clear.schedule.enabled`, `clear.schedule.cron`, `chunk.name.use.session`,
/// `chunk.name.use.browser`, `logging.enabled`, `handlers.custom`, `handlers.override`) plus
/// explicit security quotas (`max_total_size`, `max_chunk_size`, `max_chunk_count`,
/// `max_identifier_bytes`).
///
/// ```
/// use laravel::Application;
/// use laravel_rust_chunk_upload::ChunkUploadConfig;
///
/// let _builder = Application::configure().with_config(|config, _env| {
///     config.section_mut::<ChunkUploadConfig>().storage_chunks = "uploads/chunks".to_owned();
/// });
/// ```
#[derive(Debug, Clone, Section)]
#[non_exhaustive]
pub struct ChunkUploadConfig {
    /// Relative folder name inside the configured storage disk (`CHUNK_UPLOAD_STORAGE_CHUNKS`).
    ///
    /// PHP equivalent: `config('chunk-upload.storage.chunks')` (default `'chunks'`).
    #[env("CHUNK_UPLOAD_STORAGE_CHUNKS", default = DEFAULT_STORAGE_CHUNKS.to_owned())]
    pub storage_chunks: String,

    /// Storage disk name from `config.filesystems` (`CHUNK_UPLOAD_STORAGE_DISK`).
    ///
    /// PHP equivalent: `config('chunk-upload.storage.disk')` (default `'local'`).
    #[env("CHUNK_UPLOAD_STORAGE_DISK", default = DEFAULT_STORAGE_DISK.to_owned())]
    pub storage_disk: String,

    /// Relative age threshold for `uploads:clear` (`CHUNK_UPLOAD_CLEAR_TIMESTAMP`).
    ///
    /// PHP equivalent: `config('chunk-upload.clear.timestamp')` (default `'-3 HOURS'`).
    #[env("CHUNK_UPLOAD_CLEAR_TIMESTAMP", default = DEFAULT_CLEAR_TIMESTAMP.to_owned())]
    pub clear_timestamp: String,

    /// Whether the scheduler runs `uploads:clear` (`CHUNK_UPLOAD_CLEAR_SCHEDULE_ENABLED`).
    ///
    /// PHP equivalent: `config('chunk-upload.clear.schedule.enabled')` (default `true`).
    #[env(with = read_clear_schedule_enabled, default = DEFAULT_CLEAR_SCHEDULE_ENABLED)]
    pub clear_schedule_enabled: bool,

    /// Cron schedule for `uploads:clear` (`CHUNK_UPLOAD_CLEAR_SCHEDULE_CRON`).
    ///
    /// PHP equivalent: `config('chunk-upload.clear.schedule.cron')` (default `'25 * * * *'`).
    #[env("CHUNK_UPLOAD_CLEAR_SCHEDULE_CRON", default = DEFAULT_CLEAR_SCHEDULE_CRON.to_owned())]
    pub clear_schedule_cron: String,

    /// Scope chunk storage keys by active session ID (`CHUNK_UPLOAD_USE_SESSION`).
    ///
    /// PHP equivalent: `config('chunk-upload.chunk.name.use.session')` (default `true`).
    #[env(with = read_use_session, default = DEFAULT_USE_SESSION_FOR_NAME)]
    pub use_session_for_name: bool,

    /// Scope chunk storage keys by client IP and `User-Agent` (`CHUNK_UPLOAD_USE_BROWSER`).
    ///
    /// PHP equivalent: `config('chunk-upload.chunk.name.use.browser')` (default `false`).
    #[env(with = read_use_browser, default = DEFAULT_USE_BROWSER_FOR_NAME)]
    pub use_browser_for_name: bool,

    /// Enable parallel chunk/merge debug tracing (`CHUNK_UPLOAD_LOGGING_ENABLED`).
    ///
    /// PHP equivalent: `config('chunk-upload.logging.enabled')` (default `false`).
    #[env(with = read_logging_enabled, default = DEFAULT_LOGGING_ENABLED)]
    pub logging_enabled: bool,

    /// Additional built-in handler names appended to the default detection order
    /// (`CHUNK_UPLOAD_HANDLERS_CUSTOM`, comma-separated).
    ///
    /// PHP equivalent: `config('chunk-upload.handlers.custom')` (default `[]`).
    #[env(with = read_handlers_custom, default = Vec::new())]
    pub handlers_custom: Vec<String>,

    /// Explicit override list replacing the default handler detection order
    /// (`CHUNK_UPLOAD_HANDLERS_OVERRIDE`, comma-separated).
    ///
    /// PHP equivalent: `config('chunk-upload.handlers.override')` (default `[]`).
    #[env(with = read_handlers_override, default = Vec::new())]
    pub handlers_override: Vec<String>,

    /// Maximum total assembled upload size in bytes (`CHUNK_UPLOAD_MAX_TOTAL_SIZE`, default 512 MiB).
    #[env("CHUNK_UPLOAD_MAX_TOTAL_SIZE", default = DEFAULT_MAX_TOTAL_SIZE)]
    pub max_total_size: u64,

    /// Maximum single chunk size in bytes (`CHUNK_UPLOAD_MAX_CHUNK_SIZE`, default 16 MiB).
    #[env("CHUNK_UPLOAD_MAX_CHUNK_SIZE", default = DEFAULT_MAX_CHUNK_SIZE)]
    pub max_chunk_size: u64,

    /// Maximum single non-chunked upload size in bytes (`CHUNK_UPLOAD_MAX_SINGLE_FILE_SIZE`, default 16 MiB).
    #[env("CHUNK_UPLOAD_MAX_SINGLE_FILE_SIZE", default = DEFAULT_MAX_SINGLE_FILE_SIZE)]
    pub max_single_file_size: u64,

    /// Maximum number of chunks per upload (`CHUNK_UPLOAD_MAX_CHUNK_COUNT`, default 10,000).
    #[env("CHUNK_UPLOAD_MAX_CHUNK_COUNT", default = DEFAULT_MAX_CHUNK_COUNT)]
    pub max_chunk_count: u64,

    /// Maximum byte length of client upload identifiers (`CHUNK_UPLOAD_MAX_IDENTIFIER_BYTES`, default 256).
    #[env("CHUNK_UPLOAD_MAX_IDENTIFIER_BYTES", default = DEFAULT_MAX_IDENTIFIER_BYTES)]
    pub max_identifier_bytes: usize,

    /// Maximum wait in milliseconds for sibling parallel chunks when the final chunk arrives first
    /// (`CHUNK_UPLOAD_PARALLEL_MERGE_WAIT_MS`, default 500).
    #[env(
        "CHUNK_UPLOAD_PARALLEL_MERGE_WAIT_MS",
        default = u64::try_from(DEFAULT_PARALLEL_MERGE_WAIT.as_millis()).unwrap_or(500)
    )]
    pub parallel_merge_wait_ms: u64,
}

impl ChunkUploadConfig {
    /// Converts this Laravel config section into a framework-free [`CoreConfig`].
    #[must_use]
    pub fn to_core_config(&self) -> CoreConfig {
        let quotas = UploadQuotas::new()
            .with_max_total_size(self.max_total_size)
            .with_max_chunk_size(self.max_chunk_size)
            .with_max_single_file_size(self.max_single_file_size.min(self.max_total_size))
            .with_max_chunk_count(self.max_chunk_count)
            .with_max_identifier_bytes(self.max_identifier_bytes);

        let mut core = CoreConfig::new()
            .with_storage_chunks(self.storage_chunks.clone())
            .with_storage_disk(self.storage_disk.clone())
            .with_clear_timestamp(self.clear_timestamp.clone())
            .with_use_session_for_name(self.use_session_for_name)
            .with_use_browser_for_name(self.use_browser_for_name)
            .with_logging_enabled(self.logging_enabled)
            .with_quotas(quotas)
            .with_parallel_merge_wait(Duration::from_millis(self.parallel_merge_wait_ms));
        core.clear_schedule_enabled = self.clear_schedule_enabled;
        core.clear_schedule_cron = self.clear_schedule_cron.clone();
        core
    }

    /// Builds a [`HandlerFactory`] applying `handlers_override` or `handlers_custom`.
    ///
    /// PHP equivalent: `ChunkUploadServiceProvider::registerHandlers()`.
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError::InvalidConfig`] if a configured handler name is unknown.
    pub fn build_handler_factory(&self) -> Result<HandlerFactory, ChunkUploadError> {
        let mut factory = HandlerFactory::default();

        if !self.handlers_override.is_empty() {
            let mut override_kinds = Vec::with_capacity(self.handlers_override.len());
            for name in &self.handlers_override {
                let kind = HandlerKind::parse_builtin(name).ok_or_else(|| {
                    ChunkUploadError::InvalidConfig(format!("unknown handler in handlers_override: {name:?}"))
                })?;
                override_kinds.push(kind);
            }
            factory.set_handlers(override_kinds);
            return Ok(factory);
        }

        for name in &self.handlers_custom {
            let kind = HandlerKind::parse_builtin(name).ok_or_else(|| {
                ChunkUploadError::InvalidConfig(format!("unknown handler in handlers_custom: {name:?}"))
            })?;
            factory.register_builtin(kind);
        }

        Ok(factory)
    }

    /// Validates all settings, quotas, and handler names.
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError::InvalidConfig`] when any setting is invalid.
    pub fn validate(&self) -> Result<(), ChunkUploadError> {
        self.to_core_config().validate()?;
        let _ = self.build_handler_factory()?;
        Ok(())
    }
}

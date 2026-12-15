//! Safe SHA-256 storage key and shard path derivation.
//!
//! Replaces direct client-string path interpolation from `pion/laravel-chunk-upload` v1.6.3
//! (`AbstractHandler::createChunkFileName` and `ChunkStorage::directorySegmentsForFile`) with a
//! deterministic lowercase SHA-256 hex digest so untrusted client identifiers, filenames, and
//! session values can never inject separators, `..` segments, NUL bytes, or control characters
//! into storage paths.

use std::fmt;

use sha2::{Digest, Sha256};

use crate::{ChunkRequest, ChunkUploadError, CoreConfig};

/// Extension used for chunk and merged part files.
///
/// PHP equivalent: `ChunkStorage::CHUNK_EXTENSION`.
pub const CHUNK_EXTENSION: &str = "part";

/// Length of the first shard directory segment (4 hex characters = 65,536 buckets).
///
/// PHP equivalent: `ChunkStorage::UPLOAD_SHARD_LENGTH`.
pub const UPLOAD_SHARD_LENGTH: usize = 4;

/// Maximum length of each intermediate directory segment.
///
/// PHP equivalent: `ChunkStorage::UPLOAD_SEGMENT_LENGTH`.
pub const UPLOAD_SEGMENT_LENGTH: usize = 32;

/// Isolation scope included in chunk storage key derivation.
///
/// Mirrors PHP's `chunk.name.use.session` and `chunk.name.use.browser` configuration, plus an
/// optional explicit application scope for stateless API endpoints.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum NamingScope {
    /// No per-client scope (only handler ID, client filename, and upload identifier).
    None,
    /// Scoped to the active session identifier.
    Session(String),
    /// Scoped to client IP address and `User-Agent` header.
    Browser {
        /// Client remote IP string.
        ip: String,
        /// `User-Agent` header (defaults to `"no-browser"` as in PHP).
        user_agent: String,
    },
    /// Scoped to an explicit caller-supplied principal or tenant identifier.
    Custom(String),
}

impl NamingScope {
    /// Resolves the active naming scope from [`CoreConfig`] and [`ChunkRequest`].
    ///
    /// Matches PHP `AbstractHandler::createChunkFileName()`:
    /// - If the request carries a `custom_scope`, uses [`NamingScope::Custom`].
    /// - If `use_session_for_name` is true and a session ID is present, uses [`NamingScope::Session`].
    /// - If `use_session_for_name` is true but no session ID is present, falls back to
    ///   [`NamingScope::Browser`] (with `User-Agent` defaulting to `"no-browser"`).
    /// - Otherwise, if `use_browser_for_name` is true, uses [`NamingScope::Browser`].
    /// - Otherwise, uses [`NamingScope::None`].
    #[must_use]
    pub fn resolve(config: &CoreConfig, request: &ChunkRequest) -> Self {
        if let Some(scope) = request.custom_scope() {
            return Self::Custom(scope.to_owned());
        }

        let mut use_session = config.use_session_for_name;
        let mut use_browser = config.use_browser_for_name;

        if use_session && request.session_id().is_none() {
            use_session = false;
            use_browser = true;
        }

        if use_session && let Some(session_id) = request.session_id() {
            return Self::Session(session_id.to_owned());
        }

        if use_browser {
            return Self::Browser {
                ip: request.remote_addr().unwrap_or("").to_owned(),
                user_agent: request.header("user-agent").unwrap_or("no-browser").to_owned(),
            };
        }

        Self::None
    }
}

/// Deterministic, path-safe 64-character lowercase SHA-256 hex storage key for one upload.
///
/// Every byte of [`as_hex`](Self::as_hex) is guaranteed to be in `b'0'..=b'9' | b'a'..=b'f'`,
/// making path traversal, separator injection, `..` segments, NUL bytes, and platform-specific
/// filename collisions impossible by construction.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct StorageKey {
    hex: String,
}

impl StorageKey {
    /// Derives a deterministic storage key from the upload's identity components.
    ///
    /// Uses length-prefixed domain-separated SHA-256 so distinct tuples cannot collide across
    /// field boundaries.
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError::IdentifierTooLong`] if `additional_id` exceeds
    /// `config.quotas.max_identifier_bytes`.
    pub fn derive(
        handler_id: &str,
        client_original_name: &str,
        scope: &NamingScope,
        additional_id: Option<&str>,
        config: &CoreConfig,
    ) -> Result<Self, ChunkUploadError> {
        if let Some(id) = additional_id
            && id.len() > config.quotas.max_identifier_bytes
        {
            return Err(ChunkUploadError::IdentifierTooLong {
                actual: id.len(),
                max: config.quotas.max_identifier_bytes,
            });
        }

        let mut hasher = Sha256::new();
        hasher.update(b"laravel-rust-chunk-upload:v1\0");
        write_field(&mut hasher, b"handler", handler_id.as_bytes());
        write_field(&mut hasher, b"filename", client_original_name.as_bytes());

        match scope {
            NamingScope::None => write_field(&mut hasher, b"scope", b"none"),
            NamingScope::Session(id) => {
                write_field(&mut hasher, b"scope", b"session");
                write_field(&mut hasher, b"session", id.as_bytes());
            }
            NamingScope::Browser { ip, user_agent } => {
                write_field(&mut hasher, b"scope", b"browser");
                write_field(&mut hasher, b"ip", ip.as_bytes());
                write_field(&mut hasher, b"ua", user_agent.as_bytes());
            }
            NamingScope::Custom(custom) => {
                write_field(&mut hasher, b"scope", b"custom");
                write_field(&mut hasher, b"custom", custom.as_bytes());
            }
        }

        match additional_id {
            Some(id) => {
                write_field(&mut hasher, b"has_id", b"1");
                write_field(&mut hasher, b"id", id.as_bytes());
            }
            None => write_field(&mut hasher, b"has_id", b"0"),
        }

        let digest = hasher.finalize();
        Ok(Self {
            hex: encode_lower_hex(&digest),
        })
    }

    /// Returns the 64-character lowercase hexadecimal digest.
    #[must_use]
    pub fn as_hex(&self) -> &str {
        &self.hex
    }

    /// Returns the 3 sharded path segments: `(&hex[0..4], &hex[4..36], &hex[36..64])`.
    #[must_use]
    pub fn shard_segments(&self) -> (&str, &str, &str) {
        (
            &self.hex[0..UPLOAD_SHARD_LENGTH],
            &self.hex[UPLOAD_SHARD_LENGTH..UPLOAD_SHARD_LENGTH + UPLOAD_SEGMENT_LENGTH],
            &self.hex[UPLOAD_SHARD_LENGTH + UPLOAD_SEGMENT_LENGTH..],
        )
    }

    /// Returns the relative directory storing chunk parts for this upload:
    /// `<chunks_root>/<hex[0..4]>/<hex[4..36]>/<hex[36..64]>`.
    ///
    /// PHP equivalent: `ChunkStorage::directoryForFile()`.
    #[must_use]
    pub fn upload_dir(&self, chunks_root: &str) -> String {
        let (s1, s2, s3) = self.shard_segments();
        format!("{chunks_root}/{s1}/{s2}/{s3}")
    }

    /// Returns the parent directory of the merged file:
    /// `<chunks_root>/<hex[0..4]>/<hex[4..36]>`.
    #[must_use]
    pub fn merged_parent_dir(&self, chunks_root: &str) -> String {
        let (s1, s2, _) = self.shard_segments();
        format!("{chunks_root}/{s1}/{s2}")
    }

    /// Returns the relative path for an individual parallel chunk part (`<upload_dir>/<index>.part`).
    ///
    /// # Errors
    ///
    /// Returns [`ChunkUploadError::InvalidChunkParameters`] if `chunk_index == 0`.
    pub fn part_path(&self, chunks_root: &str, chunk_index: u64) -> Result<String, ChunkUploadError> {
        if chunk_index == 0 {
            return Err(ChunkUploadError::InvalidChunkParameters(
                "chunk index must be at least 1".to_owned(),
            ));
        }
        Ok(format!(
            "{}/{chunk_index}.{CHUNK_EXTENSION}",
            self.upload_dir(chunks_root)
        ))
    }

    /// Returns the relative path for a sequential in-progress upload file:
    /// `<upload_dir>/sequential.part`.
    #[must_use]
    pub fn sequential_staging_path(&self, chunks_root: &str) -> String {
        format!("{}/sequential.{CHUNK_EXTENSION}", self.upload_dir(chunks_root))
    }

    /// Returns the relative path of the final merged upload file:
    /// `<chunks_root>/<hex[0..4]>/<hex[4..36]>/<hex[36..64]>.part`.
    ///
    /// PHP equivalent: `ChunkStorage::mergedFilePathForFile()`.
    #[must_use]
    pub fn merged_file_path(&self, chunks_root: &str) -> String {
        let (s1, s2, s3) = self.shard_segments();
        format!("{chunks_root}/{s1}/{s2}/{s3}.{CHUNK_EXTENSION}")
    }

    /// Returns the relative path of the advisory lock file for this upload:
    /// `<chunks_root>/<hex[0..4]>/<hex[4..36]>/<hex[36..64]>.lock`.
    #[must_use]
    pub fn lock_file_path(&self, chunks_root: &str) -> String {
        let (s1, s2, s3) = self.shard_segments();
        format!("{chunks_root}/{s1}/{s2}/{s3}.lock")
    }

    /// Returns a relative sibling temporary path for atomic merge writes:
    /// `<chunks_root>/<hex[0..4]>/<hex[4..36]>/<hex[36..64]>.<nonce>.tmp`.
    #[must_use]
    pub fn merge_temp_path(&self, chunks_root: &str, nonce: u64) -> String {
        let (s1, s2, s3) = self.shard_segments();
        format!("{chunks_root}/{s1}/{s2}/{s3}.{nonce:016x}.tmp")
    }

    /// Returns a relative temporary path inside the upload directory for atomic part writes:
    /// `<upload_dir>/<chunk_index>.<nonce>.tmp`.
    #[must_use]
    pub fn part_temp_path(&self, chunks_root: &str, chunk_index: u64, nonce: u64) -> String {
        format!("{}/{chunk_index}.{nonce:016x}.tmp", self.upload_dir(chunks_root))
    }
}

impl fmt::Display for StorageKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.hex)
    }
}

fn write_field(hasher: &mut Sha256, tag: &[u8], value: &[u8]) {
    let tag_len = u64::try_from(tag.len()).unwrap_or(u64::MAX).to_le_bytes();
    let val_len = u64::try_from(value.len()).unwrap_or(u64::MAX).to_le_bytes();
    hasher.update(tag_len);
    hasher.update(tag);
    hasher.update(val_len);
    hasher.update(value);
}

fn encode_lower_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

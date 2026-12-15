//! Standard JSON and HTTP status response payloads expected by frontend chunk upload libraries.
//!
//! Covers Dropzone, Resumable.js, Flow.js (`ng-flow`), Plupload, Blueimp jQuery-File-Upload,
//! simple-uploader, and ng-file-upload response contracts.

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::HandlerKind;

/// In-progress chunk response payload (`{"done": <percentage>, "status": true}`).
///
/// Matches the controller JSON response documented by `pion/laravel-chunk-upload` for Dropzone,
/// Resumable.js, Flow.js, Plupload, simple-uploader, and ng-file-upload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChunkProgressResponse {
    /// Percentage completed (`0..=100`).
    pub done: u8,
    /// Status flag (`true` for an accepted chunk).
    pub status: bool,
}

impl ChunkProgressResponse {
    /// Creates an in-progress response with `status = true`.
    #[must_use]
    pub const fn new(done: u8) -> Self {
        Self { done, status: true }
    }

    /// Serializes to `serde_json::Value` (`{"done": <done>, "status": true}`).
    #[must_use]
    pub fn to_json_value(&self) -> Value {
        json!({
            "done": self.done,
            "status": self.status,
        })
    }
}

/// Completed-upload response payload for Blueimp `jQuery-File-Upload`, which expects
/// `{"files": [{"name": ..., "size": ..., ...}]}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlueimpFileEntry {
    /// Display-safe filename.
    pub name: String,
    /// Completed file size in bytes.
    pub size: u64,
    /// Optional MIME type.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mime_type: Option<String>,
    /// Optional download URL.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
}

/// Wrapper for Blueimp `jQuery-File-Upload` JSON response (`{"files": [...]}`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlueimpUploadResponse {
    /// Completed file entries.
    pub files: Vec<BlueimpFileEntry>,
}

impl BlueimpUploadResponse {
    /// Creates a single-file Blueimp response.
    #[must_use]
    pub fn single(name: impl Into<String>, size: u64) -> Self {
        Self {
            files: vec![BlueimpFileEntry {
                name: name.into(),
                size,
                mime_type: None,
                url: None,
            }],
        }
    }
}

/// HTTP status code result for Resumable.js and Flow.js `GET` chunk-existence (`testChunks`) probes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum TestChunkStatus {
    /// Chunk already exists on disk; client should skip uploading it (`200 OK`).
    Exists,
    /// Chunk is missing on disk; client should upload it (`204 No Content` for Flow.js/Resumable.js,
    /// or `404 Not Found` for strict Resumable.js configs).
    Missing,
}

impl TestChunkStatus {
    /// Returns the recommended HTTP status code for the given handler.
    ///
    /// - `Exists` -> `200`
    /// - `Missing` -> `204` for Flow.js and Dropzone, `404` for Resumable.js (or `204` if preferred)
    #[must_use]
    pub const fn http_status_for(&self, handler: &HandlerKind) -> u16 {
        match self {
            Self::Exists => 200,
            Self::Missing => match handler {
                HandlerKind::ResumableJs => 404,
                _ => 204,
            },
        }
    }

    /// Returns `200` if present or `204` if missing (widely accepted by both Flow.js and
    /// Resumable.js without browser console 404 noise).
    #[must_use]
    pub const fn http_status_no_content(&self) -> u16 {
        match self {
            Self::Exists => 200,
            Self::Missing => 204,
        }
    }
}

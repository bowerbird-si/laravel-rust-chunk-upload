//! Rust port of pion/laravel-chunk-upload: resumable and parallel chunked file uploads.
//!
//! Upstream: <https://github.com/pionl/laravel-chunk-upload>
//!
//! ```
//! assert_eq!(laravel_rust_chunk_upload::version(), env!("CARGO_PKG_VERSION"));
//! ```
#![forbid(unsafe_code)]
#![deny(missing_docs)]

/// The version of this crate.
///
/// ```
/// assert!(!laravel_rust_chunk_upload::version().is_empty());
/// ```
pub fn version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

#[cfg(test)]
mod tests {
    #[test]
    fn version_is_set() {
        assert_eq!(super::version(), env!("CARGO_PKG_VERSION"));
    }
}

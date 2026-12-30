//! Security, quota, concurrency, and range-validation tests for `laravel-rust-chunk-upload-core`.

use std::fs;
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, SystemTime};

use laravel_rust_chunk_upload_core::{
    BlueimpUploadResponse, ChunkProgressResponse, ChunkRequest, ChunkUploadError, ContentRange, CoreConfig,
    CustomHandlerDetector, DetectedHandler, FileReceiver, HandlerFactory, HandlerKind, LocalChunkStorage,
    NamingScope, SaveMode, StorageKey, TestChunkStatus, UploadPayload, UploadQuotas, parse_clear_timestamp,
    sanitize_display_name, validate_chunks_directory,
};
use tempfile::TempDir;

#[test]
fn client_identifiers_and_filenames_never_build_unsafe_paths() {
    let config = CoreConfig::default();
    let hostile_inputs = [
        "../../../etc/passwd",
        "/absolute/path",
        "..\\..\\windows\\system32",
        "null\0byte",
        "soft\u{00AD}hyphen\u{200D}zwj/../x",
        "..",
        ".",
        "C:\\Windows\\win.ini",
        "a/b/c/d/e/f",
    ];

    for hostile in hostile_inputs {
        let key = StorageKey::derive(
            "dz",
            hostile,
            &NamingScope::Session(hostile.to_owned()),
            Some(hostile),
            &config,
        )
        .unwrap();

        let paths = [
            key.upload_dir("chunks"),
            key.part_path("chunks", 1).unwrap(),
            key.merged_file_path("chunks"),
            key.manifest_path("chunks"),
            StorageKey::lock_stripe_path("chunks", key.lock_stripe()),
            key.merge_temp_path("chunks", 42),
            key.part_temp_path("chunks", 1, 42),
        ];

        for p in paths {
            assert!(p.starts_with("chunks/"), "escaped chunks/: {p}");
            assert!(!p.starts_with('/'), "absolute path: {p}");
            assert!(!p.contains(".."), "traversal segment: {p}");
            assert!(!p.contains('\\'), "backslash: {p}");
            assert!(!p.contains('\0'), "NUL byte: {p}");
            for seg in p.split('/') {
                assert!(
                    !seg.is_empty() && seg != "." && seg != "..",
                    "unsafe segment {seg:?} in {p}"
                );
            }
        }

        let safe_name = sanitize_display_name(hostile);
        assert!(!safe_name.is_empty());
        assert_ne!(safe_name, ".");
        assert_ne!(safe_name, "..");
        assert!(!safe_name.contains('/'));
        assert!(!safe_name.contains('\\'));
        assert!(!safe_name.contains('\0'));
    }
}

#[test]
fn rejects_unsafe_chunks_directory_configuration() {
    for bad in [
        "",
        "/",
        "/etc/chunks",
        "../outside",
        "chunks/../escape",
        "chunks/./nested",
        "chunks\\sub",
        "chunks\0bad",
        "C:/chunks",
        "chunks//double",
    ] {
        assert!(
            validate_chunks_directory(bad).is_err(),
            "expected unsafe chunks dir {bad:?} to fail"
        );
    }

    assert_eq!(validate_chunks_directory("chunks").unwrap(), "chunks");
    assert_eq!(
        validate_chunks_directory("uploads/chunks/").unwrap(),
        "uploads/chunks"
    );
}

#[test]
fn enforces_quotas_before_writing_bytes() {
    let tmp = TempDir::new().unwrap();
    let quotas = UploadQuotas::new()
        .with_max_chunk_size(10)
        .with_max_total_size(25)
        .with_max_chunk_count(3)
        .with_max_identifier_bytes(16);
    let config = CoreConfig::default()
        .with_use_session_for_name(false)
        .with_quotas(quotas);
    let storage = LocalChunkStorage::new(tmp.path(), config.clone()).unwrap();
    let factory = HandlerFactory::default();

    // 1. Chunk size quota (+1 rejected before write)
    let req = ChunkRequest::new()
        .with_param("dzuuid", "quota-id-1")
        .with_param("dzchunkindex", "0")
        .with_param("dztotalchunkcount", "2");
    let err = FileReceiver::new(
        Some(UploadPayload::from_bytes("a.bin", vec![b'x'; 11])),
        req,
        &storage,
        config.clone(),
        &factory,
    )
    .unwrap()
    .receive()
    .unwrap_err();
    assert_eq!(err, ChunkUploadError::ChunkTooLarge { actual: 11, max: 10 });
    assert!(storage.all_chunk_files().unwrap().is_empty());

    // 2. Chunk count quota (+1 rejected before write)
    let req = ChunkRequest::new()
        .with_param("dzuuid", "quota-id-2")
        .with_param("dzchunkindex", "0")
        .with_param("dztotalchunkcount", "4");
    let err = FileReceiver::new(
        Some(UploadPayload::from_bytes("a.bin", b"ok".to_vec())),
        req,
        &storage,
        config.clone(),
        &factory,
    )
    .unwrap()
    .receive()
    .unwrap_err();
    assert_eq!(err, ChunkUploadError::ChunkCountExceeded { count: 4, max: 3 });
    assert!(storage.all_chunk_files().unwrap().is_empty());

    // 3. Identifier length quota (+1 rejected)
    let req = ChunkRequest::new()
        .with_param("dzuuid", "12345678901234567")
        .with_param("dzchunkindex", "0")
        .with_param("dztotalchunkcount", "2");
    let err = FileReceiver::new(
        Some(UploadPayload::from_bytes("a.bin", b"ok".to_vec())),
        req,
        &storage,
        config.clone(),
        &factory,
    )
    .unwrap_err();
    assert_eq!(err, ChunkUploadError::IdentifierTooLong { actual: 17, max: 16 });

    // 4. Declared total size quota in Content-Range rejected before write
    let req = ChunkRequest::new().with_header("Content-Range", "bytes 0-9/26");
    let err = FileReceiver::new(
        Some(UploadPayload::from_bytes("a.bin", vec![b'a'; 10])),
        req,
        &storage,
        config.clone(),
        &factory,
    )
    .unwrap()
    .receive()
    .unwrap_err();
    assert_eq!(err, ChunkUploadError::TotalSizeExceeded { actual: 26, max: 25 });
    assert!(storage.all_chunk_files().unwrap().is_empty());

    // 5. Cumulative total size quota during sequential chunks (10 + 10 + 6 = 26 > 25)
    for (idx, body) in [(0, vec![b'a'; 10]), (1, vec![b'b'; 10])] {
        let req = ChunkRequest::new()
            .with_param("chunk", idx.to_string())
            .with_param("chunks", "3");
        let saved = FileReceiver::new(
            Some(UploadPayload::from_bytes("seq.bin", body)),
            req,
            &storage,
            config.clone(),
            &factory,
        )
        .unwrap()
        .receive()
        .unwrap()
        .into_saved()
        .unwrap();
        assert!(!saved.is_finished());
    }
    let req = ChunkRequest::new()
        .with_param("chunk", "2")
        .with_param("chunks", "3");
    let err = FileReceiver::new(
        Some(UploadPayload::from_bytes("seq.bin", vec![b'c'; 6])),
        req,
        &storage,
        config,
        &factory,
    )
    .unwrap()
    .receive()
    .unwrap_err();
    assert_eq!(err, ChunkUploadError::TotalSizeExceeded { actual: 26, max: 25 });
}

#[test]
fn rejects_invalid_out_of_range_and_overlapping_content_ranges() {
    // Parser rejections
    assert!(matches!(
        ContentRange::parse("bytes 10-5/20"),
        Err(ChunkUploadError::InvalidContentRange(_))
    ));
    assert!(matches!(
        ContentRange::parse("bytes 0-20/20"),
        Err(ChunkUploadError::InvalidContentRange(_))
    ));
    assert!(matches!(
        ContentRange::parse("bytes 0-0/0"),
        Err(ChunkUploadError::InvalidContentRange(_))
    ));
    assert_eq!(
        ContentRange::parse("bytes 0-1/999999999999999999999999999999999"),
        Err(ChunkUploadError::ContentRangeTooLarge)
    );

    let tmp = TempDir::new().unwrap();
    let config = CoreConfig::default().with_use_session_for_name(false);
    let storage = LocalChunkStorage::new(tmp.path(), config.clone()).unwrap();
    let factory = HandlerFactory::default();

    // Length mismatch (header says 5 bytes, payload has 4)
    let req = ChunkRequest::new().with_header("Content-Range", "bytes 0-4/10");
    let err = FileReceiver::new(
        Some(UploadPayload::from_bytes("r.bin", b"1234".to_vec())),
        req,
        &storage,
        config.clone(),
        &factory,
    )
    .unwrap()
    .receive()
    .unwrap_err();
    assert!(matches!(err, ChunkUploadError::InvalidContentRange(_)));

    // Write valid first chunk 0..=4/10
    let req1 = ChunkRequest::new().with_header("Content-Range", "bytes 0-4/10");
    let s1 = FileReceiver::new(
        Some(UploadPayload::from_bytes("r.bin", b"01234".to_vec())),
        req1,
        &storage,
        config.clone(),
        &factory,
    )
    .unwrap()
    .receive()
    .unwrap()
    .into_saved()
    .unwrap();
    assert!(!s1.is_finished());

    // Overlapping second chunk 3..=7/10 rejected
    let req_overlap = ChunkRequest::new().with_header("Content-Range", "bytes 3-7/10");
    let err = FileReceiver::new(
        Some(UploadPayload::from_bytes("r.bin", b"34567".to_vec())),
        req_overlap,
        &storage,
        config.clone(),
        &factory,
    )
    .unwrap()
    .receive()
    .unwrap_err();
    assert!(matches!(err, ChunkUploadError::InvalidContentRange(_)));

    // Gapped second chunk 6..=9/10 rejected
    let req_gap = ChunkRequest::new().with_header("Content-Range", "bytes 6-9/10");
    let err = FileReceiver::new(
        Some(UploadPayload::from_bytes("r.bin", b"6789".to_vec())),
        req_gap,
        &storage,
        config.clone(),
        &factory,
    )
    .unwrap()
    .receive()
    .unwrap_err();
    assert!(matches!(err, ChunkUploadError::InvalidContentRange(_)));

    // Exact contiguous second chunk 5..=9/10 succeeds and finalizes cleanly
    let req2 = ChunkRequest::new().with_header("Content-Range", "bytes 5-9/10");
    let s2 = FileReceiver::new(
        Some(UploadPayload::from_bytes("r.bin", b"56789".to_vec())),
        req2,
        &storage,
        config,
        &factory,
    )
    .unwrap()
    .receive()
    .unwrap()
    .into_saved()
    .unwrap();
    assert!(s2.is_finished());
    assert_eq!(s2.file().unwrap().read_bytes().unwrap(), b"0123456789");
}

#[test]
fn parallel_concurrent_dropzone_upload_merges_atomically_once() {
    let tmp = TempDir::new().unwrap();
    let config = CoreConfig::default().with_use_session_for_name(false);
    let storage = Arc::new(LocalChunkStorage::new(tmp.path(), config.clone()).unwrap());
    let factory = Arc::new(HandlerFactory::default());

    let total: usize = 8;
    let barrier = Arc::new(Barrier::new(total));
    let mut handles = Vec::with_capacity(total);

    for idx in 0..total {
        let storage = Arc::clone(&storage);
        let factory = Arc::clone(&factory);
        let config = config.clone();
        let barrier = Arc::clone(&barrier);

        handles.push(thread::spawn(move || {
            let body = format!("[chunk-{idx:02}]").into_bytes();
            let req = ChunkRequest::new()
                .with_param("dzuuid", "parallel-race-uuid")
                .with_param("dzchunkindex", idx.to_string())
                .with_param("dztotalchunkcount", total.to_string());
            let payload = UploadPayload::from_bytes("concurrent.bin", body);

            barrier.wait();

            let receiver = FileReceiver::new(Some(payload), req, &storage, config, &factory).unwrap();
            receiver.receive().unwrap().into_saved().unwrap()
        }));
    }

    let mut finished_bytes: Vec<Vec<u8>> = Vec::new();
    for handle in handles {
        let saved = handle.join().unwrap();
        if saved.is_finished() {
            finished_bytes.push(saved.file().unwrap().read_bytes().unwrap());
        }
    }

    assert_eq!(
        finished_bytes.len(),
        1,
        "exactly one concurrent request must finish"
    );
    let expected: String = (0..total).map(|i| format!("[chunk-{i:02}]")).collect();
    assert_eq!(finished_bytes[0], expected.as_bytes());
}

#[test]
fn clear_only_deletes_stale_parts_inside_chunks_folder_and_ignores_symlinks() {
    let tmp = TempDir::new().unwrap();
    let chunks = tmp.path().join("chunks");
    let outside = tmp.path().join("outside");
    fs::create_dir_all(chunks.join("abcd/upload")).unwrap();
    fs::create_dir_all(&outside).unwrap();

    let outside_part = outside.join("precious.part");
    fs::write(&outside_part, b"keep outside").unwrap();

    let inside_stale = chunks.join("abcd/upload/1.part");
    fs::write(&inside_stale, b"stale").unwrap();

    let old_time = SystemTime::now()
        .checked_sub(Duration::from_secs(4 * 3600))
        .unwrap();
    fs::File::options()
        .write(true)
        .open(&outside_part)
        .unwrap()
        .set_modified(old_time)
        .unwrap();
    fs::File::options()
        .write(true)
        .open(&inside_stale)
        .unwrap()
        .set_modified(old_time)
        .unwrap();

    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(&outside_part, chunks.join("escape.part")).unwrap();
    }

    let config = CoreConfig::default().with_clear_timestamp("-3 HOURS");
    let storage = LocalChunkStorage::new(tmp.path(), config).unwrap();
    let report = storage.clear_old_chunks(SystemTime::now()).unwrap();

    assert_eq!(report.deleted, 1);
    assert!(!inside_stale.exists());
    assert!(outside_part.exists(), "outside .part must never be deleted");
    assert!(chunks.exists(), "chunks root itself must never be deleted");
}

#[test]
fn test_chunk_probe_custom_handler_and_response_helpers() {
    let tmp = TempDir::new().unwrap();
    let config = CoreConfig::default().with_use_session_for_name(false);
    let storage = LocalChunkStorage::new(tmp.path(), config.clone()).unwrap();
    let factory = HandlerFactory::default();

    let probe_req = ChunkRequest::new()
        .with_param("resumableIdentifier", "probe-1")
        .with_param("resumableChunkNumber", "1")
        .with_param("resumableTotalChunks", "2");

    let (kind, status) =
        FileReceiver::test_chunk(&probe_req, "video.mp4", &storage, &config, &factory).unwrap();
    assert_eq!(kind, HandlerKind::ResumableJs);
    assert_eq!(status, TestChunkStatus::Missing);
    assert_eq!(status.http_status_for(&kind), 404);
    assert_eq!(status.http_status_no_content(), 204);

    // Upload chunk 1
    let saved = FileReceiver::new(
        Some(UploadPayload::from_bytes("video.mp4", b"part1".to_vec())),
        probe_req.clone(),
        &storage,
        config.clone(),
        &factory,
    )
    .unwrap()
    .receive()
    .unwrap()
    .into_saved()
    .unwrap();
    assert!(!saved.is_finished());
    assert_eq!(saved.progress_response(), ChunkProgressResponse::new(50));
    assert_eq!(
        saved.progress_response().to_json_value(),
        serde_json::json!({"done": 50, "status": true})
    );

    // Probe chunk 1 now returns Exists (200)
    let (_, status) = FileReceiver::test_chunk(&probe_req, "video.mp4", &storage, &config, &factory).unwrap();
    assert_eq!(status, TestChunkStatus::Exists);
    assert_eq!(status.http_status_for(&kind), 200);

    // Blueimp response helper
    let blueimp = BlueimpUploadResponse::single("video.mp4", 10);
    assert_eq!(blueimp.files.len(), 1);
    assert_eq!(blueimp.files[0].size, 10);

    // Custom handler registration
    struct HeaderTriggerHandler;
    impl CustomHandlerDetector for HeaderTriggerHandler {
        fn name(&self) -> &str {
            "custom-header"
        }
        fn can_be_used_for_request(&self, req: &ChunkRequest) -> Result<bool, ChunkUploadError> {
            Ok(req.header("x-custom-chunk").is_some())
        }
        fn build(
            &self,
            _req: &ChunkRequest,
            _filename: &str,
            _config: &CoreConfig,
        ) -> Result<DetectedHandler, ChunkUploadError> {
            Ok(DetectedHandler::custom(
                "custom-header",
                SaveMode::Single,
                true,
                true,
                false,
                true,
                100,
                None,
                None,
                None,
            ))
        }
    }

    let mut custom_factory = HandlerFactory::default();
    custom_factory.register_custom(Arc::new(HeaderTriggerHandler));
    let detected = custom_factory
        .detect(&ChunkRequest::new().with_header("X-Custom-Chunk", "1"), None)
        .unwrap();
    assert_eq!(detected, HandlerKind::Custom("custom-header".to_owned()));

    // Clear timestamp parser checks (including PHP strtotime multi-clause relative signs and ago)
    assert_eq!(
        parse_clear_timestamp("-3 HOURS").unwrap(),
        Duration::from_secs(3 * 3600)
    );
    assert_eq!(
        parse_clear_timestamp("30 minutes ago").unwrap(),
        Duration::from_secs(1800)
    );
    assert_eq!(
        parse_clear_timestamp("-1 day 2 hours").unwrap(),
        Duration::from_secs(22 * 3600)
    );
    assert_eq!(
        parse_clear_timestamp("1 day 2 hours ago").unwrap(),
        Duration::from_secs(26 * 3600)
    );
    // PHP strtotime("-1 day 2 hours ago") evaluates to +22h (future) and must be rejected.
    assert!(parse_clear_timestamp("-1 day 2 hours ago").is_err());
    assert!(parse_clear_timestamp("-1 hour 2 hours").is_err());
    assert!(parse_clear_timestamp("+1 minute").is_err());
    assert!(parse_clear_timestamp("0 hours").is_err());
}

#[test]
fn parallel_prewrite_total_quota_immutable_manifest_and_completed_replay_rejected() {
    let tmp = TempDir::new().unwrap();
    let quotas = UploadQuotas::new()
        .with_max_chunk_size(10)
        .with_max_total_size(15)
        .with_max_chunk_count(4);
    let config = CoreConfig::default()
        .with_use_session_for_name(false)
        .with_quotas(quotas);
    let storage = LocalChunkStorage::new(tmp.path(), config.clone()).unwrap();
    let factory = HandlerFactory::default();

    // Chunk 1 of 3 (10 bytes): stored (10 <= 15).
    let req1 = ChunkRequest::new()
        .with_param("dzuuid", "budget-uuid")
        .with_param("dzchunkindex", "0")
        .with_param("dztotalchunkcount", "3");
    let s1 = FileReceiver::new(
        Some(UploadPayload::from_bytes("big.bin", vec![b'a'; 10])),
        req1,
        &storage,
        config.clone(),
        &factory,
    )
    .unwrap()
    .receive()
    .unwrap()
    .into_saved()
    .unwrap();
    assert!(!s1.is_finished());

    // Chunk 2 of 3 (6 bytes): projected total 16 > 15 -> rejected BEFORE writing part 2!
    let req2_over = ChunkRequest::new()
        .with_param("dzuuid", "budget-uuid")
        .with_param("dzchunkindex", "1")
        .with_param("dztotalchunkcount", "3");
    let err = FileReceiver::new(
        Some(UploadPayload::from_bytes("big.bin", vec![b'b'; 6])),
        req2_over,
        &storage,
        config.clone(),
        &factory,
    )
    .unwrap()
    .receive()
    .unwrap_err();
    assert_eq!(err, ChunkUploadError::TotalSizeExceeded { actual: 16, max: 15 });
    let key = s1.storage_key().unwrap();
    assert!(!storage.has_chunk_part(key, 2).unwrap());

    // Attempting to lower dztotalchunkcount from 3 to 2 mid-upload is rejected by manifest!
    let req_shrink = ChunkRequest::new()
        .with_param("dzuuid", "budget-uuid")
        .with_param("dzchunkindex", "1")
        .with_param("dztotalchunkcount", "2");
    let err = FileReceiver::new(
        Some(UploadPayload::from_bytes("big.bin", b"ok".to_vec())),
        req_shrink,
        &storage,
        config.clone(),
        &factory,
    )
    .unwrap()
    .receive()
    .unwrap_err();
    assert!(matches!(err, ChunkUploadError::InvalidChunkParameters(_)));

    // Finish cleanly with 3 + 2 bytes (total 15 <= 15).
    let req2 = ChunkRequest::new()
        .with_param("dzuuid", "budget-uuid")
        .with_param("dzchunkindex", "1")
        .with_param("dztotalchunkcount", "3");
    FileReceiver::new(
        Some(UploadPayload::from_bytes("big.bin", b"bbb".to_vec())),
        req2,
        &storage,
        config.clone(),
        &factory,
    )
    .unwrap()
    .receive()
    .unwrap();

    let req3 = ChunkRequest::new()
        .with_param("dzuuid", "budget-uuid")
        .with_param("dzchunkindex", "2")
        .with_param("dztotalchunkcount", "3");
    let finished = FileReceiver::new(
        Some(UploadPayload::from_bytes("big.bin", b"cc".to_vec())),
        req3.clone(),
        &storage,
        config.clone(),
        &factory,
    )
    .unwrap()
    .receive()
    .unwrap()
    .into_saved()
    .unwrap();
    assert!(finished.is_finished());
    assert_eq!(finished.file().unwrap().size(), 15);

    // Replaying chunk 3 after completion returns UploadAlreadyCompleted (HTTP 409) without overwriting.
    let replay_err = FileReceiver::new(
        Some(UploadPayload::from_bytes("big.bin", b"ZZ".to_vec())),
        req3,
        &storage,
        config,
        &factory,
    )
    .unwrap()
    .receive()
    .unwrap_err();
    assert_eq!(replay_err, ChunkUploadError::UploadAlreadyCompleted);
    assert_eq!(replay_err.http_status_code(), 409);
    assert_eq!(finished.file().unwrap().read_bytes().unwrap(), b"aaaaaaaaaabbbcc");
}

#[test]
fn sequential_order_content_range_chunk_count_single_isolation_and_flow_timeout_rollback() {
    let tmp = TempDir::new().unwrap();
    let quotas = UploadQuotas::new()
        .with_max_chunk_size(10)
        .with_max_single_file_size(8)
        .with_max_total_size(50)
        .with_max_chunk_count(2);
    let config = CoreConfig::default()
        .with_use_session_for_name(false)
        .with_quotas(quotas)
        .with_parallel_merge_wait(Duration::from_millis(25));
    let storage = LocalChunkStorage::new(tmp.path(), config.clone()).unwrap();
    let factory = HandlerFactory::default();

    // 1. Out-of-order Plupload sequential chunk (jumping directly to chunk 1 of 2) is rejected.
    let req_skip = ChunkRequest::new()
        .with_param("chunk", "1")
        .with_param("chunks", "2");
    let err = FileReceiver::new(
        Some(UploadPayload::from_bytes("seq.bin", b"tail".to_vec())),
        req_skip,
        &storage,
        config.clone(),
        &factory,
    )
    .unwrap()
    .receive()
    .unwrap_err();
    assert!(matches!(err, ChunkUploadError::InvalidChunkParameters(_)));

    // 2. Content-Range enforces max_chunk_count (= 2): 3rd chunk rejected with ChunkCountExceeded.
    for (hdr, body) in [("bytes 0-1/6", b"ab"), ("bytes 2-3/6", b"cd")] {
        let req = ChunkRequest::new().with_header("Content-Range", hdr);
        FileReceiver::new(
            Some(UploadPayload::from_bytes("cr.bin", body.to_vec())),
            req,
            &storage,
            config.clone(),
            &factory,
        )
        .unwrap()
        .receive()
        .unwrap();
    }
    let req3 = ChunkRequest::new().with_header("Content-Range", "bytes 4-5/6");
    let err = FileReceiver::new(
        Some(UploadPayload::from_bytes("cr.bin", b"ef".to_vec())),
        req3,
        &storage,
        config.clone(),
        &factory,
    )
    .unwrap()
    .receive()
    .unwrap_err();
    assert_eq!(err, ChunkUploadError::ChunkCountExceeded { count: 3, max: 2 });

    // 3. Malformed Content-Range header never falls through to Single.
    let req_bad_cr = ChunkRequest::new().with_header("Content-Range", "bytes 0-1/10 trailing");
    let err = FileReceiver::new(
        Some(UploadPayload::from_bytes("cr.bin", b"ab".to_vec())),
        req_bad_cr,
        &storage,
        config.clone(),
        &factory,
    )
    .unwrap_err();
    assert!(matches!(err, ChunkUploadError::InvalidContentRange(_)));
    assert_eq!(err.http_status_code(), 400);

    // 4. Single upload enforces max_single_file_size (8) and isolates validated copy at unique path.
    let err = FileReceiver::new(
        Some(UploadPayload::from_bytes("one.bin", vec![b'x'; 9])),
        ChunkRequest::new(),
        &storage,
        config.clone(),
        &factory,
    )
    .unwrap()
    .receive()
    .unwrap_err();
    assert_eq!(err, ChunkUploadError::TotalSizeExceeded { actual: 9, max: 8 });

    let src = tmp.path().join("client_src.bin");
    fs::write(&src, b"original").unwrap();
    let s1 = FileReceiver::new(
        Some(UploadPayload::from_path("same.bin", &src).unwrap()),
        ChunkRequest::new(),
        &storage,
        config.clone(),
        &factory,
    )
    .unwrap()
    .receive()
    .unwrap()
    .into_saved()
    .unwrap();
    fs::write(&src, b"mutated!").unwrap();
    let s2 = FileReceiver::new(
        Some(UploadPayload::from_path("same.bin", &src).unwrap()),
        ChunkRequest::new(),
        &storage,
        config.clone(),
        &factory,
    )
    .unwrap()
    .receive()
    .unwrap()
    .into_saved()
    .unwrap();
    assert_eq!(s1.file().unwrap().read_bytes().unwrap(), b"original");
    assert_eq!(s2.file().unwrap().read_bytes().unwrap(), b"mutated!");
    assert_ne!(s1.file().unwrap().path(), s2.file().unwrap().path());

    // 5. Flow.js final chunk poll timeout rolls back the final part so testChunks does not deadlock.
    let flow_last = ChunkRequest::new()
        .with_param("flowIdentifier", "flow-timeout-1")
        .with_param("flowChunkNumber", "2")
        .with_param("flowTotalChunks", "2");
    let err = FileReceiver::new(
        Some(UploadPayload::from_bytes("f.bin", b"part2".to_vec())),
        flow_last.clone(),
        &storage,
        config.clone(),
        &factory,
    )
    .unwrap()
    .receive()
    .unwrap_err();
    assert_eq!(
        err,
        ChunkUploadError::MissingChunkFiles {
            expected: 2,
            found: 1,
        }
    );
    let (_, probe) = FileReceiver::test_chunk(&flow_last, "f.bin", &storage, &config, &factory).unwrap();
    assert_eq!(probe, TestChunkStatus::Missing);

    // 6. Session + Browser combined scoping and distinct concrete handler keys for "cnr" handlers.
    let both_cfg = CoreConfig::default()
        .with_use_session_for_name(true)
        .with_use_browser_for_name(true);
    let sess_only_cfg = CoreConfig::default()
        .with_use_session_for_name(true)
        .with_use_browser_for_name(false);
    let req_a = ChunkRequest::new()
        .with_session_id("sess-1")
        .with_remote_addr("10.0.0.1")
        .with_header("user-agent", "AgentA");
    let req_b = ChunkRequest::new()
        .with_session_id("sess-1")
        .with_remote_addr("10.0.0.2")
        .with_header("user-agent", "AgentA");
    let scope_both_a = NamingScope::resolve(&both_cfg, &req_a);
    let scope_both_b = NamingScope::resolve(&both_cfg, &req_b);
    let scope_sess_a = NamingScope::resolve(&sess_only_cfg, &req_a);
    assert_ne!(scope_both_a, scope_both_b);
    assert_ne!(scope_both_a, scope_sess_a);
    assert_ne!(
        StorageKey::derive("dz", "doc.pdf", &scope_both_a, Some("u1"), &both_cfg).unwrap(),
        StorageKey::derive("dz", "doc.pdf", &scope_sess_a, Some("u1"), &sess_only_cfg).unwrap()
    );

    // 7. Malformed Content-Range is rejected even when handlers_override omits ContentRange.
    let mut override_factory = HandlerFactory::default();
    override_factory.set_handlers([HandlerKind::DropZone]);
    let malformed_cr = ChunkRequest::new().with_header("Content-Range", "bytes bad");
    assert!(matches!(
        override_factory.detect(&malformed_cr, None),
        Err(ChunkUploadError::InvalidContentRange(_))
    ));

    // 8. Repeated first chunk cannot erase an active multi-chunk sequential upload.
    let seq_cfg = CoreConfig::default().with_use_session_for_name(false);
    let seq_storage = LocalChunkStorage::new(tmp.path().join("seq-reset"), seq_cfg.clone()).unwrap();
    for (idx, body) in [(0, b"AAA"), (1, b"BBB")] {
        let req = ChunkRequest::new()
            .with_param("chunk", idx.to_string())
            .with_param("chunks", "3");
        FileReceiver::new(
            Some(UploadPayload::from_bytes("multi.bin", body.to_vec())),
            req,
            &seq_storage,
            seq_cfg.clone(),
            &factory,
        )
        .unwrap()
        .receive()
        .unwrap();
    }
    let replay_first = ChunkRequest::new()
        .with_param("chunk", "0")
        .with_param("chunks", "3");
    assert!(matches!(
        FileReceiver::new(
            Some(UploadPayload::from_bytes("multi.bin", b"ZZZ".to_vec())),
            replay_first,
            &seq_storage,
            seq_cfg,
            &factory,
        )
        .unwrap()
        .receive(),
        Err(ChunkUploadError::InvalidChunkParameters(_))
    ));

    let plupload_req = ChunkRequest::new()
        .with_param("chunk", "0")
        .with_param("chunks", "2");
    let simple_req = ChunkRequest::new()
        .with_param("chunkNumber", "1")
        .with_param("totalChunks", "2");
    let h_pl = factory.resolve(&plupload_req, "doc.pdf", &config, None).unwrap();
    let h_si = factory.resolve(&simple_req, "doc.pdf", &config, None).unwrap();
    assert_ne!(h_pl.storage_key(), h_si.storage_key());
}

#[test]
fn local_manifest_and_listing_faults() {
    use laravel_rust_chunk_upload_core::UploadManifest;
    let root = TempDir::new().unwrap();
    let store = LocalChunkStorage::new(root.path(), CoreConfig::default()).unwrap();
    let key = StorageKey::unique_single("sample.bin", 1, 1);
    let state = UploadManifest::new_parallel(2, None);
    store.write_manifest_atomic(&key, &state).unwrap();
    let path = root.path().join(key.manifest_path(store.chunks_root()));
    let bytes = fs::read(&path).unwrap();
    fs::write(&path, &bytes[..bytes.len() / 2]).unwrap();
    assert!(store.read_manifest(&key).is_err());
    fs::remove_file(&path).unwrap();
    fs::create_dir(&path).unwrap();
    assert!(store.write_manifest_atomic(&key, &state).is_err());
    assert_eq!(fs::read_dir(path.parent().unwrap()).unwrap().count(), 1);
    fs::remove_dir(&path).unwrap();
    store.write_manifest_atomic(&key, &state).unwrap();
    let dir = root.path().join(key.upload_dir(store.chunks_root()));
    fs::write(&dir, b"not a directory").unwrap();
    assert!(store.list_parallel_parts(&key).is_err());
    assert_eq!(fs::read(path).unwrap(), bytes);
    assert!(
        !root
            .path()
            .join(key.merged_file_path(store.chunks_root()))
            .exists()
    );
}

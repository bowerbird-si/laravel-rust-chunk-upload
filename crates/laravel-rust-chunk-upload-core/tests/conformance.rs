//! Conformance tests verifying `laravel-rust-chunk-upload-core` against PHP parity fixtures.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use laravel_rust_chunk_upload_core::{
    ChunkRequest, ChunkUploadError, CoreConfig, FileReceiver, HandlerFactory, HandlerKind, LocalChunkStorage,
    NamingScope, ReceiveOutcome, StorageKey, UploadPayload,
};
use serde::Deserialize;
use serde_json::Value;
use tempfile::TempDir;

fn fixtures_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../conformance/fixtures")
}

fn cases_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../conformance/cases")
}

fn read_json<T: for<'de> Deserialize<'de>>(path: &Path) -> T {
    let raw = fs::read_to_string(path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
    serde_json::from_str(&raw).unwrap_or_else(|e| panic!("parse {}: {e}", path.display()))
}

#[derive(Deserialize)]
struct ConfigDefaultsFixture {
    cases: Vec<Value>,
}

#[test]
fn config_defaults_match_php_fixtures() {
    let fixture: ConfigDefaultsFixture = read_json(&fixtures_dir().join("config-defaults.json"));
    let cfg = CoreConfig::default();
    let factory = HandlerFactory::default();

    for case in fixture.cases {
        let id = case["id"].as_str().unwrap();
        match id {
            "config-storage-chunks" => {
                assert_eq!(cfg.storage_chunks, case["default"].as_str().unwrap());
            }
            "config-storage-disk" => {
                assert_eq!(cfg.storage_disk, case["default"].as_str().unwrap());
            }
            "config-clear-timestamp" => {
                assert_eq!(cfg.clear_timestamp, case["default"].as_str().unwrap());
            }
            "config-clear-schedule-enabled" => {
                assert_eq!(cfg.clear_schedule_enabled, case["default"].as_bool().unwrap());
            }
            "config-clear-schedule-cron" => {
                assert_eq!(cfg.clear_schedule_cron, case["default"].as_str().unwrap());
            }
            "config-chunk-name-use-session" => {
                assert_eq!(cfg.use_session_for_name, case["default"].as_bool().unwrap());
            }
            "config-chunk-name-use-browser" => {
                assert_eq!(cfg.use_browser_for_name, case["default"].as_bool().unwrap());
            }
            "config-logging-enabled" => {
                assert_eq!(cfg.logging_enabled, case["default"].as_bool().unwrap());
            }
            "config-handlers-custom" | "config-handlers-override" => {
                assert!(case["default"].as_array().unwrap().is_empty());
            }
            "factory-default-handler-order" => {
                let expected: Vec<&str> = case["handlers"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|v| v.as_str().unwrap())
                    .collect();
                let handlers = factory.handlers();
                let actual: Vec<&str> = handlers.iter().map(HandlerKind::php_class_name).collect();
                assert_eq!(actual, expected);
            }
            "command-clear-signature" => {
                assert_eq!(case["name"].as_str().unwrap(), "uploads:clear");
            }
            other => panic!("unhandled config-defaults case: {other}"),
        }
    }
}

#[derive(Deserialize)]
struct DetectFixtures {
    cases: Vec<DetectFixture>,
}

#[derive(Deserialize)]
struct DetectFixture {
    id: String,
    handler: Option<String>,
    error: Option<DetectFixtureError>,
}

#[derive(Deserialize)]
struct DetectFixtureError {
    class: String,
}

#[test]
fn handler_detection_matches_php_fixtures() {
    // Parse raw JSON because "override" is a Rust keyword in field names unless renamed.
    let raw_cases: Value = read_json(&cases_dir().join("handler-detection.json"));
    let fixtures: DetectFixtures = read_json(&fixtures_dir().join("handler-detection.json"));

    let cases_by_id: BTreeMap<String, &Value> = raw_cases["cases"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| (v["id"].as_str().unwrap().to_owned(), v))
        .collect();

    assert_eq!(cases_by_id.len(), fixtures.cases.len());

    for expected in fixtures.cases {
        let input = cases_by_id
            .get(&expected.id)
            .unwrap_or_else(|| panic!("missing input case {}", expected.id));

        let mut req = ChunkRequest::new();
        if let Some(headers) = input["headers"].as_object() {
            for (k, v) in headers {
                req.insert_header(k, v.as_str().unwrap());
            }
        }
        if let Some(query) = input["query"].as_object() {
            for (k, v) in query {
                req.insert_param(k, v.as_str().unwrap());
            }
        }
        if let Some(params) = input["params"].as_object() {
            for (k, v) in params {
                req.insert_param(k, v.as_str().unwrap());
            }
        }

        let mut factory = HandlerFactory::default();
        if let Some(override_arr) = input.get("override").and_then(Value::as_array) {
            let kinds: Vec<HandlerKind> = override_arr
                .iter()
                .map(|v| HandlerKind::parse_builtin(v.as_str().unwrap()).unwrap())
                .collect();
            factory.set_handlers(kinds);
        }

        let fallback = input
            .get("fallback")
            .and_then(Value::as_str)
            .map(|name| HandlerKind::parse_builtin(name).unwrap());

        let result = factory.detect(&req, fallback);
        if expected.id == "detect-content-range-invalid-format-falls-back" {
            // Documented fail-closed behavior: Rust rejects a present, malformed Content-Range
            // header with HTTP 400 rather than falling back to SingleUploadHandler.
            assert_eq!(expected.handler.as_deref(), Some("SingleUploadHandler"));
            let err = result.unwrap_err();
            assert!(
                matches!(err, ChunkUploadError::InvalidContentRange(_)),
                "case {}: expected InvalidContentRange, got {err:?}",
                expected.id
            );
            assert_eq!(err.http_status_code(), 400);
            continue;
        }
        if let Some(err_info) = expected.error {
            let err = result.unwrap_err();
            match err_info.class.as_str() {
                "ContentRangeValueToLargeException" => {
                    assert_eq!(
                        err,
                        ChunkUploadError::ContentRangeTooLarge,
                        "case {}",
                        expected.id
                    );
                    assert_eq!(err.http_status_code(), 400);
                }
                "ChunkInvalidValueException" => {
                    assert!(
                        matches!(err, ChunkUploadError::InvalidChunkParameters(_)),
                        "case {}: expected InvalidChunkParameters, got {err:?}",
                        expected.id
                    );
                }
                other => panic!("unexpected php error class {other}"),
            }
        } else {
            let detected = result.unwrap_or_else(|e| panic!("case {} failed: {e}", expected.id));
            assert_eq!(
                detected.php_class_name(),
                expected.handler.as_deref().unwrap(),
                "case {}",
                expected.id
            );
        }
    }
}

#[test]
fn handler_behavior_and_scoping_match_php_fixtures() {
    let raw_cases: Value = read_json(&cases_dir().join("handler-behavior.json"));
    let raw_fixtures: Value = read_json(&fixtures_dir().join("handler-behavior.json"));

    let cases_by_id: BTreeMap<String, &Value> = raw_cases["cases"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| (v["id"].as_str().unwrap().to_owned(), v))
        .collect();

    let mut derived_keys: BTreeMap<String, StorageKey> = BTreeMap::new();
    let factory = HandlerFactory::default();

    for expected in raw_fixtures["cases"].as_array().unwrap() {
        let id = expected["id"].as_str().unwrap();
        let input = cases_by_id.get(id).unwrap();

        let config = CoreConfig::default()
            .with_use_session_for_name(input.get("use_session").and_then(Value::as_bool).unwrap_or(false))
            .with_use_browser_for_name(input.get("use_browser").and_then(Value::as_bool).unwrap_or(false));

        let mut req = ChunkRequest::new();
        if let Some(headers) = input["headers"].as_object() {
            for (k, v) in headers {
                req.insert_header(k, v.as_str().unwrap());
            }
        }
        if let Some(params) = input["params"].as_object() {
            for (k, v) in params {
                req.insert_param(k, v.as_str().unwrap());
            }
        }
        if let Some(addr) = input.get("remote_addr").and_then(Value::as_str) {
            req = req.with_remote_addr(addr);
        }
        if input
            .get("session_started")
            .and_then(Value::as_bool)
            .unwrap_or(false)
            && let Some(sid) = input.get("session_id").and_then(Value::as_str)
        {
            req = req.with_session_id(sid);
        }

        let kind = HandlerKind::parse_builtin(input["handler"].as_str().unwrap()).unwrap();
        let filename = input["filename"].as_str().unwrap();
        let handler = factory.build(&kind, &req, filename, &config).unwrap();

        assert_eq!(
            handler.is_first_chunk(),
            expected["is_first_chunk"].as_bool().unwrap(),
            "case {id}: is_first_chunk"
        );
        assert_eq!(
            handler.is_last_chunk(),
            expected["is_last_chunk"].as_bool().unwrap(),
            "case {id}: is_last_chunk"
        );
        assert_eq!(
            handler.is_chunked_upload(),
            expected["is_chunked_upload"].as_bool().unwrap(),
            "case {id}: is_chunked_upload"
        );
        assert_eq!(
            handler.percentage_done(),
            u8::try_from(expected["percentage_done"].as_u64().unwrap()).unwrap(),
            "case {id}: percentage_done"
        );
        assert_eq!(
            handler.requires_final_chunk_on_last_chunk(),
            expected["requires_final_chunk_on_last_chunk"].as_bool().unwrap(),
            "case {id}: requires_final_chunk_on_last_chunk"
        );

        if let Some(bs) = expected.get("bytes_start").and_then(Value::as_u64) {
            let (act_s, act_e, act_t) = match handler.content_range() {
                Some(r) => (r.bytes_start(), r.bytes_end(), r.bytes_total()),
                None => (0, 0, 0),
            };
            assert_eq!(act_s, bs, "case {id}: bytes_start");
            assert_eq!(
                act_e,
                expected["bytes_end"].as_u64().unwrap(),
                "case {id}: bytes_end"
            );
            assert_eq!(
                act_t,
                expected["bytes_total"].as_u64().unwrap(),
                "case {id}: bytes_total"
            );
        }
        if let Some(cur) = expected.get("current_chunk").and_then(Value::as_u64) {
            assert_eq!(handler.current_chunk(), Some(cur), "case {id}: current_chunk");
            assert_eq!(
                handler.total_chunks(),
                Some(expected["total_chunks"].as_u64().unwrap()),
                "case {id}: total_chunks"
            );
        }

        if let Some(key) = handler.storage_key() {
            // Security invariant: derived key is strictly 64 lowercase hex chars.
            assert_eq!(key.as_hex().len(), 64, "case {id}: key len");
            assert!(
                key.as_hex()
                    .bytes()
                    .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')),
                "case {id}: key hex"
            );
            derived_keys.insert(id.to_owned(), key.clone());
        } else {
            assert_eq!(kind, HandlerKind::Single);
        }

        // Confirm config stayed valid.
        config.validate().unwrap();
    }

    // Verify PHP scoping invariants reflected in fixtures:
    // 1. session=true with unstarted session falls back to browser fingerprint (same key as browser=true).
    assert_eq!(
        derived_keys["flowjs-browser-name-scoping"],
        derived_keys["flowjs-session-fallback-to-browser"]
    );
    // 2. active session scopes differently from browser-only and unscoped.
    assert_ne!(
        derived_keys["flowjs-session-active-scoping"],
        derived_keys["flowjs-browser-name-scoping"]
    );
    assert_ne!(
        derived_keys["flowjs-session-active-scoping"],
        derived_keys["flowjs-first-chunk"]
    );
    // 3. Same upload across chunks 1 and 2 produces identical storage key.
    assert_eq!(
        derived_keys["flowjs-first-chunk"],
        derived_keys["flowjs-last-chunk"]
    );
    assert_eq!(
        derived_keys["dropzone-first-chunk"],
        derived_keys["dropzone-last-chunk"]
    );
    assert_eq!(
        derived_keys["resumablejs-first-chunk"],
        derived_keys["resumablejs-last-chunk"]
    );
}

#[test]
fn save_flows_match_php_fixtures() {
    let raw_cases: Value = read_json(&cases_dir().join("save-flows.json"));
    let raw_fixtures: Value = read_json(&fixtures_dir().join("save-flows.json"));

    let cases_by_id: BTreeMap<String, &Value> = raw_cases["cases"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| (v["id"].as_str().unwrap().to_owned(), v))
        .collect();

    let factory = HandlerFactory::default();

    for expected in raw_fixtures["cases"].as_array().unwrap() {
        let id = expected["id"].as_str().unwrap();
        let input = cases_by_id.get(id).unwrap();

        let tmp = TempDir::new().unwrap();
        let config = CoreConfig::default()
            .with_use_session_for_name(false)
            .with_use_browser_for_name(false);
        let storage = LocalChunkStorage::new(tmp.path(), config.clone()).unwrap();

        if input["kind"].as_str().unwrap() == "missing_file" {
            let receiver = FileReceiver::new(None, ChunkRequest::new(), &storage, config, &factory).unwrap();
            assert_eq!(receiver.is_uploaded(), expected["is_uploaded"].as_bool().unwrap());
            let outcome = receiver.receive().unwrap();
            assert_eq!(
                matches!(outcome, ReceiveOutcome::Missing),
                expected["receive_returned_false"].as_bool().unwrap()
            );
            continue;
        }

        let filename = input["filename"].as_str().unwrap();
        let steps_in = input["steps"].as_array().unwrap();
        let steps_exp = expected["steps"].as_array().unwrap();
        assert_eq!(steps_in.len(), steps_exp.len(), "case {id}: step count");

        let mut final_content: Option<String> = None;

        for (step_in, step_exp) in steps_in.iter().zip(steps_exp.iter()) {
            let mut req = ChunkRequest::new();
            if let Some(headers) = step_in["headers"].as_object() {
                for (k, v) in headers {
                    req.insert_header(k, v.as_str().unwrap());
                }
            }
            if let Some(params) = step_in["params"].as_object() {
                for (k, v) in params {
                    req.insert_param(k, v.as_str().unwrap());
                }
            }

            let body = step_in["body"].as_str().unwrap().as_bytes().to_vec();
            let payload = UploadPayload::from_bytes(filename, body).with_mime_type("text/plain");
            let receiver = FileReceiver::new(Some(payload), req, &storage, config.clone(), &factory)
                .unwrap_or_else(|e| panic!("case {id} receiver init failed: {e}"));
            let saved = receiver
                .receive()
                .unwrap_or_else(|e| panic!("case {id} receive failed: {e}"))
                .into_saved()
                .unwrap();

            assert_eq!(
                saved.handler_kind().php_class_name(),
                step_exp["handler"].as_str().unwrap(),
                "case {id}: handler"
            );
            assert_eq!(
                saved.is_finished(),
                step_exp["is_finished"].as_bool().unwrap(),
                "case {id}: is_finished"
            );
            assert_eq!(
                saved.is_valid(),
                step_exp["is_valid"].as_bool().unwrap(),
                "case {id}: is_valid"
            );
            assert_eq!(
                saved.percentage_done(),
                u8::try_from(step_exp["percentage_done"].as_u64().unwrap()).unwrap(),
                "case {id}: percentage_done"
            );

            if saved.is_finished() {
                let file = saved.file().expect("finished save must yield assembled file");
                assert_eq!(
                    file.client_original_name(),
                    step_exp["client_original_name"].as_str().unwrap(),
                    "case {id}: client_original_name"
                );
                assert_eq!(
                    file.size(),
                    step_exp["final_size"].as_u64().unwrap(),
                    "case {id}: final_size"
                );
                let bytes = file.read_bytes().unwrap();
                final_content = Some(String::from_utf8(bytes).unwrap());
            } else {
                assert!(saved.file().is_none(), "case {id}: unfinished save has no file");
            }
        }

        assert_eq!(
            final_content.as_deref(),
            expected["final_content"].as_str(),
            "case {id}: final_content"
        );
    }
}

#[test]
fn storage_sharding_and_clear_command_match_php_fixtures() {
    let raw_cases: Value = read_json(&cases_dir().join("storage-and-clear.json"));
    let raw_fixtures: Value = read_json(&fixtures_dir().join("storage-and-clear.json"));

    let cases_by_id: BTreeMap<String, &Value> = raw_cases["cases"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| (v["id"].as_str().unwrap().to_owned(), v))
        .collect();

    for expected in raw_fixtures["cases"].as_array().unwrap() {
        let id = expected["id"].as_str().unwrap();
        let input = cases_by_id.get(id).unwrap();

        if input["kind"].as_str().unwrap() == "storage_paths" {
            // Documented security divergence: Rust derives SHA-256 hex shard paths rather than
            // embedding raw client IDs into paths, while keeping the 4-char + 32-char shard
            // structure and `.part` extension.
            let file_id = input["file_id"].as_str().unwrap();
            let config = CoreConfig::default();
            let key =
                StorageKey::derive("dz", "sample.bin", &NamingScope::None, Some(file_id), &config).unwrap();
            let dir = key.upload_dir("chunks");
            let merged = key.merged_file_path("chunks");
            assert!(dir.starts_with("chunks/"));
            assert!(merged.starts_with("chunks/"));
            assert!(merged.ends_with(".part"));
            assert!(!dir.contains(".."));
            assert!(!merged.contains(".."));
            let segs: Vec<&str> = dir.split('/').collect();
            assert_eq!(segs.len(), 4);
            assert_eq!(segs[1].len(), 4);
            assert_eq!(segs[2].len(), 32);
            assert_eq!(segs[3].len(), 28);
            continue;
        }

        if input["kind"].as_str().unwrap() == "clear_command" {
            let tmp = TempDir::new().unwrap();
            let chunks_dir = tmp.path().join("chunks");
            fs::create_dir_all(&chunks_dir).unwrap();

            let clear_ts = input["clear_timestamp"].as_str().unwrap();
            let config = CoreConfig::default().with_clear_timestamp(clear_ts);
            let storage = LocalChunkStorage::new(tmp.path(), config).unwrap();

            let now = SystemTime::now();
            for entry in input["entries"].as_array().unwrap() {
                let rel = entry["path"].as_str().unwrap();
                let abs = tmp.path().join(rel);
                if entry.get("dir").and_then(Value::as_bool).unwrap_or(false) {
                    fs::create_dir_all(&abs).unwrap();
                    continue;
                }
                if let Some(parent) = abs.parent() {
                    fs::create_dir_all(parent).unwrap();
                }
                fs::write(&abs, rel.as_bytes()).unwrap();
                let age = entry["age_seconds"].as_u64().unwrap();
                let mtime = now.checked_sub(Duration::from_secs(age)).unwrap();
                let f = fs::File::options().write(true).open(&abs).unwrap();
                f.set_modified(mtime).unwrap();
            }

            let report = storage.clear_old_chunks(now).unwrap();
            assert_eq!(
                report.summary_message(),
                expected["output"].as_str().unwrap(),
                "case {id}: summary output"
            );

            let remaining = list_tree(tmp.path(), "");
            let exp_tree: Vec<String> = expected["remaining_tree"]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| v.as_str().unwrap().to_owned())
                .collect();
            assert_eq!(remaining, exp_tree, "case {id}: remaining tree");
        }
    }
}

fn list_tree(dir: &Path, prefix: &str) -> Vec<String> {
    let mut entries: Vec<String> = fs::read_dir(dir)
        .unwrap_or_else(|e| panic!("read_dir {}: {e}", dir.display()))
        .map(|e| {
            e.unwrap_or_else(|err| panic!("dir entry: {err}"))
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .collect();
    entries.sort();

    let mut out = Vec::new();
    for entry in entries {
        if entry == laravel_rust_chunk_upload_core::LOCKS_DIR_NAME {
            continue;
        }
        let full = dir.join(&entry);
        let rel = if prefix.is_empty() {
            entry.clone()
        } else {
            format!("{prefix}/{entry}")
        };
        if full.is_dir() {
            out.push(format!("{rel}/"));
            out.extend(list_tree(&full, &rel));
        } else {
            out.push(rel);
        }
    }
    out
}

//! Integration tests for the Laravel for Rust adapter (`laravel-rust-chunk-upload`).

use std::fs;
use std::path::Path;
use std::time::{Duration, SystemTime};

use laravel::Application;
use laravel::config::filesystems;
use laravel::container::Inject;
use laravel::http::client::Attachment;
use laravel::http::{IntoResponse, Json, Request, Response, StatusCode};
use laravel::routing::Router;
use laravel::testing::{MakesConsoleRequests, MakesHttpRequests};
use laravel_rust_chunk_upload::{
    ChunkUploadConfig, ChunkUploadServiceProvider, ClearChunksCommand, DiskChunkStorage, DiskReceiveOutcome,
    HandlerFactory, HandlerKind, LaravelFileReceiver, progress_json_response, test_chunk_status_code,
};
use serde_json::{Value, json};
use tempfile::TempDir;

fn build_app(disk_root: &Path, env_pairs: &[(&str, &str)]) -> Application {
    let mut builder = Application::configure()
        .with_env("APP_ENV", "testing")
        .with_env("APP_KEY", "base64:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=");
    for (k, v) in env_pairs {
        builder = builder.with_env(*k, *v);
    }

    let root = disk_root.to_path_buf();
    builder
        .with_config(move |config, _env| {
            config.filesystems.default = "local".to_owned();
            config.filesystems.disks.insert(
                "local".to_owned(),
                filesystems::DiskConfig::Local(filesystems::LocalDisk::new(root.clone())),
            );
        })
        .with_providers(|providers| {
            providers.add(ChunkUploadServiceProvider::new());
        })
        .with_routing(|routing, _| {
            routing.api(|route: &mut Router| {
                route.post("/upload", handle_upload);
                route.get("/upload", handle_test_chunk);
                route.post("/scoped-upload", handle_scoped_upload);
                route.get("/scoped-upload", handle_scoped_test_chunk);
            });
        })
        .create()
}

async fn handle_upload(
    storage: Inject<DiskChunkStorage>,
    factory: Inject<HandlerFactory>,
    request: Request,
) -> laravel::Result<Response> {
    let receiver =
        LaravelFileReceiver::from_request(&request, "file", (*storage).clone(), (*factory).clone())
            .await
            .map_err(|err| laravel::abort_with(err.http_status_code(), err.public_message()))?;

    let saved = receiver
        .receive()
        .await
        .and_then(DiskReceiveOutcome::into_saved)
        .map_err(|err| laravel::abort_with(err.http_status_code(), err.public_message()))?;

    if let Some(file) = saved.file() {
        let dest = format!("assembled/{}.bin", file.completion_id());
        file.move_to(&dest)
            .await
            .map_err(|err| laravel::abort_with(err.http_status_code(), err.public_message()))?;
        return Ok(Json(json!({
            "finished": true,
            "path": dest,
            "display_name": file.safe_client_name(),
            "size": file.size(),
            "handler": saved.handler_kind().php_class_name(),
        }))
        .into_response());
    }

    Ok(progress_json_response(&saved).into_response())
}

async fn handle_test_chunk(
    storage: Inject<DiskChunkStorage>,
    factory: Inject<HandlerFactory>,
    request: Request,
) -> laravel::Result<StatusCode> {
    let (kind, status) = LaravelFileReceiver::test_chunk(&request, "sample.txt", &storage, &factory)
        .await
        .map_err(|err| laravel::abort_with(err.http_status_code(), err.public_message()))?;
    Ok(test_chunk_status_code(&kind, status))
}

async fn handle_scoped_upload(
    storage: Inject<DiskChunkStorage>,
    factory: Inject<HandlerFactory>,
    request: Request,
) -> laravel::Result<Response> {
    let receiver =
        LaravelFileReceiver::from_request(&request, "file", (*storage).clone(), (*factory).clone())
            .await
            .and_then(|r| r.with_custom_scope("user:42"))
            .map_err(|err| laravel::abort_with(err.http_status_code(), err.public_message()))?;

    let saved = receiver
        .receive()
        .await
        .and_then(DiskReceiveOutcome::into_saved)
        .map_err(|err| laravel::abort_with(err.http_status_code(), err.public_message()))?;

    if let Some(file) = saved.file() {
        let dest = format!("assembled/{}.bin", file.completion_id());
        file.move_to(&dest)
            .await
            .map_err(|err| laravel::abort_with(err.http_status_code(), err.public_message()))?;
        return Ok(Json(json!({
            "finished": true,
            "path": dest,
            "display_name": file.safe_client_name(),
            "size": file.size(),
        }))
        .into_response());
    }

    Ok(progress_json_response(&saved).into_response())
}

async fn handle_scoped_test_chunk(
    storage: Inject<DiskChunkStorage>,
    factory: Inject<HandlerFactory>,
    request: Request,
) -> laravel::Result<StatusCode> {
    let (kind, status) =
        LaravelFileReceiver::test_chunk_from_request(&request, Some("user:42"), &storage, &factory)
            .await
            .map_err(|err| laravel::abort_with(err.http_status_code(), err.public_message()))?;
    Ok(test_chunk_status_code(&kind, status))
}

#[tokio::test]
async fn adapter_config_defaults_and_handler_overrides_work() {
    let tmp = TempDir::new().unwrap();
    let app = build_app(tmp.path(), &[]);
    let cfg = app.config().section::<ChunkUploadConfig>();

    assert_eq!(cfg.storage_chunks, "chunks");
    assert_eq!(cfg.storage_disk, "local");
    assert_eq!(cfg.clear_timestamp, "-3 HOURS");
    assert!(cfg.clear_schedule_enabled);
    assert_eq!(cfg.clear_schedule_cron, "25 * * * *");
    assert!(cfg.use_session_for_name);
    assert!(!cfg.use_browser_for_name);
    assert!(!cfg.logging_enabled);
    let fixture: Value =
        serde_json::from_str(include_str!("../../../conformance/fixtures/config-defaults.json")).unwrap();
    let case = |id: &str| {
        fixture["cases"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["id"] == id)
            .unwrap()
    };
    assert_eq!(
        json!(cfg.handlers_custom),
        case("config-handlers-custom")["default"]
    );
    assert_eq!(
        json!(cfg.handlers_override),
        case("config-handlers-override")["default"]
    );
    assert_eq!(
        ClearChunksCommand::SIGNATURE,
        case("command-clear-signature")["name"]
    );

    // Override list limits detection to Dropzone only.
    let tmp2 = TempDir::new().unwrap();
    let app2 = build_app(
        tmp2.path(),
        &[("CHUNK_UPLOAD_HANDLERS_OVERRIDE", "DropZoneUploadHandler")],
    );
    let factory = app2.resolve::<HandlerFactory>().await;
    assert_eq!(factory.handlers(), vec![HandlerKind::DropZone]);
}

#[tokio::test]
async fn provider_boot_rejects_invalid_chunks_path() {
    let tmp = TempDir::new().unwrap();
    let app = build_app(tmp.path(), &[("CHUNK_UPLOAD_STORAGE_CHUNKS", "../escape")]);
    assert!(
        app.boot().await.is_err(),
        "unsafe storage_chunks path must fail boot"
    );

    let app_bad_ts = build_app(tmp.path(), &[("CHUNK_UPLOAD_CLEAR_TIMESTAMP", "+1 minute")]);
    assert!(
        app_bad_ts.boot().await.is_err(),
        "future clear_timestamp must fail boot"
    );

    let app_bad_handler = build_app(
        tmp.path(),
        &[("CHUNK_UPLOAD_HANDLERS_OVERRIDE", "UnknownHandler")],
    );
    assert!(
        app_bad_handler.boot().await.is_err(),
        "unknown handler override must fail boot"
    );
}

#[tokio::test]
async fn dropzone_parallel_upload_route_assembles_out_of_order_chunks() {
    let tmp = TempDir::new().unwrap();
    let app = build_app(
        tmp.path(),
        &[
            ("CHUNK_UPLOAD_USE_SESSION", "false"),
            ("CHUNK_UPLOAD_USE_BROWSER", "false"),
        ],
    );

    // Chunk 2 (index 1) arrives first
    let res1 = app
        .post("/api/upload")
        .header("accept", "application/json")
        .form(json!({
            "dzuuid": "dz-http-1",
            "dzchunkindex": "1",
            "dztotalchunkcount": "3",
        }))
        .attach("file", Attachment::from_data(b"MIDDLE-".to_vec(), "report.txt"))
        .await;
    res1.assert_ok();
    let json1: Value = res1.json();
    assert_eq!(json1, json!({"done": 33, "status": true}));

    // Chunk 3 (index 2) arrives second
    let res2 = app
        .post("/api/upload")
        .header("accept", "application/json")
        .form(json!({
            "dzuuid": "dz-http-1",
            "dzchunkindex": "2",
            "dztotalchunkcount": "3",
        }))
        .attach("file", Attachment::from_data(b"END".to_vec(), "report.txt"))
        .await;
    res2.assert_ok();
    let json2: Value = res2.json();
    assert_eq!(json2, json!({"done": 66, "status": true}));

    // Chunk 1 (index 0) completes the upload
    let res3 = app
        .post("/api/upload")
        .header("accept", "application/json")
        .form(json!({
            "dzuuid": "dz-http-1",
            "dzchunkindex": "0",
            "dztotalchunkcount": "3",
        }))
        .attach("file", Attachment::from_data(b"START-".to_vec(), "report.txt"))
        .await;
    res3.assert_ok();
    let json3: Value = res3.json();
    assert_eq!(json3["finished"], true);
    assert_eq!(json3["display_name"], "report.txt");
    assert_eq!(json3["size"], 16);
    assert_eq!(json3["handler"], "DropZoneUploadHandler");

    let dest_path = json3["path"].as_str().unwrap();
    assert!(dest_path.starts_with("assembled/") && dest_path.ends_with(".bin"));
    let assembled = fs::read_to_string(tmp.path().join(dest_path)).unwrap();
    assert_eq!(assembled, "START-MIDDLE-END");

    // Replaying a completed parallel chunk returns 409 Conflict without replacing the file.
    app.post("/api/upload")
        .header("accept", "application/json")
        .form(json!({
            "dzuuid": "dz-http-1",
            "dzchunkindex": "0",
            "dztotalchunkcount": "3",
        }))
        .attach("file", Attachment::from_data(b"REPLAY".to_vec(), "report.txt"))
        .await
        .assert_status(409);
}

#[tokio::test]
async fn content_range_sequential_upload_and_overlap_rejection_over_http() {
    let tmp = TempDir::new().unwrap();
    let app = build_app(
        tmp.path(),
        &[
            ("CHUNK_UPLOAD_USE_SESSION", "false"),
            ("CHUNK_UPLOAD_USE_BROWSER", "false"),
        ],
    );

    // Chunk 1: bytes 0-4/10
    let res1 = app
        .post("/api/upload")
        .header("accept", "application/json")
        .header("Content-Range", "bytes 0-4/10")
        .attach("file", Attachment::from_data(b"HELLO".to_vec(), "range.txt"))
        .await;
    res1.assert_ok();
    assert_eq!(res1.json(), json!({"done": 40, "status": true}));

    // Overlapping chunk 2: bytes 3-7/10 rejected with 400
    let res_bad = app
        .post("/api/upload")
        .header("accept", "application/json")
        .header("Content-Range", "bytes 3-7/10")
        .attach("file", Attachment::from_data(b"LO123".to_vec(), "range.txt"))
        .await;
    res_bad.assert_status(400);

    // Contiguous chunk 2: bytes 5-9/10 finishes
    let res2 = app
        .post("/api/upload")
        .header("accept", "application/json")
        .header("Content-Range", "bytes 5-9/10")
        .attach("file", Attachment::from_data(b"WORLD".to_vec(), "range.txt"))
        .await;
    res2.assert_ok();
    let json2: Value = res2.json();
    assert_eq!(json2["finished"], true);
    assert_eq!(json2["size"], 10);

    let dest_path = json2["path"].as_str().unwrap();
    let assembled = fs::read_to_string(tmp.path().join(dest_path)).unwrap();
    assert_eq!(assembled, "HELLOWORLD");
}

#[tokio::test]
async fn resumable_test_chunk_probe_and_missing_file_handling() {
    let tmp = TempDir::new().unwrap();
    let app = build_app(
        tmp.path(),
        &[
            ("CHUNK_UPLOAD_USE_SESSION", "false"),
            ("CHUNK_UPLOAD_USE_BROWSER", "false"),
        ],
    );

    // Missing file returns 400
    app.post("/api/upload")
        .header("accept", "application/json")
        .await
        .assert_status(400);

    // GET probe before chunk 1 exists -> 404
    let probe_url = "/api/upload?resumableIdentifier=res-probe&resumableChunkNumber=1&resumableTotalChunks=2";
    app.get(probe_url).await.assert_status(404);

    // Upload chunk 1
    app.post("/api/upload")
        .header("accept", "application/json")
        .form(json!({
            "resumableIdentifier": "res-probe",
            "resumableChunkNumber": "1",
            "resumableTotalChunks": "2",
        }))
        .attach("file", Attachment::from_data(b"AAA".to_vec(), "sample.txt"))
        .await
        .assert_ok();

    // GET probe after chunk 1 exists -> 200
    app.get(probe_url).await.assert_ok();

    // Upload chunk 2 -> assembled
    let res2 = app
        .post("/api/upload")
        .header("accept", "application/json")
        .form(json!({
            "resumableIdentifier": "res-probe",
            "resumableChunkNumber": "2",
            "resumableTotalChunks": "2",
        }))
        .attach("file", Attachment::from_data(b"BBB".to_vec(), "sample.txt"))
        .await;
    res2.assert_ok();
    let res2_json: Value = res2.json();
    let dest_path = res2_json["path"].as_str().unwrap();
    assert_eq!(fs::read_to_string(tmp.path().join(dest_path)).unwrap(), "AAABBB");

    // Custom-scoped POST + percent-encoded GET test_chunk_from_request share the same storage key.
    let encoded_probe = "/api/scoped-upload?resumableIdentifier=scoped-1&resumableChunkNumber=1&resumableTotalChunks=2&resumableFilename=my%20report%20%281%29.pdf";
    app.get(encoded_probe).await.assert_status(404);

    app.post("/api/scoped-upload")
        .header("accept", "application/json")
        .form(json!({
            "resumableIdentifier": "scoped-1",
            "resumableChunkNumber": "1",
            "resumableTotalChunks": "2",
        }))
        .attach(
            "file",
            Attachment::from_data(b"PART1".to_vec(), "my report (1).pdf"),
        )
        .await
        .assert_ok();

    app.get(encoded_probe).await.assert_ok();
}

#[tokio::test]
async fn clear_chunks_command_and_scheduler_registration_match_php() {
    let tmp = TempDir::new().unwrap();
    let app = build_app(tmp.path(), &[]);

    // Verify scheduler registers uploads:clear with cron "25 * * * *".
    let sched_out = app.command("schedule:list --json").await;
    sched_out.assert_successful();
    let sched_json: Value = serde_json::from_str(sched_out.output()).unwrap();
    let tasks = sched_json.as_array().unwrap();
    assert!(
        tasks.iter().any(|t| {
            t["command"].as_str().is_some_and(|c| c.contains("uploads:clear"))
                && t["expression"].as_str() == Some("25 * * * *")
        }),
        "expected uploads:clear scheduled at 25 * * * *, got: {sched_json}"
    );

    // Empty chunks directory reports "Chunks: no old files".
    fs::create_dir_all(tmp.path().join("chunks")).unwrap();
    app.command("uploads:clear")
        .await
        .assert_successful()
        .assert_error_output_contains("Chunks: no old files");

    // Populate mixed stale/fresh/non-part tree matching PHP fixture.
    let now = SystemTime::now();
    let old = now.checked_sub(Duration::from_secs(4 * 3600)).unwrap();

    let create_file = |rel: &str, mtime: SystemTime| {
        let abs = tmp.path().join(rel);
        fs::create_dir_all(abs.parent().unwrap()).unwrap();
        fs::write(&abs, rel.as_bytes()).unwrap();
        fs::File::options()
            .write(true)
            .open(&abs)
            .unwrap()
            .set_modified(mtime)
            .unwrap();
    };

    create_file("chunks/dead/uploadone/expired.part", old);
    create_file("chunks/fres/huploadnow/recent.part", now);
    create_file("chunks/fres/huploadnow/recent.txt", now);
    fs::create_dir_all(tmp.path().join("chunks/manual-empty/inner-empty")).unwrap();
    create_file("chunks/stal/ekeepdir/expired.part", old);
    create_file("chunks/stal/ekeepdir/keep.txt", old);
    fs::create_dir_all(tmp.path().join("chunks/standalone-empty")).unwrap();
    // File outside chunks/ must never be touched
    create_file("outside/old.part", old);

    app.command("uploads:clear")
        .await
        .assert_successful()
        .assert_error_output_contains("Chunks: cleared 2 files");

    assert!(!tmp.path().join("chunks/dead/uploadone/expired.part").exists());
    assert!(tmp.path().join("chunks/fres/huploadnow/recent.part").exists());
    assert!(tmp.path().join("chunks/fres/huploadnow/recent.txt").exists());
    assert!(tmp.path().join("chunks/manual-empty/inner-empty").exists());
    assert!(!tmp.path().join("chunks/stal/ekeepdir/expired.part").exists());
    assert!(tmp.path().join("chunks/stal/ekeepdir/keep.txt").exists());
    assert!(tmp.path().join("chunks/standalone-empty").exists());
    assert!(tmp.path().join("outside/old.part").exists());

    // When schedule disabled, uploads:clear is NOT registered on the scheduler.
    let tmp_disabled = TempDir::new().unwrap();
    let app_disabled = build_app(
        tmp_disabled.path(),
        &[("CHUNK_UPLOAD_CLEAR_SCHEDULE_ENABLED", "false")],
    );
    let sched_disabled = app_disabled.command("schedule:list --json").await;
    sched_disabled.assert_successful();
    let tasks_disabled: Value = serde_json::from_str(sched_disabled.output()).unwrap();
    assert!(
        !tasks_disabled
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t["command"].as_str().is_some_and(|c| c.contains("uploads:clear"))),
        "uploads:clear should not be scheduled when disabled"
    );
}

#[tokio::test]
async fn adapter_enforces_prewrite_parallel_budget_manifest_and_single_limits() {
    let tmp = TempDir::new().unwrap();
    let app = build_app(
        tmp.path(),
        &[
            ("CHUNK_UPLOAD_USE_SESSION", "false"),
            ("CHUNK_UPLOAD_USE_BROWSER", "false"),
            ("CHUNK_UPLOAD_MAX_CHUNK_SIZE", "10"),
            ("CHUNK_UPLOAD_MAX_SINGLE_FILE_SIZE", "8"),
            ("CHUNK_UPLOAD_MAX_TOTAL_SIZE", "15"),
            ("CHUNK_UPLOAD_MAX_CHUNK_COUNT", "3"),
        ],
    );

    // 1. Malformed Content-Range is rejected with 400 (never falls through to Single).
    app.post("/api/upload")
        .header("accept", "application/json")
        .header("Content-Range", "bytes 0-3/10 garbage")
        .attach("file", Attachment::from_data(b"1234".to_vec(), "bad.txt"))
        .await
        .assert_status(400);

    // 2. Single upload exceeding max_single_file_size (8) returns 413.
    app.post("/api/upload")
        .header("accept", "application/json")
        .attach("file", Attachment::from_data(vec![b'x'; 9], "big-single.bin"))
        .await
        .assert_status(413);

    // 3. Two Single uploads with identical client filename receive distinct destinations.
    let s1: Value = app
        .post("/api/upload")
        .header("accept", "application/json")
        .attach("file", Attachment::from_data(b"first".to_vec(), "dup.txt"))
        .await
        .json();
    let s2: Value = app
        .post("/api/upload")
        .header("accept", "application/json")
        .attach("file", Attachment::from_data(b"second".to_vec(), "dup.txt"))
        .await
        .json();
    assert_ne!(s1["path"], s2["path"]);
    assert_eq!(
        fs::read_to_string(tmp.path().join(s1["path"].as_str().unwrap())).unwrap(),
        "first"
    );
    assert_eq!(
        fs::read_to_string(tmp.path().join(s2["path"].as_str().unwrap())).unwrap(),
        "second"
    );

    // 4. Parallel upload pre-write total quota budget rejects part 2 before publishing it.
    app.post("/api/upload")
        .header("accept", "application/json")
        .form(json!({
            "dzuuid": "disk-budget",
            "dzchunkindex": "0",
            "dztotalchunkcount": "3",
        }))
        .attach("file", Attachment::from_data(vec![b'a'; 10], "budget.bin"))
        .await
        .assert_ok();

    app.post("/api/upload")
        .header("accept", "application/json")
        .form(json!({
            "dzuuid": "disk-budget",
            "dzchunkindex": "1",
            "dztotalchunkcount": "3",
        }))
        .attach("file", Attachment::from_data(vec![b'b'; 6], "budget.bin"))
        .await
        .assert_status(413);

    // 5. Lowering dztotalchunkcount mid-upload is rejected with 400.
    app.post("/api/upload")
        .header("accept", "application/json")
        .form(json!({
            "dzuuid": "disk-budget",
            "dzchunkindex": "1",
            "dztotalchunkcount": "2",
        }))
        .attach("file", Attachment::from_data(b"bb".to_vec(), "budget.bin"))
        .await
        .assert_status(400);

    // 6. Out-of-order sequential indexed Plupload chunk (jumping to chunk 1 of 2) returns 400.
    app.post("/api/upload")
        .header("accept", "application/json")
        .form(json!({
            "chunk": "1",
            "chunks": "2",
        }))
        .attach("file", Attachment::from_data(b"tail".to_vec(), "seq.bin"))
        .await
        .assert_status(400);
}

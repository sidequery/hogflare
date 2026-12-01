mod helpers;

use chrono::Utc;
use helpers::{spawn_app_with_options, spawn_pipeline_stub};
use reqwest::{Client, RequestBuilder, StatusCode};
use serde_json::{json, Value};
use std::{error::Error, time::Duration};
use tokio::process::Command;

const ID: &str = "019a0000-0000-7000-8000-00000000000a";
const OTHER_ID: &str = "019a0000-0000-7000-8000-00000000000b";
const REQUEST_ID: &str = "019a0000-0000-7000-8000-0000000000cc";

fn request(client: &Client, url: &str, key: &str, attempt: u8) -> RequestBuilder {
    client
        .post(url)
        .bearer_auth(key)
        .header("user-agent", "hogflare-conformance")
        .header("content-type", "application/json")
        .header("posthog-request-id", REQUEST_ID)
        .header("posthog-sdk-info", "posthog-fixture/1.0")
        .header("posthog-attempt", attempt.to_string())
        .header("posthog-request-timestamp", Utc::now().to_rfc3339())
}

fn event(id: &str) -> Value {
    json!({"uuid":id,"event":"checkout","distinct_id":"user-a",
        "timestamp":"2026-10-24T01:02:03.123Z",
        "options":{"disable_skew_correction":true}, "session_id":"session-a"})
}

fn batch(items: Vec<Value>) -> Value {
    json!({"created_at":Utc::now(),"batch":items})
}

#[tokio::test]
async fn accepts_all_sdk_compressions_and_negotiates_a_gzipped_response(
) -> Result<(), Box<dyn Error>> {
    use flate2::{
        read::GzDecoder,
        write::{GzEncoder, ZlibEncoder},
        Compression,
    };
    use std::io::{Read, Write};
    let (endpoint, mut rows, pipeline) = spawn_pipeline_stub().await?;
    let (addr, app) =
        spawn_app_with_options(endpoint, Some("phc_test".into()), None, None, None).await?;
    let url = format!("http://{addr}/i/v1/analytics/events");
    let input = serde_json::to_vec(&batch(vec![event(ID)]))?;
    let mut gzip = GzEncoder::new(Vec::new(), Compression::default());
    gzip.write_all(&input)?;
    let mut deflate = ZlibEncoder::new(Vec::new(), Compression::default());
    deflate.write_all(&input)?;
    let mut brotli = brotli::CompressorWriter::new(Vec::new(), 4096, 3, 20);
    brotli.write_all(&input)?;
    let zstd =
        ruzstd::encoding::compress_to_vec(&input[..], ruzstd::encoding::CompressionLevel::Fastest);
    for (codec, encoded) in [
        ("gzip", gzip.finish()?),
        ("deflate", deflate.finish()?),
        ("br", brotli.into_inner()),
        ("zstd", zstd),
    ] {
        let response = request(&Client::new(), &url, "phc_test", 1)
            .header("content-encoding", codec)
            .header("accept-encoding", "gzip")
            .body(encoded)
            .send()
            .await?;
        assert_eq!(response.status(), StatusCode::OK, "{codec}");
        assert_eq!(response.headers()["content-encoding"], "gzip");
        let bytes = response.bytes().await?;
        let mut uncompressed = Vec::new();
        GzDecoder::new(&bytes[..]).read_to_end(&mut uncompressed)?;
        assert_eq!(
            serde_json::from_slice::<Value>(&uncompressed)?["results"][ID]["result"],
            "ok"
        );
        assert_eq!(helpers::wait_for_events(&mut rows).await?[0]["uuid"], ID);
    }
    app.abort();
    pipeline.abort();
    Ok(())
}

#[tokio::test]
async fn wire_contract_preserves_ids_and_returns_individual_dispositions(
) -> Result<(), Box<dyn Error>> {
    let (endpoint, mut rows, pipeline) = spawn_pipeline_stub().await?;
    let (addr, app) =
        spawn_app_with_options(endpoint, Some("phc_test".into()), None, None, None).await?;
    let url = format!("http://{addr}/i/v1/analytics/events");
    let client = Client::new();
    let mut invalid = event(OTHER_ID);
    invalid["properties"] = Value::Null;
    let body = batch(vec![event(ID), event(&ID.to_uppercase()), invalid]);
    let response = request(&client, &url, "phc_test", 1)
        .json(&body)
        .send()
        .await?;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["posthog-request-id"], REQUEST_ID);
    let results = response.json::<Value>().await?;
    assert_eq!(
        results["results"][ID],
        json!({"result":"ok","duplicates_dropped":1})
    );
    assert_eq!(
        results["results"][OTHER_ID],
        json!({"result":"drop","details":"malformed_event_properties"})
    );
    let first = rows.recv().await.unwrap();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0]["uuid"], ID);
    assert_eq!(first[0]["properties"]["$lib"], "posthog-fixture");
    assert_eq!(first[0]["properties"]["$lib_version"], "1.0");
    assert_eq!(first[0]["properties"]["$session_id"], "session-a");
    assert_eq!(first[0]["timestamp"], "2026-10-24T01:02:03.123Z");
    let retry = request(&client, &url, "phc_test", 2)
        .json(&batch(vec![event(ID)]))
        .send()
        .await?;
    assert_eq!(retry.status(), StatusCode::OK);
    assert_eq!(rows.recv().await.unwrap()[0]["uuid"], ID);
    app.abort();
    pipeline.abort();
    Ok(())
}

#[tokio::test]
async fn request_rejection_is_atomic_and_unknown_project_cannot_write() -> Result<(), Box<dyn Error>>
{
    let (endpoint, mut rows, pipeline) = spawn_pipeline_stub().await?;
    let (addr, app) =
        spawn_app_with_options(endpoint, Some("phc_test".into()), None, None, None).await?;
    let client = Client::new();
    let url = format!("http://{addr}/i/v1/analytics/events");
    let bad = batch(vec![event(ID), event("not-a-uuid")]);
    let response = request(&client, &url, "phc_test", 1)
        .json(&bad)
        .send()
        .await?;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        response.json::<Value>().await?["error"],
        "invalid_event_uuid"
    );
    let good = batch(vec![event(ID)]);
    let wrong_project = request(&client, &url, "phc_other", 1)
        .json(&good)
        .send()
        .await?;
    assert_eq!(
        wrong_project.json::<Value>().await?["results"][ID]["result"],
        "ok"
    );
    let ai_url = format!("http://{addr}/i/v1/ai/events");
    let misrouted = request(&client, &ai_url, "phc_test", 1)
        .json(&good)
        .send()
        .await?;
    assert_eq!(
        misrouted.json::<Value>().await?["results"][ID]["details"],
        "misrouted_event"
    );
    assert!(rows.try_recv().is_err());
    let preflight = client
        .request(reqwest::Method::OPTIONS, &url)
        .header("Origin", "https://customer.example")
        .header("Access-Control-Request-Method", "POST")
        .header(
            "Access-Control-Request-Headers",
            "content-type, authorization",
        )
        .send()
        .await?;
    assert_eq!(preflight.status(), StatusCode::NO_CONTENT);
    assert_eq!(
        preflight.headers()["Access-Control-Allow-Origin"],
        "https://customer.example"
    );
    assert_eq!(
        preflight.headers()["Access-Control-Allow-Headers"],
        "content-type, authorization"
    );
    app.abort();
    pipeline.abort();
    Ok(())
}

#[tokio::test]
async fn pipeline_failure_only_retries_valid_events_and_recovers_with_their_original_ids(
) -> Result<(), Box<dyn Error>> {
    use axum::{extract::State, routing::post, Json, Router};
    use hogflare::pipeline::PipelineClient;
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    };
    use tokio::{net::TcpListener, sync::mpsc};
    let ready = Arc::new(AtomicBool::new(false));
    let (events, mut received) = mpsc::channel::<Vec<Value>>(1);
    let sink = Router::new()
        .route(
            "/",
            post(
                |State((ready, events)): State<(Arc<AtomicBool>, mpsc::Sender<Vec<Value>>)>,
                 Json(rows): Json<Vec<Value>>| async move {
                    if !ready.load(Ordering::SeqCst) {
                        return StatusCode::SERVICE_UNAVAILABLE;
                    }
                    events.send(rows).await.unwrap();
                    StatusCode::OK
                },
            ),
        )
        .with_state((ready.clone(), events));
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}", listener.local_addr()?).parse()?;
    let sink = tokio::spawn(async move { axum::serve(listener, sink).await });
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}/i/v1/analytics/events", listener.local_addr()?);
    let pipeline = Arc::new(PipelineClient::new_without_retries(
        endpoint,
        None,
        Duration::from_secs(2),
    )?);
    let app = tokio::spawn(hogflare::serve(listener, pipeline));
    let client = Client::new();
    let mut invalid = event(OTHER_ID);
    invalid["timestamp"] = json!("invalid");
    let response = request(&client, &url, "phc_test", 1)
        .json(&batch(vec![invalid, event(ID)]))
        .send()
        .await?;
    let results = response.json::<Value>().await?;
    assert_eq!(
        results["results"][OTHER_ID],
        json!({"result":"drop","details":"invalid_event_timestamp"})
    );
    assert_eq!(
        results["results"][ID],
        json!({"result":"retry","details":"not_persisted"})
    );
    ready.store(true, Ordering::SeqCst);
    let response = request(&client, &url, "phc_test", 2)
        .json(&batch(vec![event(ID)]))
        .send()
        .await?;
    assert_eq!(
        response.json::<Value>().await?["results"][ID]["result"],
        "ok"
    );
    assert_eq!(
        helpers::wait_for_events(&mut received).await?[0]["uuid"],
        ID
    );
    app.abort();
    sink.abort();
    Ok(())
}

#[tokio::test]
async fn current_node_sdk_captures_on_both_v1_endpoints() -> Result<(), Box<dyn Error>> {
    let (endpoint, mut pipeline_rx, pipeline) = spawn_pipeline_stub().await?;
    let (addr, app) =
        spawn_app_with_options(endpoint, Some("phc_sdk_v6".into()), None, None, None).await?;
    let output = Command::new("bun")
        .arg("run")
        .arg("posthog_node_v6_capture.js")
        .current_dir("tests/js_client")
        .env("HOGFLARE_HOST", format!("http://{addr}"))
        .output()
        .await?;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let rows = helpers::collect_events_until(&mut pipeline_rx, 2, Duration::from_secs(6)).await?;
    assert!(
        rows.iter()
            .any(|event| event["event"] == "checkout_completed"
                && event["properties"]["total"] == 42
                && event["uuid"] == "019a0000-0000-7000-8000-000000000001"),
        "{rows:?}"
    );
    assert!(
        rows.iter().any(|event| event["event"] == "$ai_generation"
            && event["properties"]["$ai_model"] == "test-model"
            && event["uuid"] == "019a0000-0000-7000-8000-000000000002"),
        "{rows:?}"
    );
    app.abort();
    pipeline.abort();
    Ok(())
}

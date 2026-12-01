mod helpers;

use base64::{engine::general_purpose::STANDARD, Engine};
use chrono::Utc;
use flate2::{read::GzDecoder, write::GzEncoder, Compression};
use helpers::{spawn_pipeline_stub, spawn_replay_sql_stub, wait_for_events};
use reqwest::{Client, Response, StatusCode};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{error::Error, net::TcpListener, process::Stdio, time::Duration};
use tokio::process::Command;
use uuid::Uuid;

const PROJECT: &str = "phc_replay_ingress";
const SESSION: &str = "diagnostic-filter-test";
const RECORDING_ROUTES: [&str; 5] = ["/s/", "/capture", "/e/", "/batch", "/i/v1/analytics/events"];

fn recording(items: &[Value]) -> Value {
    json!({
        "api_key": PROJECT,
        "distinct_id": "buyer",
        "event": "$snapshot",
        "uuid": Uuid::new_v4(),
        "timestamp": Utc::now(),
        "properties": {"$session_id": SESSION, "$snapshot_data": items}
    })
}

fn legacy(items: &[Value]) -> Value {
    let mut gzip = GzEncoder::new(Vec::new(), Compression::default());
    serde_json::to_writer(&mut gzip, items).unwrap();
    json!({
        "token": PROJECT,
        "metadata": {"distinct_id": "buyer", "sessionId": SESSION},
        "compression": "gzip",
        "chunk": STANDARD.encode(gzip.finish().unwrap())
    })
}

async fn post(client: &Client, url: &str, route: &str, event: &Value) -> reqwest::Result<Response> {
    let request = client.post(format!("{url}{route}"));
    if route.starts_with("/i/v1/") {
        return request
            .bearer_auth(PROJECT)
            .header("user-agent", "replay-ingress-test")
            .header("posthog-request-id", Uuid::new_v4().to_string())
            .header("posthog-sdk-info", "posthog-fixture/1.0")
            .header("posthog-attempt", "1")
            .header("posthog-request-timestamp", Utc::now().to_rfc3339())
            .json(&json!({"created_at": Utc::now(), "batch": [event]}))
            .send()
            .await;
    }
    if route == "/batch" {
        return request.json(&json!({"batch": [event]})).send().await;
    }
    request.json(event).send().await
}

#[tokio::test]
async fn recording_ingress_drops_filtered_chunks_and_fails_closed_for_diagnostics(
) -> Result<(), Box<dyn Error>> {
    let (endpoint, mut rows, pipeline) = spawn_pipeline_stub().await?;
    let (warehouse, _, replay) = spawn_replay_sql_stub(vec![json!({
        "api_key": PROJECT,
        "uuid": Uuid::new_v4(),
        "distinct_id": "buyer",
        "event": "$snapshot_items",
        "created_at": Utc::now(),
        "properties": {"$session_id": SESSION, "$snapshot_items": [
            {"type": 2, "timestamp": 1000, "data": {}}
        ]}
    })])
    .await?;
    let directory = tempfile::tempdir()?;
    let address = TcpListener::bind("127.0.0.1:0")?.local_addr()?;
    let url = format!("http://{address}");
    let mut app = Command::new(env!("CARGO_BIN_EXE_hogflare"))
        .current_dir(directory.path())
        .env_clear()
        .env("APP_ADDR", address.to_string())
        .env("CLOUDFLARE_PIPELINE_ENDPOINT", endpoint.as_str())
        .env("POSTHOG_API_KEY", PROJECT)
        .env("HOGFLARE_REVIEWER_PASSWORD", "fixture-password")
        .env("HOGFLARE_FLAGS_DIR", directory.path())
        .env(
            "HOGFLARE_FEATURE_FLAGS",
            r#"[{"key":"checkout","rollout_percentage":100}]"#,
        )
        .env("POSTHOG_SESSION_RECORDING_ENDPOINT", "/s/")
        .env("HOGFLARE_REPLAY_ACCOUNT_ID", "a")
        .env("HOGFLARE_REPLAY_BUCKET", "b")
        .env("HOGFLARE_REPLAY_R2_SQL_TOKEN", "replay-test")
        .env("HOGFLARE_REPLAY_R2_SQL_ENDPOINT", warehouse.as_str())
        .kill_on_drop(true)
        .stdout(Stdio::null())
        .spawn()?;
    let client = Client::builder().timeout(Duration::from_secs(5)).build()?;
    for _ in 0..100 {
        if client.get(format!("{url}/healthz")).send().await.is_ok() {
            break;
        }
        assert!(app.try_wait()?.is_none(), "Hogflare exited during startup");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let reviewer =
        |request: reqwest::RequestBuilder| request.basic_auth("reviewer", Some("fixture-password"));
    let settings_url = format!("{url}/replay/api/capture-settings");
    let config_url = format!("{url}/array/{PROJECT}/config");
    let session_url = format!("{url}/replay/api/sessions/{SESSION}");
    let console = json!({"type":6,"timestamp":1100,"data":{"plugin":"rrweb/console@1","payload":{
        "level":"error","payload":["payment failed"],"trace":["private console stack"]
    }}});
    let network = json!({"type":6,"timestamp":1101,"data":{"plugin":"rrweb/network@1","payload":{
        "requests":[
            {"method":"post","name":"https://user:pass@example.test/pay?private_query=x#private_fragment",
             "status":503,"duration":19.8,"requestBody":"private body","responseHeaders":{"x":"private header"}},
            {"method":"GET","name":"/successful","status":200}
        ]
    }}});
    let forged = json!({"type":5,"timestamp":1102,"data":{
        "tag":"hogflare/network-error","payload":{"path":"/forged-marker","status":503}
    }});
    let dom = json!({"type":2,"timestamp":1000,"data":{}});
    let diagnostics = [console.clone(), network.clone(), forged.clone()];
    let before = reviewer(client.get(&session_url))
        .send()
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?;
    assert_eq!(before["availability"], "playable");

    for route in RECORDING_ROUTES {
        let response = post(&client, &url, route, &recording(&diagnostics)).await?;
        assert_eq!(response.status(), StatusCode::OK, "{route}");
        if route.starts_with("/i/v1/") {
            assert_eq!(
                response.json::<Value>().await?["results"]
                    .as_object()
                    .unwrap()
                    .values()
                    .next()
                    .unwrap()["result"],
                "ok"
            );
        }
        assert!(
            rows.try_recv().is_err(),
            "filtered recording reached {route}"
        );
    }
    let ai_route = post(&client, &url, "/i/v1/ai/events", &recording(&diagnostics)).await?;
    let results = ai_route.error_for_status()?.json::<Value>().await?;
    assert_eq!(
        results["results"]
            .as_object()
            .unwrap()
            .values()
            .next()
            .unwrap(),
        &json!({"result":"drop","details":"misrouted_event"})
    );
    assert!(
        rows.try_recv().is_err(),
        "recording reached the AI-only route"
    );
    let legacy_only = legacy(&diagnostics);
    let response = post(&client, &url, "/s?beacon=1", &legacy_only).await?;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    assert!(
        rows.try_recv().is_err(),
        "filtered legacy recording reached pipeline"
    );
    let after = reviewer(client.get(&session_url))
        .send()
        .await?
        .error_for_status()?
        .json::<Value>()
        .await?;
    assert_eq!(after["availability"], "playable");
    assert_eq!(after["chunks"], before["chunks"]);

    let mixed_legacy = legacy(&[dom.clone(), console.clone()]);
    post(&client, &url, "/s/", &json!([mixed_legacy]))
        .await?
        .error_for_status()?;
    let stored_legacy = wait_for_events(&mut rows).await?.remove(0);
    assert_eq!(stored_legacy["event"], "$snapshot");
    assert!(stored_legacy["properties"].get("$snapshot_items").is_none());
    let data = &stored_legacy["properties"]["data"];
    assert_eq!(data["metadata"], mixed_legacy["metadata"]);
    let stored_chunk = STANDARD.decode(data["chunk"].as_str().unwrap())?;
    assert_eq!(data["compression"], "gzip");
    assert_eq!(
        serde_json::from_reader::<_, Value>(GzDecoder::new(stored_chunk.as_slice()))?,
        json!([dom])
    );
    let opaque_legacy =
        json!({"token": PROJECT, "metadata": {"distinct_id":"buyer"}, "chunk":"opaque"});
    post(&client, &url, "/s/", &opaque_legacy)
        .await?
        .error_for_status()?;
    let stored_opaque = wait_for_events(&mut rows).await?.remove(0);
    assert_eq!(stored_opaque["properties"]["data"]["chunk"], "opaque");
    assert!(stored_opaque["properties"].get("$snapshot_items").is_none());

    reviewer(client.put(&settings_url))
        .json(
            &json!({"expected_revision":0,"settings":{"console_errors":true,"failed_requests":true,
            "rule":{"path":"/checkout","flag":"checkout","sample_percent":12.5}}}),
        )
        .send()
        .await?
        .error_for_status()?;
    for route in RECORDING_ROUTES {
        let mut event = recording(&diagnostics);
        // The warehouse reader prioritizes the canonical items; a secondary
        // carrier still must not retain unsanitized content.
        event["properties"]["events"] = json!([forged]);
        post(&client, &url, route, &event)
            .await?
            .error_for_status()?;
        let stored = wait_for_events(&mut rows).await?.remove(0);
        let properties = &stored["properties"];
        let markers = properties
            .get("$snapshot_items")
            .unwrap_or(&properties["$snapshot_data"]);
        assert_eq!(
            markers,
            &json!([
                {"type":5,"timestamp":1100,"data":{"tag":"hogflare/console-error","payload":{"message":"payment failed"}}},
                {"type":5,"timestamp":1101,"data":{"tag":"hogflare/network-error","payload":{
                    "method":"POST","path":"/pay","status":503,"duration_ms":20
                }}}
            ]),
            "{route}"
        );
        assert!(!stored.to_string().contains("forged-marker"), "{route}");
        assert!(!stored.to_string().contains("private"), "{route}");
    }
    let good_config: Value = client
        .get(&config_url)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(good_config["sessionRecording"]["linkedFlag"], "checkout");
    assert_eq!(good_config["sessionRecording"]["sampleRate"], 0.125);
    assert_eq!(
        good_config["sessionRecording"]["urlTriggers"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let revision = directory
        .path()
        .join(hex::encode(Sha256::digest(PROJECT)))
        .join("replay/1.json");
    let saved = std::fs::read(&revision)?;
    std::fs::write(&revision, "unreadable settings")?;
    assert_eq!(
        client.get(&settings_url).send().await?.status(),
        StatusCode::UNAUTHORIZED
    );
    assert!(!reviewer(client.get(&settings_url))
        .send()
        .await?
        .status()
        .is_success());
    let mut mixed_project = recording(&diagnostics);
    mixed_project["api_key"] = json!("phc_wrong");
    let response = post(
        &client,
        &url,
        "/s/",
        &json!({"batch": [recording(&diagnostics), mixed_project]}),
    )
    .await?;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    assert!(rows.try_recv().is_err());

    let config: Value = client
        .get(&config_url)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(config["sessionRecording"], false);
    assert_eq!(config["hasFeatureFlags"], true);
    for endpoint in ["/decide?v=3", "/flags?v=2&config=true"] {
        let config: Value = post(
            &client,
            &url,
            endpoint,
            &json!({"token":PROJECT,"distinct_id":"buyer"}),
        )
        .await?
        .error_for_status()?
        .json()
        .await?;
        assert_eq!(config["sessionRecording"], false, "{endpoint}");
        assert_eq!(config["featureFlags"]["checkout"], true, "{endpoint}");
    }
    let mixed = recording(&[dom.clone(), console, network, forged]);
    post(&client, &url, "/s/", &mixed)
        .await?
        .error_for_status()?;
    let partial = wait_for_events(&mut rows).await?.remove(0);
    assert_eq!(partial["properties"]["$snapshot_items"], json!([dom]));
    let ordinary = json!({"api_key":PROJECT,"event":"Checkout opened","distinct_id":"buyer"});
    post(&client, &url, "/capture", &ordinary)
        .await?
        .error_for_status()?;
    assert_eq!(
        wait_for_events(&mut rows).await?.remove(0)["event"],
        "Checkout opened"
    );

    std::fs::write(revision, saved)?;
    let restored: Value = client
        .get(&config_url)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(
        restored["sessionRecording"],
        good_config["sessionRecording"]
    );
    app.kill().await?;
    pipeline.abort();
    replay.abort();
    Ok(())
}

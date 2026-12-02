#[path = "helpers/mod.rs"]
mod helpers;
#[path = "helpers/alert_worker.rs"]
mod alert_worker;
#[path = "helpers/lifecycle_worker.rs"]
mod lifecycle_worker;
#[path = "helpers/query_worker.rs"]
mod query_worker;

use helpers::spawn_pipeline_stub;
use reqwest::{Client, StatusCode};
use serde::Deserialize;
use serde_json::{json, Value};
use std::fs;
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;
use tempfile::TempDir;
use tokio::process::{Child, Command};

const PROJECT: &str = "phc_workerd_test";
const PASSWORD: &str = "worker-reviewer-test";
const FLAGS_SECRET: &str = "phx_worker_flag_definitions_test";
const OPERATOR: &str = "worker-operator-test";
// Wrangler starts several listeners and uses a local Worker registry during startup.
static WRANGLER_TEST: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[derive(Debug, Deserialize)]
struct PersonDebugResponse {
    canonical_id: String,
    record: Option<Value>,
}

struct WranglerDev {
    child: Child,
    stdout_path: PathBuf,
    stderr_path: PathBuf,
}

impl WranglerDev {
    fn logs(&self) -> String {
        let stdout = read_log(&self.stdout_path);
        let stderr = read_log(&self.stderr_path);
        format!("wrangler stdout:\n{stdout}\nwrangler stderr:\n{stderr}")
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn worker_persists_identity_insights_and_flag_revisions(
) -> Result<(), Box<dyn std::error::Error>> {
    let _runtime = WRANGLER_TEST.lock().await;
    let (pipeline_endpoint, _pipeline_rx, pipeline_handle) = spawn_pipeline_stub().await?;

    let port = reserve_port()?;
    let temp_dir = TempDir::new()?;
    let debug_token = "debug-test-token";

    let config_path =
        write_wrangler_config(temp_dir.path(), &pipeline_endpoint.to_string(), debug_token)?;
    patch_worker_bundle()?;

    let mut wrangler = spawn_wrangler_dev(&config_path, port, temp_dir.path())?;
    wait_for_health(port, &mut wrangler).await?;

    let client = Client::builder().timeout(Duration::from_secs(5)).build()?;
    let base_url = format!("http://127.0.0.1:{port}");

    // identify with $set and $set_once
    client
        .post(format!("{base_url}/identify"))
        .json(&json!({
            "api_key": PROJECT,
            "distinct_id": "person-1",
            "properties": {
                "$set": { "email": "person1@example.com" },
                "$set_once": { "created_at": "2024-01-01" }
            }
        }))
        .send()
        .await?
        .error_for_status()?;

    let snapshot = fetch_person(&client, &base_url, debug_token, "person-1").await?;
    assert_eq!(snapshot.canonical_id, "person-1");
    let record = snapshot.record.expect("expected person record");
    assert_eq!(record["properties"]["email"], "person1@example.com");
    assert_eq!(record["properties_set_once"]["created_at"], "2024-01-01");

    // capture with $set
    client
        .post(format!("{base_url}/capture"))
        .json(&json!({
            "api_key": PROJECT,
            "event": "plan-upgrade",
            "distinct_id": "person-1",
            "properties": {
                "$set": { "plan": "pro" }
            }
        }))
        .send()
        .await?
        .error_for_status()?;

    let snapshot = fetch_person(&client, &base_url, debug_token, "person-1").await?;
    let record = snapshot.record.expect("expected person record");
    assert_eq!(record["properties"]["plan"], "pro");

    // alias anon -> person-1
    client
        .post(format!("{base_url}/alias"))
        .json(&json!({
            "api_key": PROJECT,
            "distinct_id": "person-1",
            "alias": "anon-1"
        }))
        .send()
        .await?
        .error_for_status()?;

    let alias_snapshot = fetch_person(&client, &base_url, debug_token, "anon-1").await?;
    assert_eq!(alias_snapshot.canonical_id, "person-1");

    // anon capture followed by identify with $anon_distinct_id should keep the anon person id
    client
        .post(format!("{base_url}/capture"))
        .json(&json!({
            "api_key": PROJECT,
            "event": "anon-start",
            "distinct_id": "anon-existing",
            "properties": {
                "$set": { "initial_referrer": "adwords" },
                "$set_once": { "first_seen_source": "landing" }
            }
        }))
        .send()
        .await?
        .error_for_status()?;

    let anon_snapshot = fetch_person(&client, &base_url, debug_token, "anon-existing").await?;
    assert_eq!(anon_snapshot.canonical_id, "anon-existing");
    let anon_record = anon_snapshot.record.expect("expected anon person record");
    let anon_uuid = anon_record["uuid"]
        .as_str()
        .expect("anon record should have uuid")
        .to_string();
    let anon_id = anon_record["id"].clone();

    client
        .post(format!("{base_url}/identify"))
        .json(&json!({
            "api_key": PROJECT,
            "distinct_id": "identified-existing",
            "properties": {
                "$anon_distinct_id": "anon-existing",
                "$set": {
                    "email": "identified@example.com",
                    "plan": "pro"
                },
                "$set_once": {
                    "signup_source": "product"
                }
            }
        }))
        .send()
        .await?
        .error_for_status()?;

    let merged_from_anon = fetch_person(&client, &base_url, debug_token, "anon-existing").await?;
    assert_eq!(merged_from_anon.canonical_id, "identified-existing");
    let merged_record = merged_from_anon
        .record
        .expect("expected merged person record");
    assert_eq!(merged_record["uuid"], anon_uuid);
    assert_eq!(merged_record["id"], anon_id);
    assert_eq!(
        merged_record["properties"]["email"],
        "identified@example.com"
    );
    assert_eq!(merged_record["properties"]["plan"], "pro");
    assert_eq!(merged_record["properties"]["initial_referrer"], "adwords");
    assert_eq!(
        merged_record["properties_set_once"]["first_seen_source"],
        "landing"
    );
    assert_eq!(
        merged_record["properties_set_once"]["signup_source"],
        "product"
    );
    let distinct_ids = merged_record["distinct_ids"]
        .as_array()
        .expect("merged record should include distinct ids");
    assert!(distinct_ids.contains(&Value::String("anon-existing".to_string())));
    assert!(distinct_ids.contains(&Value::String("identified-existing".to_string())));

    verify_import_claims(&client, &base_url, debug_token).await?;
    lifecycle_worker::verify(&client, &base_url, PROJECT, PASSWORD, OPERATOR, debug_token).await?;
    let reviewer =
        |request: reqwest::RequestBuilder| request.basic_auth("reviewer", Some(PASSWORD));
    let query = json!({"event_name": "Purchased", "metric": "events.unique_users", "property_key": "plan", "property_value": "pro"});
    let saved: Value = reviewer(client.post(format!("{base_url}/analytics/api/insights")))
        .json(&json!({"name": "Pro purchases", "query":query}))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let id = saved["id"].as_str().ok_or("insight missing its ID")?;
    let dashboard: Value = reviewer(client.post(format!("{base_url}/analytics/api/dashboards")))
        .json(&json!({"name": "Sales", "tiles": [id]}))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let board_id = dashboard["id"].as_str().ok_or("dashboard missing its ID")?;
    let recent: Value = reviewer(client.post(format!("{base_url}/analytics/api/dashboards")))
        .json(&json!({"name":"Recent dashboard","tiles":[id]}))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let board_url = format!("{base_url}/analytics/api/dashboards/{board_id}");
    let edit = || {
        reviewer(client.put(&board_url))
            .json(&json!({"name": "Sales this week", "tiles": [id], "revision": 1}))
            .send()
    };
    let (first, second) = tokio::join!(edit(), edit());
    let mut statuses = [first?.status().as_u16(), second?.status().as_u16()];
    statuses.sort_unstable();
    assert_eq!(statuses, [200, 409]);
    let access_path = format!("/analytics/api/insights/{id}/access");
    let grant: Value = reviewer(client.post(format!("{base_url}{access_path}")))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let token = grant["token"].as_str().ok_or("missing insight token")?;
    let definitions_path = format!("/flags/definitions?token={PROJECT}&send_cohorts");
    let before = client
        .get(format!("{base_url}{definitions_path}"))
        .bearer_auth(FLAGS_SECRET)
        .send()
        .await?
        .error_for_status()?;
    let initial_etag = before.headers()["etag"].clone();
    assert_eq!(before.json::<Value>().await?["flags"], json!([]));
    let flags = json!([
        {"key": "worker-checkout", "active": true, "rollout_percentage": 100},
        {"key": "worker-test", "variants":[
            {"key":"control","rollout_percentage":75}, {"key":"new","rollout_percentage":25}
        ]}
    ]);
    let revision: Value = reviewer(client.put(format!("{base_url}/feature-flags/api/config")))
        .json(&json!({"expected_revision":0,"configuration":flags}))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(revision["revision"], 1);
    let experiments = format!("{base_url}/experiments/api/definitions");
    let draft: Value = reviewer(client.post(&experiments))
        .json(&json!({"expected_revision":revision["revision"], "definition":{
            "name":"Worker split", "flag":"worker-test", "control":"control",
            "conversion_event":"Purchased", "guardrail_event":"$exception", "window_hours":1,
            "allocation":[{"variant":"control","basis_points":5000},{"variant":"new","basis_points":5000}]
        }}))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let run = format!(
        "{experiments}/{}",
        draft["experiment"]["id"]
            .as_str()
            .ok_or("missing experiment ID")?
    );
    let started: Value = reviewer(client.post(&run))
        .json(&json!({"expected_revision":draft["revision"], "action":"start"}))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(started["experiment"]["status"], "running");
    let settings = json!({"console_errors":true,"failed_requests":true,
        "rule":{"path":"/checkout","flag":"worker-checkout","sample_percent":12.5}});
    reviewer(client.put(format!("{base_url}/replay/api/capture-settings")))
        .json(&json!({"expected_revision":0,"settings":settings}))
        .send()
        .await?
        .error_for_status()?;

    shutdown_wrangler(&mut wrangler).await;
    cleanup_wrangler(&mut wrangler).await;
    let port = reserve_port()?;
    let mut wrangler = spawn_wrangler_dev(&config_path, port, temp_dir.path())?;
    wait_for_health(port, &mut wrangler).await?;
    let base_url = format!("http://127.0.0.1:{port}");
    let experiments: Value =
        reviewer(client.get(format!("{base_url}/experiments/api/definitions")))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
    assert_eq!(experiments["experiments"][0], started["experiment"]);
    let flags: Value = client
        .post(format!("{base_url}/flags?v=2"))
        .json(&json!({"token":PROJECT, "distinct_id":"test-person"}))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(
        flags["flags"]["worker-test"]["metadata"]["version"],
        started["experiment"]["exposure_version"]
    );
    let reopened: Value = reviewer(client.get(format!("{base_url}/analytics/api/insights/{id}")))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(reopened, saved);
    let board: Value =
        reviewer(client.get(format!("{base_url}/analytics/api/dashboards/{board_id}")))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
    assert_eq!(board["tiles"], json!([id]));
    assert_eq!(board["revision"], 2);
    let dashboards_url = format!("{base_url}/analytics/api/dashboards");
    let boards: Value = reviewer(client.get(&dashboards_url))
        .query(&[("limit", "1")])
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(boards["dashboards"], json!([recent]));
    let cursor = boards["next_cursor"]
        .as_str()
        .ok_or("missing dashboard cursor")?;
    let next: Value = reviewer(client.get(&dashboards_url))
        .query(&[("cursor", cursor), ("limit", "1")])
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(next["dashboards"], json!([board]));
    assert!(next["next_cursor"].is_null());
    let capture: Value = reviewer(client.get(format!("{base_url}/replay/api/capture-settings")))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(capture["settings"], settings);
    let sdk: Value = client
        .get(format!("{base_url}/array/{PROJECT}/config"))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(sdk["sessionRecording"]["sampleRate"], 0.125);
    assert_eq!(sdk["sessionRecording"]["linkedFlag"], "worker-checkout");
    let list: Value = reviewer(client.get(format!("{base_url}/analytics/api/insights")))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(list["insights"][0]["query"], query);
    let status: Value = reviewer(client.get(format!("{base_url}{access_path}")))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(status, json!({"enabled":true}));
    let endpoint = format!("{base_url}/api/insights/{id}/results");
    // The Worker has persisted this grant and proceeds to the unconfigured query tier.
    assert_eq!(
        client
            .get(&endpoint)
            .bearer_auth(token)
            .send()
            .await?
            .status(),
        503
    );
    reviewer(client.delete(format!("{base_url}{access_path}")))
        .send()
        .await?
        .error_for_status()?;
    assert_eq!(
        client
            .get(&endpoint)
            .bearer_auth(token)
            .send()
            .await?
            .status(),
        401
    );
    let evaluated: Value = client
        .post(format!("{base_url}/flags?v=2"))
        .json(&json!({"token":PROJECT, "distinct_id":"person-1"}))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(evaluated["featureFlags"]["worker-checkout"], true);
    let definitions = client
        .get(format!("{base_url}{definitions_path}"))
        .bearer_auth(FLAGS_SECRET)
        .header("if-none-match", initial_etag)
        .send()
        .await?
        .error_for_status()?;
    assert_eq!(definitions.status(), 200);
    assert_eq!(definitions.headers()["cache-control"], "private, no-store");
    let published_etag = definitions.headers()["etag"].clone();
    let body: Value = definitions.json().await?;
    assert_eq!(body["flags"][0]["key"], "worker-checkout");
    assert_eq!(body["flags"][0]["filters"]["groups"][0]["rollout_percentage"], 100.0);
    let legacy_path = format!("/api/feature_flag/local_evaluation/?token={PROJECT}");
    assert_eq!(
        client.get(format!("{base_url}{legacy_path}"))
            .bearer_auth(FLAGS_SECRET)
            .header("if-none-match", &published_etag)
            .send().await?.status(),
        304
    );
    assert_eq!(
        client.get(format!("{base_url}{legacy_path}"))
            .bearer_auth(PROJECT)
            .header("if-none-match", published_etag)
            .send().await?.status(),
        401
    );
    let history: Value = reviewer(client.get(format!("{base_url}/feature-flags/api/history")))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(history[0]["revision"], started["revision"]);
    assert_eq!(history[1]["revision"], draft["revision"]);
    assert_eq!(history[1]["experiment_only"], true);
    assert_eq!(history[2]["revision"], revision["revision"]);
    assert_eq!(history[3]["revision"], 0);
    assert_eq!(
        fetch_person(&client, &base_url, debug_token, "anon-1")
            .await?
            .canonical_id,
        "person-1"
    );

    shutdown_wrangler(&mut wrangler).await;
    cleanup_wrangler(&mut wrangler).await;
    cleanup_pipeline(pipeline_handle).await;
    Ok(())
}

fn reserve_port() -> Result<u16, Box<dyn std::error::Error>> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let port = listener.local_addr()?.port();
    Ok(port)
}

async fn verify_import_claims(
    client: &Client,
    base: &str,
    debug_token: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    const ALIAS: &str = "shared-import-alias";
    let import = |canonical: &str| {
        client
            .post(format!("{base}/internal/import/identity"))
            .bearer_auth("worker-import-test")
            .json(&json!({"api_key":PROJECT, "verify_only":false, "identity":{
                "kind":"person", "person_id":canonical, "canonical_id":canonical,
                "distinct_ids":[canonical, ALIAS], "properties":{}
            }}))
            .send()
    };
    let (first, second) = tokio::join!(import("import-one"), import("import-two"));
    let (winner, loser) = match (first?.status(), second?.status()) {
        (StatusCode::OK, StatusCode::CONFLICT) => ("import-one", "import-two"),
        (StatusCode::CONFLICT, StatusCode::OK) => ("import-two", "import-one"),
        statuses => return Err(format!("unexpected competing import statuses {statuses:?}").into()),
    };
    let alias = fetch_person(client, base, debug_token, ALIAS).await?;
    assert_eq!(alias.canonical_id, winner);
    assert_eq!(
        alias.record.ok_or("missing winning person")?["uuid"],
        winner
    );
    if let Some(record) = fetch_person(client, base, debug_token, loser).await?.record {
        assert!(!record["distinct_ids"]
            .as_array()
            .unwrap()
            .contains(&json!(ALIAS)));
    }
    assert_eq!(import(winner).await?.status(), StatusCode::OK);
    assert_eq!(import(loser).await?.status(), StatusCode::CONFLICT);
    Ok(())
}

fn write_wrangler_config(
    dir: &Path,
    pipeline_endpoint: &str,
    debug_token: &str,
) -> Result<PathBuf, Box<dyn std::error::Error>> {
    let main_path = std::env::current_dir()?.join("build/worker.mjs");
    let (_, bindings) = include_str!("../wrangler.toml.example")
        .split_once("[[durable_objects.bindings]]")
        .ok_or("missing Durable Object bindings in deployment template")?;
    let config = format!(
        r#"
name = "hogflare-test"
main = "{main}"
compatibility_date = "2025-01-09"

[vars]
CLOUDFLARE_PIPELINE_ENDPOINT = "{pipeline}"
CLOUDFLARE_PIPELINE_TIMEOUT_SECS = "5"
PERSON_DEBUG_TOKEN = "{debug_token}"
POSTHOG_API_KEY = "{PROJECT}"
HOGFLARE_REVIEWER_PASSWORD = "{PASSWORD}"
HOGFLARE_LOCAL_FLAG_SECRET = "{FLAGS_SECRET}"
HOGFLARE_LIFECYCLE_TOKEN = "{OPERATOR}"
HOGFLARE_IMPORT_TOKEN = "worker-import-test"
POSTHOG_SESSION_RECORDING_ENDPOINT = "/s/"

[[durable_objects.bindings]]
{bindings}
"#,
        main = main_path.display(),
        pipeline = pipeline_endpoint,
        debug_token = debug_token
    );

    let path = dir.join("wrangler.toml");
    fs::write(&path, config.trim_start())?;
    Ok(path)
}

fn patch_worker_bundle() -> Result<(), Box<dyn std::error::Error>> {
    let build_dir = std::env::current_dir()?.join("build");
    let bundle_path = build_dir.join("index.js");
    if !bundle_path.exists() {
        return Err("missing build/index.js; run worker-build before tests".into());
    }
    let contents = fs::read_to_string(&bundle_path)?;
    let patched = if contents.starts_with("import source wasmModule") {
        contents.replacen("import source wasmModule from", "import wasmModule from", 1)
    } else {
        contents
    };

    fs::write(build_dir.join("index.mjs"), &patched)?;

    let worker_shim = r#"export { default } from "./index.mjs";
export * from "./index.mjs";
"#;
    fs::write(build_dir.join("worker.mjs"), worker_shim)?;
    Ok(())
}

fn spawn_wrangler_dev(
    config_path: &PathBuf,
    port: u16,
    log_dir: &Path,
) -> Result<WranglerDev, Box<dyn std::error::Error>> {
    spawn_wrangler_dev_with_options(config_path, port, log_dir, &[])
}

fn spawn_wrangler_dev_with_options(
    config_path: &PathBuf,
    port: u16,
    log_dir: &Path,
    options: &[&str],
) -> Result<WranglerDev, Box<dyn std::error::Error>> {
    let stdout_path = log_dir.join("wrangler.stdout.log");
    let stderr_path = log_dir.join("wrangler.stderr.log");
    let stdout = fs::File::create(&stdout_path)?;
    let stderr = fs::File::create(&stderr_path)?;
    let wrangler_script = wrangler_script_path()?;

    let child = Command::new("node")
        .kill_on_drop(true)
        .arg(wrangler_script)
        .arg("dev")
        .arg("--local")
        .arg("--config")
        .arg(config_path)
        .arg("--ip")
        .arg("127.0.0.1")
        .arg("--port")
        .arg(port.to_string())
        .arg("--persist-to")
        .arg(log_dir.join("wrangler-state"))
        .arg("--log-level")
        .arg("error")
        .args(options)
        .env("WRANGLER_SEND_METRICS", "false")
        .stdout(Stdio::from(stdout))
        .stderr(Stdio::from(stderr))
        .spawn()?;

    Ok(WranglerDev {
        child,
        stdout_path,
        stderr_path,
    })
}

fn wrangler_script_path() -> Result<PathBuf, Box<dyn std::error::Error>> {
    let path =
        std::env::current_dir()?.join("tests/js_client/node_modules/wrangler/bin/wrangler.js");
    if !path.exists() {
        return Err(format!(
            "missing Wrangler CLI at {}; run `bun install --cwd tests/js_client`",
            path.display()
        )
        .into());
    }
    Ok(path)
}

async fn wait_for_health(
    port: u16,
    wrangler: &mut WranglerDev,
) -> Result<(), Box<dyn std::error::Error>> {
    let client = Client::builder().timeout(Duration::from_secs(2)).build()?;
    let url = format!("http://127.0.0.1:{port}/healthz");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(90);
    let mut last_failure = String::from("no response yet");

    while tokio::time::Instant::now() < deadline {
        if let Some(status) = wrangler.child.try_wait()? {
            return Err(format!(
                "wrangler dev exited before health check succeeded: {status}\n{}",
                wrangler.logs()
            )
            .into());
        }

        match client.get(&url).send().await {
            Ok(resp) => {
                if resp.status().is_success() {
                    return Ok(());
                }
                last_failure = format!("last status {}", resp.status());
            }
            Err(err) => {
                last_failure = err.to_string();
            }
        }

        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    if let Some(status) = wrangler.child.try_wait()? {
        return Err(format!(
            "wrangler dev exited before health check succeeded: {status}\n{}",
            wrangler.logs()
        )
        .into());
    }

    Err(format!(
        "timed out after 90s waiting for wrangler dev at {url}: {last_failure}\n{}",
        wrangler.logs()
    )
    .into())
}

fn read_log(path: &Path) -> String {
    match fs::read_to_string(path) {
        Ok(contents) if contents.trim().is_empty() => "<empty>".to_string(),
        Ok(contents) => contents,
        Err(err) => format!("<failed to read {}: {err}>", path.display()),
    }
}

async fn fetch_person(
    client: &Client,
    base_url: &str,
    token: &str,
    distinct_id: &str,
) -> Result<PersonDebugResponse, Box<dyn std::error::Error>> {
    let response = client
        .get(format!("{base_url}/__debug/person/{distinct_id}"))
        .header("x-hogflare-debug-token", token)
        .send()
        .await?;

    if response.status() == StatusCode::NOT_FOUND {
        return Err("debug endpoint not enabled".into());
    }

    let payload = response.json::<PersonDebugResponse>().await?;
    Ok(payload)
}

async fn cleanup_pipeline(pipeline_handle: tokio::task::JoinHandle<()>) {
    pipeline_handle.abort();
    let _ = pipeline_handle.await;
}

async fn shutdown_wrangler(wrangler: &mut WranglerDev) {
    let _ = wrangler.child.kill().await;
}

async fn cleanup_wrangler(wrangler: &mut WranglerDev) {
    let _ = wrangler.child.wait().await;
}

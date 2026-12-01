use reqwest::{Client, StatusCode};
use serde_json::{json, Value};
use std::{net::TcpListener, path::Path, process::Stdio, time::Duration};
use tokio::process::{Child, Command};

const PROJECT: &str = "phc_flags_test";

async fn server(directory: &Path, deployment: Value) -> (Child, String) {
    let port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let address = format!("127.0.0.1:{port}");
    let mut process = Command::new(env!("CARGO_BIN_EXE_hogflare"));
    process
        .current_dir(directory)
        .env_clear()
        .env("APP_ADDR", &address)
        .env("CLOUDFLARE_PIPELINE_ENDPOINT", "http://127.0.0.1:9")
        .env("POSTHOG_API_KEY", PROJECT)
        .env("HOGFLARE_REVIEWER_PASSWORD", "fixture-password")
        .env("HOGFLARE_FLAGS_DIR", directory)
        .env("HOGFLARE_FEATURE_FLAGS", deployment.to_string())
        .kill_on_drop(true)
        .stdout(Stdio::null());
    let mut child = process.spawn().unwrap();
    let url = format!("http://{address}");
    let client = Client::new();
    for _ in 0..100 {
        if client.get(format!("{url}/healthz")).send().await.is_ok() {
            return (child, url);
        }
        assert!(
            child.try_wait().unwrap().is_none(),
            "Hogflare exited during startup"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("Hogflare failed to start");
}

#[tokio::test]
async fn reviewer_edits_previews_and_restores_in_browser() {
    let dir = tempfile::tempdir().unwrap();
    let (_server, url) = server(dir.path(), json!([])).await;
    let output = Command::new("bun")
        .args(["--no-install", "run", "tests/js_client/feature_flag_ui.js"])
        .env("HOGFLARE_HOST", url)
        .output()
        .await
        .unwrap();
    assert!(
        output.status.success(),
        "feature flag browser check failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[tokio::test]
async fn publishing_preview_rollback_and_sdk_survive_restart() {
    let dir = tempfile::tempdir().unwrap();
    let (mut server_proc, url) = server(dir.path(), json!([])).await;
    let client = Client::new();
    let reviewer =
        |req: reqwest::RequestBuilder| req.basic_auth("reviewer", Some("fixture-password"));
    let config = format!("{url}/feature-flags/api/config");
    assert_eq!(
        client.get(&config).send().await.unwrap().status(),
        StatusCode::UNAUTHORIZED
    );
    let empty: Value = reviewer(client.get(&config))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(empty["current"]["revision"], 0);
    let flags = json!([{"key":"checkout","filters":{"groups":[{"rollout_percentage":0},{"rollout_percentage":100}]}}]);
    let draft = json!({"configuration":flags, "context":{"distinct_id":"alice"}});
    let preview: Value = reviewer(client.post(format!("{url}/feature-flags/api/preview")))
        .json(&draft)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(preview["checkout"]["enabled"], true);
    assert_eq!(preview["checkout"]["reason"]["condition_index"], 1);

    let publish = json!({"expected_revision":0, "configuration":flags});
    let a = reviewer(client.put(&config)).json(&publish).send();
    let b = reviewer(client.put(&config)).json(&publish).send();
    let (a, b) = tokio::join!(a, b);
    let mut codes = [a.unwrap().status(), b.unwrap().status()];
    codes.sort();
    assert_eq!(codes, [StatusCode::OK, StatusCode::CONFLICT]);

    server_proc.kill().await.unwrap();
    let (_restarted, url) = server(dir.path(), json!([{"key":"new-deployment-default"}])).await;
    let remote_config = format!("{url}/array/{PROJECT}/config");
    let config: Value = client
        .get(&remote_config)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(config["hasFeatureFlags"], true);
    let payload = json!({"token":PROJECT, "distinct_id":"alice"});
    let sdk: Value = client
        .post(format!("{url}/flags?v=2"))
        .json(&payload)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(sdk["featureFlags"]["checkout"], true);
    let restored: Value = reviewer(client.post(format!("{url}/feature-flags/api/rollback")))
        .json(&json!({"expected_revision":1,"revision":0}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(restored["revision"], 2);
    assert_eq!(restored["restored_from"], 0);
    let history: Value = reviewer(client.get(format!("{url}/feature-flags/api/history")))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(history.as_array().unwrap().len(), 3);
    let config: Value = client
        .get(&remote_config)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(config["hasFeatureFlags"], false);
}

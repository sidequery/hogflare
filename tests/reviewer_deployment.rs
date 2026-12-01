use std::{net::TcpListener, time::Duration};

use reqwest::{Client, StatusCode};
use serde_json::{json, Value};
use tempfile::tempdir;
use tokio::process::{Child, Command};

const PROJECT: &str = "phc_deployment_test";

fn free_addr() -> String {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .to_string()
}

fn binary(name: &str) -> Command {
    let mut command = Command::new(name);
    command
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap())
        .kill_on_drop(true);
    command
}

async fn live(client: &Client, child: &mut Child, base: &str) {
    for _ in 0..100 {
        assert!(
            child.try_wait().unwrap().is_none(),
            "Service exited during startup"
        );
        if let Ok(response) = client.get(format!("{base}/healthz")).send().await {
            if response.status().is_success() {
                return;
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("Service did not become live");
}

#[tokio::test]
async fn deployed_reviewer_authenticates_and_scopes_the_forwarded_chart() {
    let temp = tempdir().unwrap();
    let script = temp.path().join("echo_chart.py");
    // Exercise the production HTTP and child-process interfaces; SQL semantics have
    // their own warehouse fixture. The returned chart identifies the project received.
    std::fs::write(&script, r#"
import json, sys
for line in sys.stdin:
    request = json.loads(line)
    focus = dict(metric=request["api_key"], metric_label="", dimension="", dimension_label="", granularity="day")
    chart = dict(focus=focus, summary=[], series=[], breakdowns=[])
    print(json.dumps(dict(ok=True, result=chart, request_id=request["_request_id"])), flush=True)
"#).unwrap();
    let service_addr = free_addr();
    let service_url = format!("http://{service_addr}");
    let mut service = binary(env!("CARGO_BIN_EXE_query_service"))
        .env("POSTHOG_API_KEY", PROJECT)
        .env("HOGFLARE_QUERY_TOKEN", "internal-test")
        .env("HOGFLARE_QUERY_ADDR", &service_addr)
        .env(
            "HOGFLARE_ANALYTICS_LOCAL_DATABASE",
            temp.path().join("events.duckdb"),
        )
        .env("HOGFLARE_ANALYTICS_PYTHON", "python3")
        .env("HOGFLARE_ANALYTICS_SIDEMANTIC_SCRIPT", script)
        .spawn()
        .unwrap();
    let client = Client::new();
    live(&client, &mut service, &service_url).await;
    let private_url = format!("{service_url}/internal/query");
    assert_eq!(
        client
            .post(&private_url)
            .json(&json!({}))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        client
            .post(&private_url)
            .bearer_auth("internal-test")
            .json(&json!({"api_key":"other-project"}))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        client
            .post(&private_url)
            .bearer_auth("internal-test")
            .json(&json!({"operation":"unknown"}))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::BAD_REQUEST
    );
    let app_addr = free_addr();
    let app_url = format!("http://{app_addr}");
    let mut app = binary(env!("CARGO_BIN_EXE_hogflare"))
        .env("APP_ADDR", app_addr)
        .env("CLOUDFLARE_PIPELINE_ENDPOINT", &service_url)
        .env("POSTHOG_API_KEY", PROJECT)
        .env("HOGFLARE_REVIEWER_PASSWORD", "user-test")
        .env("HOGFLARE_QUERY_TOKEN", "internal-test")
        .env("HOGFLARE_QUERY_URL", &service_url)
        .spawn()
        .unwrap();
    live(&client, &mut app, &app_url).await;
    for path in [
        "/",
        "/analytics/api/charts",
        "/dashboards",
        "/replay/api/events",
    ] {
        let response = client.get(format!("{app_url}{path}")).send().await.unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED, "{path}");
        assert!(response.headers().contains_key("www-authenticate"));
    }
    let chart_url = format!("{app_url}/analytics/api/charts");
    let chart = client
        .get(&chart_url)
        .basic_auth("reviewer", Some("user-test"))
        .send()
        .await
        .unwrap();
    assert_eq!(chart.status(), StatusCode::OK);
    assert_eq!(
        chart.json::<Value>().await.unwrap()["focus"]["metric"],
        PROJECT
    );
    let wrong_project = client
        .get(&chart_url)
        .basic_auth("reviewer", Some("user-test"))
        .query(&[("api_key", "other-project")])
        .send()
        .await
        .unwrap();
    assert_eq!(wrong_project.status(), StatusCode::FORBIDDEN);

    let readiness = client
        .get(format!("{app_url}/analytics/api/readiness"))
        .basic_auth("reviewer", Some("user-test"))
        .send()
        .await
        .unwrap();
    assert_eq!(readiness.status(), StatusCode::OK);
    let result: Value = readiness.json().await.unwrap();
    assert!(result["checks"]
        .as_array()
        .unwrap()
        .iter()
        .any(|check| check["name"] == "analytics" && check["status"] == "ready"));
    assert_eq!(result["status"], "degraded");
}

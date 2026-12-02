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
    if request.get("panel") == "saved_result":
        assert request["event_name"] == "checkout" and request["property_value"] == "paid"
        chart["series"] = [dict(bucket=request["date_from"], event_count=99, pageviews=0,
            session_count=0, recordings=0, focused_value=2, previous_value=1)]
        chart["latest_matching_at"] = "2025-04-01T20:00:00Z"
    if request.get("operation") == "releases":
        chart = {"markers": []} if request["view"] == "list" else request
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
    let mut launch = binary(env!("CARGO_BIN_EXE_hogflare"));
    launch
        .env("APP_ADDR", app_addr)
        .env("HOGFLARE_INSIGHTS_DIR", temp.path().join("insights"))
        .env("CLOUDFLARE_PIPELINE_ENDPOINT", &service_url)
        .env("POSTHOG_API_KEY", PROJECT)
        .env("HOGFLARE_REVIEWER_PASSWORD", "user-test")
        .env("HOGFLARE_QUERY_TOKEN", "internal-test")
        .env("HOGFLARE_FLAGS_DIR", temp.path().join("flags"))
        .env("HOGFLARE_QUERY_URL", &service_url);
    let mut app = launch.spawn().unwrap();
    live(&client, &mut app, &app_url).await;
    for path in [
        "/",
        "/analytics/api/charts",
        "/analytics/funnels",
        "/dashboards",
        "/replay/api/events",
        "/ai-activity",
        "/ai-activity/api/activity",
    ] {
        let response = client.get(format!("{app_url}{path}")).send().await.unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED, "{path}");
        assert!(response.headers().contains_key("www-authenticate"));
    }
    let chart_url = format!("{app_url}/analytics/api/charts");
    let analysis_url = format!("{app_url}/analytics/api/behavioral-insights");
    for (response, status) in [
        (
            client
                .post(&analysis_url)
                .json(&json!({}))
                .send()
                .await
                .unwrap(),
            StatusCode::UNAUTHORIZED,
        ),
        (
            client
                .post(&analysis_url)
                .basic_auth("reviewer", Some("user-test"))
                .query(&[("api_key", "other")])
                .json(&json!({}))
                .send()
                .await
                .unwrap(),
            StatusCode::FORBIDDEN,
        ),
    ] {
        assert_eq!(response.status(), status);
    }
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

    let reviewer = |r: reqwest::RequestBuilder| r.basic_auth("reviewer", Some("user-test"));
    let releases = format!("{app_url}/analytics/api/releases");
    let deployment = json!({"label":"Checkout"});
    assert_eq!(
        client
            .post(&releases)
            .json(&deployment)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        reviewer(client.post(&releases))
            .query(&[("api_key", "other")])
            .json(&deployment)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    let persisted = reviewer(client.post(&releases))
        .json(&deployment)
        .send()
        .await
        .unwrap();
    assert_eq!(persisted.status(), StatusCode::CREATED);
    assert_eq!(persisted.json::<Value>().await.unwrap()["api_key"], PROJECT);
    reviewer(client.put(format!("{app_url}/feature-flags/api/config")))
        .json(&json!({"expected_revision":0,"configuration":[{"key":"checkout","filters":{"groups":[{}]}}]}))
        .send().await.unwrap().error_for_status().unwrap();
    reviewer(client.post(format!("{app_url}/feature-flags/api/rollback")))
        .json(&json!({"expected_revision":1,"revision":0}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    let listed: Value = reviewer(client.get(&releases))
        .query(&[
            ("date_from", "2000-01-01T00:00:00Z"),
            ("date_to", "2099-01-01T00:00:00Z"),
        ])
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(listed["markers"][0]["kind"], "rollback");
    assert_eq!(listed["markers"][0]["flags"], json!(["checkout"]));
    assert_eq!(listed["markers"][1]["kind"], "publish");
    let impact: Value = reviewer(client.get(format!("{releases}/flag-2/impact")))
        .query(&[("conversion_event", "signup"), ("flag", "checkout")])
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(impact["at"], listed["markers"][0]["at"]);
    assert_eq!(impact["conversion_event"], "signup");
    assert_eq!(impact["api_key"], PROJECT);
    let deployment_impact: Value = reviewer(client.get(format!(
        "{releases}/00112233445566778899AABBCCDDEEFF/impact"
    )))
    .send()
    .await
    .unwrap()
    .error_for_status()
    .unwrap()
    .json()
    .await
    .unwrap();
    assert_eq!(
        deployment_impact["id"],
        "00112233-4455-6677-8899-aabbccddeeff"
    );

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

    let insights = format!("{app_url}/analytics/api/insights");
    let reviewer =
        |request: reqwest::RequestBuilder| request.basic_auth("reviewer", Some("user-test"));
    let mut ids = Vec::new();
    for name in ["Paid checkouts", "Other insight"] {
        let record: Value = reviewer(client.post(&insights))
            .json(
                &json!({"name": name, "query": {"date_preset": "7d", "granularity": "hour", "event_name": "checkout",
                "property_key":"plan", "property_value":"paid"}}),
            )
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        ids.push(record["id"].as_str().unwrap().to_owned());
    }
    let access = format!("{insights}/{}/access", ids[0]);
    let grant: Value = reviewer(client.post(&access))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let token = grant["token"].as_str().unwrap();
    let results = format!("{app_url}{}", grant["endpoint"].as_str().unwrap());
    let call = |url: &str| client.get(url).bearer_auth(token);
    let status = |res: reqwest::Response| res.status().as_u16();
    for url in [
        &insights,
        &access,
        &chart_url,
        &format!("{app_url}/api/insights/{}/results", ids[1]),
    ] {
        assert_eq!(status(call(url).send().await.unwrap()), 401);
    }
    assert_eq!(status(client.get(&results).send().await.unwrap()), 401);
    let duplicate = format!("{results}?date_from=2025-01-01&date_from=2025-01-02");
    for (request, expected) in [(client.get(&duplicate), 401), (call(&duplicate), 400)] {
        let response = request.send().await.unwrap();
        assert_eq!(response.status().as_u16(), expected);
        assert_eq!(response.headers()["cache-control"], "private, no-store");
        assert!(response.json::<Value>().await.unwrap()["error"].is_string());
    }
    // An off-hour start and an exclusive aligned end intersect exactly 100,000 hourly buckets.
    // The fixture accepts all ranges, so a 400 proves the guard ran before warehouse forwarding.
    for (end, expected) in [("2011-05-29T16:00:00Z", 200), ("2011-05-29T16:00:01Z", 400)] {
        let response = call(&results)
            .query(&[("date_from", "2000-01-01T00:45:00Z"), ("date_to", end)])
            .send()
            .await
            .unwrap();
        assert_eq!(response.status().as_u16(), expected);
        if expected == 400 {
            assert!(response.json::<Value>().await.unwrap()["error"]
                .as_str()
                .unwrap()
                .contains("100,000"));
        }
    }
    assert_eq!(
        status(
            client
                .post(&access)
                .bearer_auth(token)
                .send()
                .await
                .unwrap()
        ),
        401
    );
    for (key, value) in [
        ("panel", "contributors"),
        ("api_key", PROJECT),
        ("event_name", "other"),
        ("metric", "sessions.session_count"),
        ("date_from", "invalid"),
    ] {
        assert_eq!(
            status(call(&results).query(&[(key, value)]).send().await.unwrap()),
            400
        );
    }
    for url in [&insights, &access, &format!("{insights}/{}", ids[0])] {
        let response = reviewer(client.get(url))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(!response.contains(token));
    }
    app.kill().await.unwrap();
    let mut other_project = launch.env("POSTHOG_API_KEY", "phc_other").spawn().unwrap();
    live(&client, &mut other_project, &app_url).await;
    assert_eq!(status(call(&results).send().await.unwrap()), 401);
    assert_eq!(
        status(reviewer(client.get(&access)).send().await.unwrap()),
        404
    );
    other_project.kill().await.unwrap();
    launch.env("POSTHOG_API_KEY", PROJECT);
    let mut restarted = launch.spawn().unwrap();
    live(&client, &mut restarted, &app_url).await;
    let response = call(&results)
        .query(&[("date_from", "2025-04-01"), ("date_to", "2025-04-02")])
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    assert_eq!(response.headers()["cache-control"], "private, no-store");
    let body: Value = response.json().await.unwrap();
    assert_eq!(
        body["rows"],
        json!([{"bucket":"2025-04-01T00:00:00+00:00","value":2.0,"previous_value":1.0}])
    );
    assert_eq!(
        body["freshness"]["latest_matching_at"],
        "2025-04-01T20:00:00Z"
    );
    assert!(body["freshness"]["queried_at"].is_string());

    let replacement: Value = reviewer(client.post(&access))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(status(call(&results).send().await.unwrap()), 401);
    let secret = replacement["token"].as_str().unwrap();
    assert_eq!(
        status(
            client
                .get(&results)
                .bearer_auth(secret)
                .send()
                .await
                .unwrap()
        ),
        200
    );
    reviewer(client.delete(&access))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();
    assert_eq!(
        status(
            client
                .get(&results)
                .bearer_auth(secret)
                .send()
                .await
                .unwrap()
        ),
        401
    );
}

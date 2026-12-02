use super::*;
use axum::{http::HeaderMap, routing::post, Json, Router};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deployed_worker_forwards_authenticated_project_charts(
) -> Result<(), Box<dyn std::error::Error>> {
    let _runtime = WRANGLER_TEST.lock().await;
    // Use the same compatibility date as deployment. Some valid Web Fetch
    // options are rejected by workerd under earlier compatibility dates.
    let compatibility_date = include_str!("../../wrangler.toml.example")
        .lines()
        .find(|line| line.starts_with("compatibility_date"))
        .ok_or("missing deployment date")?;
    let query_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let query_origin = format!("http://{}", query_listener.local_addr()?);
    let query_service = Router::new().route("/internal/query", post(
        |headers: HeaderMap, Json(query): Json<Value>| async move {
            if headers.get("authorization").and_then(|value| value.to_str().ok()) != Some("Bearer test-query-token") {
                return Err(StatusCode::UNAUTHORIZED);
            }
            if query["api_key"] != PROJECT {
                return Err(StatusCode::FORBIDDEN);
            }
            if query["operation"] == "releases" {
                return Ok(Json(query));
            }
            if query["event_name"] != "signup" {
                return Err(StatusCode::BAD_REQUEST);
            }
            Ok(Json(json!({
                "focus":{"metric":"events.capture_events","metric_label":"Signups","dimension":"event","dimension_label":"Event","granularity":"day"},
                "series":[], "summary":[], "breakdowns":[]
            })))
        },
    ));
    let query_process =
        tokio::spawn(async move { axum::serve(query_listener, query_service).await });
    let temp = TempDir::new()?;
    let root = temp.path();
    // Keep the watched bundle separate from Wrangler's writable state and logs.
    // Both Worker tests hold WRANGLER_TEST while using this shim.
    patch_worker_bundle()?;
    let entry = std::env::current_dir()?.join("build/worker.mjs");
    let config = root.join("wrangler.toml");
    fs::write(
        &config,
        format!(
            r#"
name = "hogflare-chart-test"
main = "{}"
{compatibility_date}
[vars]
CLOUDFLARE_PIPELINE_ENDPOINT = "{query_origin}"
HOGFLARE_QUERY_URL = "{query_origin}"
HOGFLARE_QUERY_TOKEN = "test-query-token"
POSTHOG_API_KEY = "{PROJECT}"
HOGFLARE_REVIEWER_PASSWORD = "{PASSWORD}"
"#,
            entry.display()
        ),
    )?;
    let port = reserve_port()?;
    let mut worker = spawn_wrangler_dev(&config, port, root)?;
    wait_for_health(port, &mut worker).await?;
    let client = Client::builder().timeout(Duration::from_secs(5)).build()?;
    let path = format!("http://127.0.0.1:{port}/analytics/api/charts?event_name=signup");
    assert_eq!(
        client.get(&path).send().await?.status(),
        StatusCode::UNAUTHORIZED
    );
    let chart: Value = client
        .get(&path)
        .basic_auth("reviewer", Some(PASSWORD))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(chart["focus"]["metric_label"], "Signups");
    assert_eq!(
        client
            .get(&path)
            .basic_auth("reviewer", Some(PASSWORD))
            .query(&[("api_key", "other")])
            .send()
            .await?
            .status(),
        StatusCode::FORBIDDEN
    );
    let releases = format!("http://127.0.0.1:{port}/analytics/api/releases");
    let marker_id = uuid::Uuid::new_v4().to_string();
    let deployment = json!({"id":marker_id, "label":"checkout build"});
    assert_eq!(
        client
            .post(&releases)
            .json(&deployment)
            .send()
            .await?
            .status(),
        StatusCode::UNAUTHORIZED
    );
    let create = || {
        client
            .post(&releases)
            .basic_auth("reviewer", Some(PASSWORD))
            .json(&deployment)
            .send()
    };
    let mut created = create().await?;
    if created.status() == StatusCode::SERVICE_UNAVAILABLE {
        let reason = created.text().await?;
        if !reason.starts_with("Your worker restarted mid-request.") {
            return Err(format!(
                "Worker release creation returned 503: {reason}\n{}",
                worker.logs()
            )
            .into());
        }
        // Wrangler automatically replays GET/HEAD after a dev reload. An
        // idempotent POST can be retried once with the same deployment ID.
        wait_for_health(port, &mut worker).await?;
        created = create().await?;
    }
    if created.status() != StatusCode::CREATED {
        return Err(format!(
            "Worker release creation returned {}: {}\n{}",
            created.status(),
            created.text().await?,
            worker.logs()
        )
        .into());
    }
    let result: Value = created.json().await?;
    assert_eq!(result["id"], marker_id);
    assert_eq!(result["api_key"], PROJECT);
    assert_eq!(result["view"], "create");
    assert_eq!(
        client
            .post(&releases)
            .basic_auth("reviewer", Some(PASSWORD))
            .query(&[("api_key", "other")])
            .json(&deployment)
            .send()
            .await?
            .status(),
        StatusCode::FORBIDDEN
    );
    let experiments = format!("http://127.0.0.1:{port}/experiments/api/definitions");
    let read_only: Value = client
        .get(&experiments)
        .basic_auth("reviewer", Some(PASSWORD))
        .send()
        .await
        .map_err(|err| format!("Read experiment definitions: {err}\n{}", worker.logs()))?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(read_only["writable"], false);
    assert_eq!(read_only["experiments"], json!([]));
    assert_eq!(
        client
            .post(experiments)
            .basic_auth("reviewer", Some(PASSWORD))
            .json(&json!({
                "expected_revision":0,
                "definition":{
                    "name":"Checkout","flag":"checkout","control":"old","allocation":[],
                    "conversion_event":"signup","guardrail_event":"$exception","window_hours":1
                }
            }))
            .send()
            .await
            .map_err(|err| format!("Create read-only experiment: {err}\n{}", worker.logs()))?
            .status(),
        StatusCode::SERVICE_UNAVAILABLE
    );
    shutdown_wrangler(&mut worker).await;
    cleanup_wrangler(&mut worker).await;
    query_process.abort();
    Ok(())
}

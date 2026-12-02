use std::sync::{Arc, Mutex};

use axum::{body::Bytes, extract::State, http::HeaderMap, routing::post, Json, Router};
use hmac::{Hmac, Mac};
use sha2::Sha256;

use super::*;

const SECRET: &str = "worker-alert-secret-at-least-32-bytes";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deployed_worker_cron_sends_one_alert_and_keeps_its_state_on_restart(
) -> Result<(), Box<dyn std::error::Error>> {
    let _runtime = WRANGLER_TEST.lock().await;
    let temp = TempDir::new()?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let upstream = format!("http://{}", listener.local_addr()?);
    let deliveries = Arc::new(Mutex::new(Vec::<Value>::new()));
    let fixture = Router::new()
        .route(
            "/internal/query",
            post(|headers: HeaderMap, Json(query): Json<Value>| async move {
                assert_eq!(headers["authorization"], "Bearer test-alert-query-token");
                assert_eq!(query["api_key"], PROJECT);
                match query["operation"].as_str() {
                    Some("product_funnel") if query["panel"] == "validate_cohort" => {
                        Ok(Json(json!({"definition": query["definition"]})))
                    }
                    Some("product_funnel") if query["panel"] == "cohort_recordings" => {
                        assert_eq!(query["source"]["cohort"], "dropped");
                        Ok(Json(json!({"recordings":[],"next_cursor":null})))
                    }
                    Some("insight_alert_source") => {
                        Ok(Json(json!({"latest_ingested_at":query["as_of"]})))
                    }
                    Some("insight_alert_value") => {
                        assert_eq!(query["event_name"], "checkout");
                        assert_eq!(query["property_value"], "paid");
                        Ok(Json(json!({"value":0})))
                    }
                    _ => Err(StatusCode::BAD_REQUEST),
                }
            }),
        )
        .route(
            "/webhook",
            post(
                |State(deliveries): State<Arc<Mutex<Vec<Value>>>>,
                 headers: HeaderMap,
                 body: Bytes| async move {
                    let mut mac = Hmac::<Sha256>::new_from_slice(SECRET.as_bytes()).unwrap();
                    mac.update(&body);
                    assert_eq!(
                        headers["x-hogflare-signature"],
                        format!("v1={}", hex::encode(mac.finalize().into_bytes()))
                    );
                    let payload: Value = serde_json::from_slice(&body).unwrap();
                    assert_eq!(
                        headers["idempotency-key"].to_str().unwrap(),
                        payload["event_id"].as_str().unwrap()
                    );
                    deliveries.lock().unwrap().push(payload);
                    StatusCode::NO_CONTENT
                },
            ),
        )
        .with_state(deliveries.clone());
    let fixture = tokio::spawn(async move { axum::serve(listener, fixture).await });
    patch_worker_bundle()?;
    let config = write_wrangler_config(temp.path(), &upstream, "unused")?;
    let contents = fs::read_to_string(&config)?.replacen(
        "[[durable_objects.bindings]]",
        &format!(
            r#"
HOGFLARE_QUERY_URL = "{upstream}"
HOGFLARE_QUERY_TOKEN = "test-alert-query-token"
HOGFLARE_ALERT_WEBHOOK_URL = "{upstream}/webhook"
HOGFLARE_ALERT_WEBHOOK_SECRET = "{SECRET}"
HOGFLARE_ALERT_PUBLIC_URL = "https://analytics.example.test"

[triggers]
crons = ["*/5 * * * *"]

[[durable_objects.bindings]]"#
        ),
        1,
    );
    fs::write(&config, contents)?;
    let port = reserve_port()?;
    let start_worker =
        || spawn_wrangler_dev_with_options(&config, port, temp.path(), &["--test-scheduled"]);
    let mut worker = start_worker()?;
    wait_for_health(port, &mut worker).await?;
    let client = Client::builder().timeout(Duration::from_secs(10)).build()?;
    let reviewer = |req: reqwest::RequestBuilder| req.basic_auth("reviewer", Some(PASSWORD));
    let base = format!("http://127.0.0.1:{port}");
    let cohorts = format!("{base}/analytics/api/cohorts");
    let cohort: Value = reviewer(client.post(&cohorts))
        .json(&json!({"name":"Signup drop-offs","source":{
            "definition":{"steps":[{"event":"opened"},{"event":"signup"}],"window_hours":24},
            "date_from":"2025-06-01","date_to":"2025-06-02","as_of":"2025-06-04","step":2,"cohort":"dropped"
        }}))
        .send().await?.error_for_status()?.json().await?;
    let saved: Value = reviewer(client.post(format!("{base}/analytics/api/insights")))
        .json(&json!({"name":"Paid checkout", "query": {
            "event_name":"checkout", "metric":"events.capture_events", "property_key":"plan", "property_value":"paid"
        }}))
        .send().await?.error_for_status()?.json().await?;
    let id = saved["id"].as_str().ok_or("missing insight ID")?;
    let alerts = format!("{base}/analytics/api/insights/{id}/alerts");
    let created: Value = reviewer(client.post(&alerts)).json(&json!({
        "name":"Checkout dropped", "period":"day", "operator":"below", "threshold":1, "enabled":true
    })).send().await?.error_for_status()?.json().await?;
    let trigger = || {
        client
            .get(format!("{base}/__scheduled"))
            .query(&[("cron", "*/5 * * * *")])
            .send()
    };
    let fired = trigger().await?;
    if !fired.status().is_success() {
        return Err(format!("cron failed: {}\n{}", fired.text().await?, worker.logs()).into());
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let listed: Value = reviewer(client.get(&alerts))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        if listed["rules"][0]["last_delivered_at"].is_string() {
            assert_eq!(listed["rules"][0]["observation"]["state"], "breached");
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(format!(
                "scheduled alert was not dispatched: {listed}\n{}",
                worker.logs()
            )
            .into());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    {
        let delivered = deliveries.lock().unwrap();
        assert_eq!(delivered.len(), 1);
        assert_eq!(delivered[0]["alert_id"], created["id"]);
        assert_eq!(delivered[0]["insight_id"], id);
    }
    shutdown_wrangler(&mut worker).await;
    cleanup_wrangler(&mut worker).await;
    let mut worker = start_worker()?;
    wait_for_health(port, &mut worker).await?;
    let saved_cohorts: Value = reviewer(client.get(&cohorts))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let cohort_id = cohort["cohort"]["id"].as_str().ok_or("missing cohort ID")?;
    assert_eq!(
        saved_cohorts["cohorts"],
        json!([{"id":cohort_id,"name":"Signup drop-offs"}])
    );
    let recordings: Value = reviewer(client.get(format!("{cohorts}/{cohort_id}/recordings")))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(recordings["recordings"], json!([]));
    let listed: Value = reviewer(client.get(&alerts))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(listed["rules"][0]["condition_met"], true);
    assert_eq!(listed["rules"][0]["pending_deliveries"], 0);
    trigger().await?.error_for_status()?;
    assert_eq!(deliveries.lock().unwrap().len(), 1);

    shutdown_wrangler(&mut worker).await;
    cleanup_wrangler(&mut worker).await;
    fixture.abort();
    Ok(())
}

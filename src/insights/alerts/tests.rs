use std::sync::{
    atomic::{AtomicU8, AtomicUsize, Ordering},
    Arc, Mutex,
};

use axum::{body::Bytes, http::HeaderMap, response::IntoResponse};
use chrono::Duration;
use hmac::{Hmac, Mac};
use serde_json::Value;
use sha2::Sha256;
use tokio::{net::TcpListener, task::JoinHandle};

use super::*;
use crate::{
    feature_flags::FeatureFlagStore,
    groups::{GroupTypeMap, NoopGroupStore},
    persons::NoopPersonStore,
    pipeline::PipelineClient,
    product_analytics::ProductAnalyticsConfig,
    reviewer::ReviewerAccess,
};

const PROJECT: &str = "project-a";
const SECRET: &str = "test-secret-at-least-thirty-two-characters";

#[derive(Default)]
struct Fixtures {
    source: AtomicU8,
    value: AtomicU8,
    webhook_status: AtomicU8,
    redirected: AtomicUsize,
    deliveries: Mutex<Vec<(String, Bytes)>>,
}

async fn query(
    State(fixture): State<Arc<Fixtures>>,
    headers: HeaderMap,
    Json(query): Json<Value>,
) -> Response {
    assert_eq!(headers["authorization"], "Bearer query-secret");
    assert_eq!(query["api_key"], PROJECT);
    match query["operation"].as_str() {
        Some("insight_alert_source") => {
            assert_eq!(query["team_id"], 27);
            let now: DateTime<Utc> = serde_json::from_value(query["as_of"].clone()).unwrap();
            match fixture.source.load(Ordering::SeqCst) {
                0 => Json(json!({"latest_ingested_at": now})).into_response(),
                1 => Json(json!({"latest_ingested_at": now - Duration::hours(3)})).into_response(),
                _ => StatusCode::SERVICE_UNAVAILABLE.into_response(),
            }
        }
        Some("insight_alert_value") => {
            assert_eq!(query["event_name"], "Checkout");
            assert_eq!(query["metric"], "events.unique_users");
            assert_eq!(query["property_key"], "plan");
            assert_eq!(query["property_value"], "pro");
            let date = |name| {
                query[name]
                    .as_str()
                    .unwrap()
                    .parse::<DateTime<Utc>>()
                    .unwrap()
            };
            let start = date("date_from");
            let end = date("date_to");
            assert_eq!(start.timestamp() % 3600, 0);
            assert_eq!(end - start, Duration::hours(1));
            let offset_value = if start.timestamp().div_euclid(3600).rem_euclid(2) == 0 {
                20
            } else {
                10
            };
            let value = match fixture.value.load(Ordering::SeqCst) {
                254 => Some(offset_value),
                255 => None,
                scalar => Some(scalar),
            };
            Json(json!({"value": value})).into_response()
        }
        Some("product_funnel") => {
            let date = |name| {
                query[name]
                    .as_str()
                    .unwrap()
                    .parse::<DateTime<Utc>>()
                    .unwrap()
            };
            let end = date("date_to");
            assert_eq!(date("as_of") - end, Duration::hours(25));
            assert_eq!(end - date("date_from"), Duration::hours(1));
            assert_eq!(end.timestamp() % 3600, 0);
            assert_eq!(query["team_id"], 27);
            assert_eq!(query["panel"], "summary");
            assert_eq!(query["definition"]["steps"][1]["event"], "Purchase");
            assert!(query["definition"].get("breakdown_property").is_none());
            let measured = fixture.value.load(Ordering::SeqCst);
            if measured == 255 {
                Json(json!({"entered":0,"converted":0,"conversion_rate":null})).into_response()
            } else {
                Json(json!({"entered":100,"converted":measured,"conversion_rate":f64::from(measured) / 100.0})).into_response()
            }
        }
        _ => StatusCode::BAD_REQUEST.into_response(),
    }
}

async fn webhook(
    State(fixture): State<Arc<Fixtures>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let mut mac = Hmac::<Sha256>::new_from_slice(SECRET.as_bytes()).unwrap();
    mac.update(&body);
    let encoded = hex::encode(mac.finalize().into_bytes());
    assert_eq!(headers["x-hogflare-signature"], format!("v1={encoded}"));
    let id = headers["idempotency-key"].to_str().unwrap().to_owned();
    let payload: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(payload["event_id"], id);
    fixture.deliveries.lock().unwrap().push((id, body));
    match fixture.webhook_status.load(Ordering::SeqCst) {
        0 => (
            StatusCode::TEMPORARY_REDIRECT,
            [("location", "/unexpected")],
        )
            .into_response(),
        _ => StatusCode::NO_CONTENT.into_response(),
    }
}

async fn serve(app: Router) -> (String, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (origin, server)
}

fn app_state(origin: &str, dir: &std::path::Path) -> AppState {
    let pipeline = PipelineClient::new(
        format!("{origin}/ingest").parse().unwrap(),
        None,
        std::time::Duration::from_secs(1),
    )
    .unwrap();
    let analytics = Arc::new(ProductAnalyticsClient::new(
        ProductAnalyticsConfig::Remote {
            endpoint: format!("{origin}/query").parse().unwrap(),
            token: "query-secret".into(),
        },
    ));
    let mut state = crate::build_state(
        Arc::new(pipeline),
        None,
        None,
        Some(analytics),
        Some(27),
        Arc::new(NoopGroupStore),
        GroupTypeMap::default(),
        None,
        None,
        None,
        None,
        Arc::new(FeatureFlagStore::empty()),
        Arc::new(NoopPersonStore),
    );
    state.insights = InsightStore::for_test(dir);
    state.reviewer = ReviewerAccess::password(PROJECT.into(), "reviewer-secret");
    state.alerts = Settings::load(|name| match name {
        "HOGFLARE_ALERT_WEBHOOK_URL" => Some(format!("{origin}/webhook")),
        "HOGFLARE_ALERT_WEBHOOK_SECRET" => Some(SECRET.into()),
        "HOGFLARE_ALERT_PUBLIC_URL" => Some("https://analytics.example.test".into()),
        _ => None,
    });
    assert!(state.alerts.configured());
    state
}

fn schedule(state: &AppState) -> Schedule {
    Schedule {
        store: state.insights.clone(),
        project: PROJECT.to_owned(),
        team_id: state.posthog_team_id,
        analytics: state.analytics.clone(),
        settings: state.alerts.clone(),
    }
}

fn reviewer(request: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
    request.basic_auth("reviewer", Some("reviewer-secret"))
}

#[tokio::test]
async fn alert_routes_evaluate_and_recover_with_signed_delivery_across_restart() {
    let fixture = Arc::new(Fixtures::default());
    let (upstream, upstream_server) = serve(
        Router::new()
            .route("/query", post(query))
            .route("/webhook", post(webhook))
            .route(
                "/unexpected",
                post(|State(fixture): State<Arc<Fixtures>>| async move {
                    fixture.redirected.fetch_add(1, Ordering::SeqCst);
                }),
            )
            .with_state(fixture.clone()),
    )
    .await;
    let dir = tempfile::tempdir().unwrap();
    let state = app_state(&upstream, dir.path());
    let (origin, reviewer_server) = serve(crate::router(state.clone())).await;
    let client = reqwest::Client::new();
    let insights = format!("{origin}/analytics/api/insights");
    let saved = reviewer(client.post(&insights)).json(&json!({"name":"Checkout conversion", "query":{
        "metric":"events.unique_users","date_preset":"7d","granularity":"day","event_name":"Checkout",
        "property_key":"plan","property_value":"pro","breakdown_property":"country"
    }})).send().await.unwrap();
    assert_eq!(saved.status(), StatusCode::CREATED);
    let saved: Value = saved.json().await.unwrap();
    let id = saved["id"].as_str().unwrap();
    let alerts = format!("{insights}/{id}/alerts");
    let spec = json!({"name":"Low checkout volume","period":"hour","operator":"below","threshold":5,"enabled":true});

    assert_eq!(
        client.get(&alerts).send().await.unwrap().status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        reviewer(client.get(&alerts))
            .query(&[("api_key", "wrong")])
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        reviewer(client.post(&alerts))
            .header("origin", "https://outside.example")
            .json(&spec)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    let mut injected = spec.clone();
    injected["webhook_url"] = json!(format!("{upstream}/unexpected"));
    assert_eq!(
        reviewer(client.post(&alerts))
            .json(&injected)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNPROCESSABLE_ENTITY
    );

    let preview = format!("{alerts}/test");
    for (mode, expected) in [
        (1, "stale_source"),
        (2, "source_unavailable"),
        (0, "breached"),
    ] {
        fixture.source.store(mode, Ordering::SeqCst);
        let reading: Value = reviewer(client.post(&preview))
            .json(&spec)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(reading["state"], expected);
        assert_eq!(
            reading["value"],
            if mode == 0 { json!(0.0) } else { Value::Null }
        );
    }
    fixture.value.store(254, Ordering::SeqCst);
    let mut change = spec.clone();
    change["operator"] = json!("increase_percent");
    change["threshold"] = json!(50);
    let reading: Value = reviewer(client.post(&preview))
        .json(&change)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let value = reading["value"].as_f64().unwrap();
    assert!(value == 100.0 || value == -50.0);
    assert_eq!(
        reading["state"],
        if value > 0.0 { "breached" } else { "clear" }
    );
    fixture.value.store(0, Ordering::SeqCst);
    let reading: Value = reviewer(client.post(&preview))
        .json(&change)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(reading["state"], "value_unavailable");
    assert_eq!(reading["previous"], 0.0);
    assert!(fixture.deliveries.lock().unwrap().is_empty());

    let create = reviewer(client.post(&alerts))
        .json(&spec)
        .send()
        .await
        .unwrap();
    assert_eq!(create.status(), StatusCode::CREATED);
    let saved_rule: Value = create.json().await.unwrap();
    let alert_id = saved_rule["id"].as_str().unwrap();
    let first = state::Period::Hour.window(Utc::now(), Duration::zero()).end
        + Duration::hours(1)
        + Duration::minutes(20);
    let first_runner = schedule(&state);
    tokio::join!(first_runner.run(|| first), first_runner.run(|| first));
    assert_eq!(fixture.deliveries.lock().unwrap().len(), 1);
    assert_eq!(fixture.redirected.load(Ordering::SeqCst), 0);
    let listed: Value = reviewer(client.get(&alerts))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(listed["rules"][0]["pending_deliveries"], 1);
    assert!(listed["rules"][0]["retry_at"].is_string());

    reviewer_server.abort();
    let _ = reviewer_server.await;
    drop(first_runner);
    drop(state);
    let restarted = app_state(&upstream, dir.path());
    let second_runner = schedule(&restarted);
    let (origin, reviewer_server) = serve(crate::router(restarted)).await;
    let alerts = format!("{origin}/analytics/api/insights/{id}/alerts");
    let listed: Value = reviewer(client.get(&alerts))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(listed["rules"][0]["condition_met"], true);
    assert_eq!(listed["rules"][0]["pending_deliveries"], 1);

    // Lose a worker after it claims a pending delivery. A new one must wait until the lease expires.
    let claim_at = first + Duration::minutes(2);
    let action = Action::Claim {
        now: claim_at,
        settle_secs: 600,
    };
    let claim = store_action(&second_runner.store, PROJECT, action)
        .await
        .unwrap();
    assert!(matches!(claim, Reply::Claim(item) if matches!(item.work, Work::Deliver(_))));
    fixture.webhook_status.store(1, Ordering::SeqCst);
    second_runner.run(|| claim_at + Duration::minutes(1)).await;
    assert_eq!(fixture.deliveries.lock().unwrap().len(), 1);
    second_runner.run(|| claim_at + Duration::minutes(5)).await;
    {
        let deliveries = fixture.deliveries.lock().unwrap();
        assert_eq!(deliveries.len(), 2);
        assert_eq!(deliveries[0], deliveries[1]);
        let payload: Value = serde_json::from_slice(&deliveries[1].1).unwrap();
        assert_eq!(payload["event"], "breach");
        assert_eq!(payload["insight_id"], id);
        check_link(&payload, id);
    }

    fixture.source.store(1, Ordering::SeqCst);
    second_runner.run(|| first + Duration::hours(1)).await;
    let listed: Value = reviewer(client.get(&alerts))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(listed["rules"][0]["condition_met"], true);
    assert_eq!(listed["rules"][0]["observation"]["state"], "stale_source");
    assert_eq!(fixture.deliveries.lock().unwrap().len(), 2);

    fixture.source.store(0, Ordering::SeqCst);
    second_runner.run(|| first + Duration::hours(2)).await;
    assert_eq!(fixture.deliveries.lock().unwrap().len(), 2);
    fixture.value.store(8, Ordering::SeqCst);
    second_runner.run(|| first + Duration::hours(3)).await;
    second_runner.run(|| first + Duration::hours(4)).await;
    {
        let deliveries = fixture.deliveries.lock().unwrap();
        assert_eq!(deliveries.len(), 3);
        assert_ne!(deliveries[0].0, deliveries[2].0);
        let payload: Value = serde_json::from_slice(&deliveries[2].1).unwrap();
        assert_eq!(payload["event"], "recovery");
        assert_eq!(payload["observation"]["current"], 8.0);
    }
    let target = format!("{alerts}/{alert_id}");
    let mut paused = spec.clone();
    paused["enabled"] = json!(false);
    let updated = reviewer(client.put(&target))
        .json(&json!({"revision":1, "spec":paused}))
        .send()
        .await
        .unwrap();
    assert_eq!(updated.status(), StatusCode::OK);
    let rejected = reviewer(client.delete(&target))
        .json(&json!({"revision":1}))
        .send()
        .await
        .unwrap();
    assert_eq!(rejected.status(), StatusCode::CONFLICT);
    let deleted = reviewer(client.delete(&target))
        .json(&json!({"revision":2}))
        .send()
        .await
        .unwrap();
    assert_eq!(deleted.status(), StatusCode::OK);
    let listed: Value = reviewer(client.get(&alerts))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(listed["rules"], json!([]));

    reviewer_server.abort();
    upstream_server.abort();
}

fn check_link(payload: &Value, insight_id: &str) {
    let link = url::Url::parse(payload["insight_url"].as_str().unwrap()).unwrap();
    assert_eq!(link.host_str(), Some("analytics.example.test"));
    assert_eq!(link.path(), "/analytics");
    let params: std::collections::BTreeMap<_, _> = link.query_pairs().collect();
    assert_eq!(params["insight"], insight_id);
    for (param, bound) in [("date_from", "start"), ("date_to", "end")] {
        assert_eq!(
            params[param].parse::<DateTime<Utc>>().unwrap(),
            payload["observation"]["window"][bound]
                .as_str()
                .unwrap()
                .parse::<DateTime<Utc>>()
                .unwrap()
        );
    }
}

#[tokio::test]
async fn funnel_alerts_wait_for_mature_windows_and_distinguish_zero_conversions_from_no_entrants() {
    let fixture = Arc::new(Fixtures::default());
    fixture.webhook_status.store(1, Ordering::SeqCst);
    let (upstream, upstream_server) = serve(
        Router::new()
            .route("/query", post(query))
            .route("/webhook", post(webhook))
            .with_state(fixture.clone()),
    )
    .await;
    let dir = tempfile::tempdir().unwrap();
    let state = app_state(&upstream, dir.path());
    let id = Uuid::new_v4().to_string();
    let definition = json!({"steps":[{"event":"Signup"},{"event":"Purchase"}], "window_hours":25, "breakdown_property":"plan"});
    let saved = SavedInsight {
        id: id.clone(),
        name: "Purchase funnel".into(),
        query: [
            ("kind".into(), "funnel".into()),
            ("definition".into(), definition.to_string()),
        ]
        .into(),
        created_at: Utc::now().to_rfc3339(),
        url: format!("/analytics?insight={id}"),
    };
    assert!(matches!(
        state
            .insights
            .execute(PROJECT, Operation::Save(saved))
            .await
            .unwrap(),
        Output::One(_)
    ));
    let runner = schedule(&state);
    let (origin, reviewer_server) = serve(crate::router(state)).await;
    let client = reqwest::Client::new();
    let url = format!("{origin}/analytics/api/insights/{id}/alerts");
    let preview = format!("{url}/test");
    let spec = json!({"name":"Low funnel conversion","period":"hour","operator":"below","threshold":50,"enabled":true});
    fixture.value.store(255, Ordering::SeqCst);
    let reading: Value = reviewer(client.post(&preview))
        .json(&spec)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(reading["state"], "value_unavailable");
    assert!(reading["value"].is_null());
    let end = reading["window"]["end"]
        .as_str()
        .unwrap()
        .parse::<DateTime<Utc>>()
        .unwrap();
    let age = Utc::now() - end;
    assert!(
        age >= Duration::hours(25) + Duration::minutes(10)
            && age < Duration::hours(26) + Duration::minutes(10)
    );
    let response = reviewer(client.post(&url))
        .json(&spec)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    let start = Utc::now();
    runner.run(|| start).await;
    assert!(fixture.deliveries.lock().unwrap().is_empty());
    fixture.value.store(0, Ordering::SeqCst);
    runner.run(|| start + Duration::minutes(6)).await;
    fixture.value.store(65, Ordering::SeqCst);
    runner.run(|| start + Duration::hours(2)).await;
    {
        let deliveries = fixture.deliveries.lock().unwrap();
        assert_eq!(deliveries.len(), 2);
        for (index, (transition, percent)) in [("breach", 0.0), ("recovery", 65.0)]
            .into_iter()
            .enumerate()
        {
            let payload: Value = serde_json::from_slice(&deliveries[index].1).unwrap();
            assert_eq!(payload["event"], transition);
            assert_eq!(payload["observation"]["current"], percent);
            check_link(&payload, &id);
        }
    }
    reviewer_server.abort();
    upstream_server.abort();
}

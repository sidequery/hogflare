use std::{env, sync::Arc};

use axum::{
    extract::{DefaultBodyLimit, Request, State},
    http::{header, StatusCode},
    middleware::{from_fn_with_state, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use hogflare::{config::warehouse_config_from_env, product_analytics::ProductAnalyticsClient};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

#[derive(Clone)]
struct Service {
    client: Arc<ProductAnalyticsClient>,
    project: String,
    credential: [u8; 32],
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let project = required("POSTHOG_API_KEY")?;
    let token = required("HOGFLARE_QUERY_TOKEN")?;
    let config = warehouse_config_from_env()?
        .ok_or("Configure an analytics warehouse or HOGFLARE_ANALYTICS_LOCAL_DATABASE")?;
    let service = Service {
        project,
        credential: Sha256::digest(format!("Bearer {token}").as_bytes()).into(),
        client: Arc::new(ProductAnalyticsClient::new(config)),
    };
    let router = Router::new()
        .route("/internal/query", post(query))
        .route_layer(from_fn_with_state(service.clone(), authenticate))
        .route("/healthz", get(|| async { Json(json!({"status":"ok"})) }))
        .layer(DefaultBodyLimit::max(9 * 1024 * 1024))
        .with_state(service);
    let address = env::var("HOGFLARE_QUERY_ADDR").unwrap_or_else(|_| "127.0.0.1:4871".into());
    let listener = tokio::net::TcpListener::bind(&address).await?;
    eprintln!("Hogflare query service listening at {address}");
    axum::serve(listener, router).await?;
    Ok(())
}

fn required(name: &str) -> Result<String, String> {
    env::var(name)
        .ok()
        .filter(|v| !v.trim().is_empty())
        .ok_or_else(|| format!("{name} is required"))
}

async fn authenticate(State(service): State<Service>, request: Request, next: Next) -> Response {
    let authorization = request
        .headers()
        .get(header::AUTHORIZATION)
        .map(|v| v.as_bytes())
        .unwrap_or_default();
    if !bool::from(service.credential.ct_eq(&Sha256::digest(authorization))) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    next.run(request).await
}

async fn query(State(service): State<Service>, Json(mut query): Json<Value>) -> Response {
    let Some(fields) = query.as_object_mut() else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    if fields
        .get("api_key")
        .and_then(Value::as_str)
        .is_some_and(|key| key != service.project)
    {
        return StatusCode::FORBIDDEN.into_response();
    }
    if let Some(operation) = fields.get("operation") {
        if !matches!(
            operation.as_str(),
            Some(
                "issues"
                    | "sourcemap_upload"
                    | "ai_activity"
                    | "releases"
                    | "product_funnel"
                    | "product_retention"
                    | "experiments"
                    | "insight_alert_source"
                    | "insight_alert_value"
            )
        ) {
            return StatusCode::BAD_REQUEST.into_response();
        }
    }
    fields.insert("api_key".into(), json!(service.project));
    match service.client.execute(query).await {
        Ok(result) => ([(header::CACHE_CONTROL, "no-store")], Json(result)).into_response(),
        Err(err) => {
            eprintln!("Query failed: {err}");
            (
                StatusCode::BAD_GATEWAY,
                Json(json!({"error":"Warehouse query failed; consult query service logs."})),
            )
                .into_response()
        }
    }
}

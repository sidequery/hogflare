use crate::{product_analytics::ProductAnalyticsError, product_analytics_error_response, AppState};
use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::{json, Value};

pub(crate) fn routes() -> Router<AppState> {
    Router::new()
        .route("/analytics/api/releases", get(list).post(create))
        .route("/analytics/api/releases/:id/impact", get(impact))
        .route(
            "/static/release-ui.js",
            get(|| async {
                (
                    [("content-type", "text/javascript; charset=utf-8")],
                    include_str!("release_ui.js"),
                )
            }),
        )
}

#[derive(Deserialize)]
struct Scope {
    api_key: String,
}

#[derive(Deserialize)]
struct Range {
    api_key: String,
    date_from: DateTime<Utc>,
    date_to: DateTime<Utc>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Deployment {
    label: String,
    at: Option<DateTime<Utc>>,
    id: Option<uuid::Uuid>,
}

#[derive(Deserialize)]
struct Impact {
    api_key: String,
    conversion_event: Option<String>,
    flag: Option<String>,
    hours: Option<u32>,
}

fn error(status: StatusCode, message: &str) -> Response {
    (status, Json(json!({"error": message}))).into_response()
}

async fn query(state: &AppState, project: &str, mut parameters: Value) -> Result<Value, Response> {
    let Some(client) = &state.analytics else {
        return Err(product_analytics_error_response(
            ProductAnalyticsError::NotConfigured,
        ));
    };
    parameters["api_key"] = json!(project);
    parameters["operation"] = json!("releases");
    parameters["team_id"] = json!(state.posthog_team_id);
    client
        .execute(parameters)
        .await
        .map_err(product_analytics_error_response)
}

#[cfg_attr(target_arch = "wasm32", worker::send)]
async fn list(State(state): State<AppState>, Query(range): Query<Range>) -> Response {
    if range.date_from >= range.date_to {
        return error(StatusCode::BAD_REQUEST, "Choose a nonempty date range.");
    }
    let mut flags = match state
        .flag_control
        .markers(range.date_from, range.date_to)
        .await
    {
        Ok(value) => value,
        Err(err) => return err.into_response(),
    };
    let data = match query(
        &state,
        &range.api_key,
        json!({"view":"list","start":range.date_from,"end":range.date_to}),
    )
    .await
    {
        Ok(value) => value,
        Err(response) => return response,
    };
    flags.extend(data["markers"].as_array().into_iter().flatten().cloned());
    flags.sort_by_cached_key(|m| {
        std::cmp::Reverse((
            m["at"]
                .as_str()
                .and_then(|v| v.parse::<DateTime<Utc>>().ok()),
            m["id"].to_string(),
        ))
    });
    let truncated = flags.len() > 100;
    flags.truncate(100);
    Json(json!({"markers":flags,"truncated":truncated})).into_response()
}

#[cfg_attr(target_arch = "wasm32", worker::send)]
async fn create(
    State(state): State<AppState>,
    Query(scope): Query<Scope>,
    Json(body): Json<Deployment>,
) -> Response {
    let label = body.label.trim();
    if label.is_empty() || label.len() > 200 {
        return error(
            StatusCode::BAD_REQUEST,
            "Enter a deployment label of 1–200 bytes.",
        );
    }
    let id = body.id.unwrap_or_else(uuid::Uuid::new_v4);
    match query(
        &state,
        &scope.api_key,
        json!({"view":"create","id":id,"label":label,"at":body.at}),
    )
    .await
    {
        Ok(value) if value["conflict"] == true => error(
            StatusCode::CONFLICT,
            "A different deployment already uses this ID.",
        ),
        Ok(value) => (StatusCode::CREATED, Json(value)).into_response(),
        Err(response) => response,
    }
}

#[cfg_attr(target_arch = "wasm32", worker::send)]
async fn impact(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Query(args): Query<Impact>,
) -> Response {
    let hours = args.hours.unwrap_or(24);
    if !(1..=168).contains(&hours) {
        return error(
            StatusCode::BAD_REQUEST,
            "Choose a window between 1 and 168 hours.",
        );
    }
    let mut parameters = json!({"view":"impact","id":id,"hours":hours,"conversion_event":args.conversion_event,"flag":args.flag});
    if let Some(v) = id.strip_prefix("flag-").and_then(|s| s.parse::<u32>().ok()) {
        match state.flag_control.marker_time(v).await {
            Ok(time) => parameters["at"] = json!(time),
            Err(err) => return err.into_response(),
        }
    } else if let Ok(deployment_id) = uuid::Uuid::parse_str(&id) {
        parameters["id"] = json!(deployment_id);
    } else {
        return error(StatusCode::NOT_FOUND, "Unknown release marker.");
    }
    match query(&state, &args.api_key, parameters).await {
        Ok(value) if value.is_null() => error(StatusCode::NOT_FOUND, "Unknown release marker."),
        Ok(value) => Json(value).into_response(),
        Err(response) => response,
    }
}

use std::collections::HashMap;

use axum::{
    extract::{Query, State},
    response::{Html, IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::{
    models::{CaptureRequest, PostHogResponse},
    pipeline::PipelineEvent,
    product_analytics::ProductAnalyticsError,
    product_analytics_error_response, AppError, AppState,
};

pub(crate) fn routes() -> Router<AppState> {
    Router::new()
        .route("/errors", get(page))
        .route("/errors/", get(page))
        .route("/errors/api/inbox", get(inbox))
        .route("/errors/api/occurrences", get(occurrences))
        .route("/errors/api/status", post(update_status))
}

async fn page(axum::Extension(role): axum::Extension<crate::reviewer::AdminRole>) -> Html<String> {
    Html(crate::ui::reviewer_html(include_str!("issues_ui.html"), role))
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
enum StatusFilter {
    All,
    Active,
    Resolved,
    Ignored,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
enum Sort {
    People,
    Change,
    Latest,
}

#[derive(Deserialize, Serialize)]
struct InboxQuery {
    api_key: String,
    status: Option<StatusFilter>,
    sort: Option<Sort>,
    search: Option<String>,
    fingerprint: Option<String>,
    limit: Option<u32>,
    offset: Option<u32>,
}

#[derive(Deserialize, Serialize)]
struct OccurrencesQuery {
    api_key: String,
    fingerprint: String,
    occurrence: Option<String>,
    limit: Option<u32>,
    offset: Option<u32>,
}

#[cfg_attr(target_arch = "wasm32", worker::send)]
async fn inbox(State(state): State<AppState>, Query(query): Query<InboxQuery>) -> Response {
    read(&state, "inbox", json!(query)).await
}

#[cfg_attr(target_arch = "wasm32", worker::send)]
async fn occurrences(
    State(state): State<AppState>,
    Query(query): Query<OccurrencesQuery>,
) -> Response {
    read(&state, "occurrences", json!(query)).await
}

async fn read(state: &AppState, view: &str, mut query: Value) -> Response {
    let Some(analytics) = state.analytics.as_ref() else {
        return product_analytics_error_response(ProductAnalyticsError::NotConfigured);
    };
    query["view"] = json!(view);
    query["team_id"] = json!(state.posthog_team_id);
    match analytics.issue_query(query).await {
        Ok(data) => Json(data).into_response(),
        Err(error) => product_analytics_error_response(error),
    }
}

#[derive(Deserialize)]
struct ProjectScope {
    api_key: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StatusChange {
    fingerprint: String,
    status: String,
    reason: Option<String>,
}

#[cfg_attr(target_arch = "wasm32", worker::send)]
async fn update_status(
    State(state): State<AppState>,
    Query(scope): Query<ProjectScope>,
    Json(change): Json<StatusChange>,
) -> Result<Json<PostHogResponse>, AppError> {
    write_status(
        &state,
        &change.fingerprint,
        &scope.api_key,
        change.status,
        None,
        change.reason,
    )
    .await
}

pub(super) async fn write_status(
    state: &AppState,
    fingerprint: &str,
    api_key: &str,
    status: String,
    actor: Option<String>,
    reason: Option<String>,
) -> Result<Json<PostHogResponse>, AppError> {
    let fingerprint = fingerprint.trim();
    if fingerprint.is_empty() {
        return Err(AppError::InvalidPayload(
            "missing error issue fingerprint".into(),
        ));
    }
    let api_key = api_key.trim();
    if api_key.is_empty() {
        return Err(AppError::InvalidPayload(
            "missing error issue project api_key".into(),
        ));
    }
    if state
        .decide_api_token
        .as_deref()
        .is_some_and(|project| project != api_key)
    {
        return Err(AppError::Unauthorized(
            "project does not match this deployment".into(),
        ));
    }
    let status = status.trim().to_ascii_lowercase();
    if !matches!(status.as_str(), "active" | "resolved" | "ignored") {
        return Err(AppError::InvalidPayload(format!(
            "unsupported error issue status {status}"
        )));
    }
    let mut properties = json!({"fingerprint": fingerprint, "status": status});
    if let Some(actor) = actor.filter(|s| !s.trim().is_empty()) {
        properties["actor"] = json!(actor);
    }
    if let Some(reason) = reason.filter(|s| !s.trim().is_empty()) {
        properties["reason"] = json!(reason);
    }
    let event = PipelineEvent::from_capture(CaptureRequest {
        api_key: Some(api_key.to_owned()),
        event: "$error_issue_status".into(),
        distinct_id: format!("hogflare:error_issue:{fingerprint}"),
        properties: Some(properties),
        timestamp: Some(Utc::now()),
        context: None,
        extra: HashMap::new(),
    })
    .as_hogflare_internal()
    .with_team_id(state.posthog_team_id);
    state.pipeline.send(vec![event]).await?;
    Ok(Json(PostHogResponse::success()))
}

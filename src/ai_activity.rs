use axum::{
    extract::{Query, State},
    response::{Html, IntoResponse, Response},
    routing::get,
    Json, Router,
};
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::{product_analytics::ProductAnalyticsError, product_analytics_error_response, AppState};

pub(crate) fn routes() -> Router<AppState> {
    Router::new()
        .route("/ai-activity", get(page))
        .route("/ai-activity/", get(page))
        .route("/ai-activity/api/activity", get(activity))
}

async fn page(axum::Extension(role): axum::Extension<crate::reviewer::AdminRole>) -> Html<String> {
    Html(crate::ui::reviewer_html(include_str!("ai_activity.html"), role))
}

#[derive(Serialize, Deserialize)]
struct ActivityQuery {
    api_key: String,
    days: Option<u8>,
    group_type: Option<String>,
    group_id: Option<String>,
    dimension: Option<String>,
    label: Option<String>,
    failures_only: Option<bool>,
    offset: Option<u32>,
}

#[cfg_attr(target_arch = "wasm32", worker::send)]
async fn activity(State(state): State<AppState>, Query(query): Query<ActivityQuery>) -> Response {
    if !matches!(query.days, None | Some(1 | 7 | 30 | 90))
        || !matches!(query.dimension.as_deref(), None | Some("tool" | "client"))
        || (query.dimension.is_some() && query.group_type.is_some())
        || !matches!(
            (query.group_type.as_deref(), query.group_id.as_deref()),
            (None, None) | (Some("trace" | "session" | "event"), Some(_))
        )
        || query.group_id.as_deref().is_some_and(str::is_empty)
    {
        return (
            axum::http::StatusCode::BAD_REQUEST,
            "Invalid activity filter",
        )
            .into_response();
    }
    let Some(analytics) = state.analytics else {
        return product_analytics_error_response(ProductAnalyticsError::NotConfigured);
    };
    let mut request = json!(query);
    request["operation"] = json!("ai_activity");
    request["team_id"] = json!(state.posthog_team_id);
    match analytics.execute(request).await {
        Ok(data) => Json(data).into_response(),
        Err(error) => product_analytics_error_response(error),
    }
}

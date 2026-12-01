use axum::{
    extract::{DefaultBodyLimit, Extension, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::post,
    Json, Router,
};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::{
    product_analytics::ProductAnalyticsError, product_analytics_error_response,
    reviewer::ReviewerAccess, AppState,
};

pub(crate) fn routes() -> Router<AppState> {
    Router::new().route(
        "/errors/api/sourcemaps",
        post(upload).layer(DefaultBodyLimit::max(8 * 1024 * 1024)),
    )
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SourceMapUpload {
    release: String,
    filename: String,
    source_map: Value,
}

#[cfg_attr(target_arch = "wasm32", worker::send)]
async fn upload(
    State(state): State<AppState>,
    Extension(access): Extension<ReviewerAccess>,
    Json(upload): Json<SourceMapUpload>,
) -> Response {
    let Some(project) = access.project() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"error": "Configure a reviewer project before uploading source maps."})),
        )
            .into_response();
    };
    let Some(client) = &state.analytics else {
        return product_analytics_error_response(ProductAnalyticsError::NotConfigured);
    };
    let query = json!({
        "operation": "sourcemap_upload",
        "api_key": project,
        "release": upload.release,
        "filename": upload.filename,
        "source_map": upload.source_map,
    });
    match client.execute(query).await {
        Ok(body) => {
            let status = match body["status"].as_u64() {
                Some(400) => StatusCode::BAD_REQUEST,
                Some(409) => StatusCode::CONFLICT,
                Some(413) => StatusCode::PAYLOAD_TOO_LARGE,
                Some(503) => StatusCode::SERVICE_UNAVAILABLE,
                _ if body["uploaded"] == true => StatusCode::CREATED,
                _ => StatusCode::OK,
            };
            (status, Json(body)).into_response()
        }
        Err(err) => product_analytics_error_response(err),
    }
}

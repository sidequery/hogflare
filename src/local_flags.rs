use axum::{
    extract::{RawQuery, State},
    http::{header, HeaderMap, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

use crate::{config::ConfigError, AppState};

#[derive(Clone)]
pub(crate) struct LocalFlagAccess([u8; 32]);

impl std::fmt::Debug for LocalFlagAccess {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("LocalFlagAccess")
    }
}

impl LocalFlagAccess {
    pub(crate) fn configure(
        project: Option<&str>,
        secret: Option<String>,
    ) -> Result<Option<Self>, ConfigError> {
        let Some(secret) = secret else {
            return Ok(None);
        };
        let project = project
            .filter(|key| !key.trim().is_empty())
            .ok_or(ConfigError::MissingVar("POSTHOG_API_KEY"))?;
        if secret == project
            || secret.is_empty()
            || !secret.bytes().all(|byte| byte.is_ascii_graphic())
        {
            return Err(ConfigError::InvalidSetting(
                "HOGFLARE_LOCAL_FLAG_SECRET must be a nonempty bearer token distinct from POSTHOG_API_KEY",
            ));
        }
        Ok(Some(Self(Sha256::digest(secret.as_bytes()).into())))
    }

    fn permits(&self, headers: &HeaderMap) -> bool {
        let mut values = headers.get_all(header::AUTHORIZATION).iter();
        let Some((scheme, credential)) = values
            .next()
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.split_once(' '))
        else {
            return false;
        };
        scheme.eq_ignore_ascii_case("bearer")
            && values.next().is_none()
            && bool::from(self.0.ct_eq(&Sha256::digest(credential.as_bytes())))
    }
}

pub(crate) fn routes() -> Router<AppState> {
    Router::new()
        .route("/flags/definitions", get(definitions))
        .route("/flags/definitions/", get(definitions))
        .route("/api/feature_flag/local_evaluation", get(definitions))
        .route("/api/feature_flag/local_evaluation/", get(definitions))
}

#[cfg_attr(target_arch = "wasm32", worker::send)]
async fn definitions(
    State(state): State<AppState>,
    RawQuery(query): RawQuery,
    headers: HeaderMap,
) -> Response {
    let mut tokens = url::form_urlencoded::parse(query.as_deref().unwrap_or_default().as_bytes())
        .filter_map(|(name, value)| (name == "token").then_some(value));
    let project = state.ingest_project_token.as_deref();
    let supplied = tokens.next();
    if project.is_none()
        || supplied.as_deref() != project
        || tokens.next().is_some()
        || !state
            .local_flag_access
            .as_ref()
            .is_some_and(|access| access.permits(&headers))
    {
        let mut response = (
            StatusCode::UNAUTHORIZED,
            Json(serde_json::json!({"detail": "Invalid project token or flag definitions credential"})),
        )
            .into_response();
        response
            .headers_mut()
            .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
        return no_store(response);
    }

    let (revision, store) = match state
        .flag_control
        .effective_revision(&state.feature_flags)
        .await
    {
        Ok(snapshot) => snapshot,
        Err(error) => return no_store(error.into_response()),
    };
    let body = store.local_definitions(&state.group_type_map).to_string();
    let mut fingerprint = Sha256::new();
    fingerprint.update(project.unwrap_or_default().as_bytes());
    fingerprint.update([0]);
    fingerprint.update(revision.to_be_bytes());
    fingerprint.update(body.as_bytes());
    let etag = format!("\"{}\"", hex::encode(fingerprint.finalize()));
    let unchanged = headers
        .get_all(header::IF_NONE_MATCH)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .map(str::trim)
        .any(|value| value == "*" || value.strip_prefix("W/").unwrap_or(value) == etag);
    let mut response = if unchanged {
        StatusCode::NOT_MODIFIED.into_response()
    } else {
        ([(header::CONTENT_TYPE, "application/json")], body).into_response()
    };
    if let Ok(value) = HeaderValue::from_str(&etag) {
        response.headers_mut().insert(header::ETAG, value);
    }
    no_store(response)
}

fn no_store(mut response: Response) -> Response {
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("private, no-store"),
    );
    response
}

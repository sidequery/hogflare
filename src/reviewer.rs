pub mod access;
use axum::{
    extract::{Request, State},
    http::{header, HeaderMap, HeaderValue, Method, StatusCode, Uri},
    middleware::Next,
    response::{IntoResponse, Response},
};
use base64::{engine::general_purpose::STANDARD, Engine};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use url::form_urlencoded;

/// The project is fixed by the deployment. The capture token is public and never authenticates a reviewer.
#[derive(Clone, Default)]
pub enum ReviewerAccess {
    #[default]
    Disabled,
    Cloudflare {
        project: String,
        policy: access::AccessPolicy,
    },
    Password {
        project: String,
        digest: [u8; 32],
    },
    Local {
        project: Option<String>,
    },
}

impl ReviewerAccess {
    pub fn password(project: String, password: &str) -> Self {
        let credential = format!("Basic {}", STANDARD.encode(format!("reviewer:{password}")));
        Self::Password {
            project,
            digest: Sha256::digest(credential.as_bytes()).into(),
        }
    }

    pub fn project(&self) -> Option<&str> {
        match self {
            Self::Password { project, .. } | Self::Cloudflare { project, .. } => Some(project),
            Self::Local { project } => project.as_deref(),
            Self::Disabled => None,
        }
    }
}

impl std::fmt::Debug for ReviewerAccess {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Password { .. } => "Password",
            Self::Cloudflare { .. } => "Cloudflare Access",
            Self::Local { .. } => "Local",
            Self::Disabled => "Disabled",
        })
    }
}

#[derive(Clone, Copy, PartialEq, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum AdminRole {
    Viewer,
    Publisher,
}

pub(crate) async fn session(
    axum::Extension(role): axum::Extension<AdminRole>,
) -> impl IntoResponse {
    axum::Json(serde_json::json!({"role":role}))
}

#[cfg_attr(target_arch = "wasm32", worker::send)]
pub async fn authorize(
    State(access): State<ReviewerAccess>,
    mut request: Request,
    next: Next,
) -> Response {
    let authority = request
        .uri()
        .authority()
        .map(|value| value.as_str())
        .or_else(|| {
            request
                .headers()
                .get(header::HOST)
                .and_then(|v| v.to_str().ok())
        });
    let mut role = AdminRole::Publisher;
    match &access {
        ReviewerAccess::Cloudflare { policy, .. } => {
            role = match policy.authenticate(request.headers()).await {
                Ok(role) => role,
                Err(access::AuthError::Invalid) => {
                    return denied(
                        StatusCode::UNAUTHORIZED,
                        "A valid Cloudflare Access application token is required.",
                    )
                }
                Err(access::AuthError::Unavailable) => {
                    return denied(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "Cloudflare Access signing keys are unavailable.",
                    )
                }
            };
            let route = request
                .extensions()
                .get::<axum::extract::MatchedPath>()
                .map(|v| v.as_str());
            let query = request.method() == Method::POST
                && matches!(
                    route,
                    Some(
                        "/analytics/api/behavioral-insights"
                            | "/feature-flags/api/preview"
                            | "/analytics/api/insights/:id/alerts/test"
                    )
                );
            if role == AdminRole::Viewer
                && !matches!(*request.method(), Method::GET | Method::HEAD)
                && !query
            {
                return denied(StatusCode::FORBIDDEN, "Publisher access is required.");
            }
        }
        ReviewerAccess::Disabled => {
            return denied(
                StatusCode::SERVICE_UNAVAILABLE,
                "Reviewer access is not configured.",
            )
        }
        ReviewerAccess::Password { digest, .. } => {
            let credential = request
                .headers()
                .get(header::AUTHORIZATION)
                .map(|v| v.as_bytes())
                .unwrap_or_default();
            if !bool::from(digest.ct_eq(&Sha256::digest(credential))) {
                let mut response = denied(
                    StatusCode::UNAUTHORIZED,
                    "Sign in with the Hogflare reviewer account.",
                );
                response.headers_mut().insert(
                    header::WWW_AUTHENTICATE,
                    HeaderValue::from_static("Basic realm=\"Hogflare\", charset=\"UTF-8\""),
                );
                return response;
            }
        }
        ReviewerAccess::Local { .. } => {
            if !authority.is_some_and(loopback_authority) {
                return denied(
                    StatusCode::FORBIDDEN,
                    "Local review requires a loopback hostname.",
                );
            }
        }
    }
    if request.method() != Method::GET
        && request.method() != Method::HEAD
        && !same_origin(request.headers(), authority)
    {
        return denied(StatusCode::FORBIDDEN, "Cross-origin writes are disabled.");
    }
    if let Some(project) = access.project() {
        let uri = match bind_query(request.uri(), project) {
            Ok(uri) => uri,
            Err(()) => {
                return denied(
                    StatusCode::FORBIDDEN,
                    "This deployment serves a different project.",
                )
            }
        };
        *request.uri_mut() = uri;
    }
    request.extensions_mut().insert(access);
    request.extensions_mut().insert(role);
    let mut response = next.run(request).await;
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("private, no-store"),
    );
    response
}

fn denied(status: StatusCode, text: &'static str) -> Response {
    (status, [(header::CACHE_CONTROL, "no-store")], text).into_response()
}

fn loopback_authority(value: &str) -> bool {
    value
        .parse::<http::uri::Authority>()
        .is_ok_and(|authority| {
            let host = authority.host().trim_matches(['[', ']']);
            host.eq_ignore_ascii_case("localhost")
                || host
                    .parse::<std::net::IpAddr>()
                    .is_ok_and(|ip| ip.is_loopback())
        })
}

fn same_origin(headers: &HeaderMap, authority: Option<&str>) -> bool {
    if headers
        .get("sec-fetch-site")
        .is_some_and(|v| v == "cross-site")
    {
        return false;
    }
    let Some(origin) = headers.get(header::ORIGIN) else {
        return true;
    };
    let Ok(uri) = origin.to_str().unwrap_or_default().parse::<Uri>() else {
        return false;
    };
    matches!(uri.scheme_str(), Some("http" | "https"))
        && uri
            .authority()
            .zip(authority)
            .is_some_and(|(origin_host, host)| origin_host.as_str().eq_ignore_ascii_case(host))
}

fn bind_query(uri: &Uri, project: &str) -> Result<Uri, ()> {
    let mut query = form_urlencoded::Serializer::new(String::new());
    for (name, value) in form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes()) {
        if name == "api_key" {
            if !value.is_empty() && value != project {
                return Err(());
            }
        } else {
            query.append_pair(&name, &value);
        }
    }
    query.append_pair("api_key", project);
    let mut parts = uri.clone().into_parts();
    parts.path_and_query = Some(
        format!("{}?{}", uri.path(), query.finish())
            .parse()
            .map_err(|_| ())?,
    );
    Uri::from_parts(parts).map_err(|_| ())
}

/// An on-demand diagnostic. A successful stream write and a queryable Iceberg row
/// are separate milestones, so configuration alone is never reported as evidence of delivery.
#[cfg_attr(target_arch = "wasm32", worker::send)]
pub(crate) async fn readiness(
    State(state): State<crate::AppState>,
    axum::Extension(access): axum::Extension<ReviewerAccess>,
) -> axum::Json<serde_json::Value> {
    use crate::{
        product_analytics::ProductAnalyticsQuery,
        replay::{ReplayEventsQuery, ReplaySessionsQuery},
    };
    use serde_json::json;
    let project = access.project().map(str::to_owned);
    let mut checks = vec![
        json!({"name":"ingest","status":"configured","detail":"Send an SDK event, then check the latest warehouse event after the sink roll interval."}),
    ];
    let mut ready = true;
    if let Some(replay) = state.replay.as_ref() {
        let query = ReplayEventsQuery {
            api_key: project.clone(),
            limit: Some(1),
            ..Default::default()
        };
        match replay.search_events(query).await {
            Ok(result) => match result.events.first() {
                Some(event) => checks.push(json!({"name":"warehouse","status":"ready","detail":"A project event is visible in the events table.","last_seen":event.created_at})),
                None => checks.push(json!({"name":"warehouse","status":"empty","detail":"No project events are visible yet. Send an SDK event and allow for sink buffering."})),
            },
            Err(_) => {
                ready = false;
                checks.push(json!({"name":"warehouse","status":"unavailable","detail":"Check warehouse credentials, table name, and sink health."}));
            }
        }
        if state.session_recording_endpoint.is_some() {
            let query = ReplaySessionsQuery {
                api_key: project.clone(),
                limit: Some(1),
                ..Default::default()
            };
            match replay.list_sessions(query).await {
                Ok(result) => match result.sessions.first() {
                    Some(session) => checks.push(json!({"name":"replay","status":"ready","detail":"A project recording is visible.","last_seen":session.last_seen})),
                    None => checks.push(json!({"name":"replay","status":"empty","detail":"Open an instrumented page with recording enabled, then check the replay sink."})),
                },
                Err(_) => {
                    ready = false;
                    checks.push(json!({"name":"replay","status":"unavailable","detail":"The recording warehouse query failed."}));
                }
            }
        } else {
            checks.push(json!({"name":"replay","status":"disabled","detail":"Set POSTHOG_SESSION_RECORDING_ENDPOINT to enable recording."}));
        }
    } else {
        ready = false;
        checks.push(json!({"name":"warehouse","status":"disabled","detail":"Configure the reviewer warehouse account, bucket and read token."}));
        checks.push(json!({"name":"replay","status":"disabled","detail":"Configure warehouse reads to inspect recordings."}));
    }
    let analytics = if let Some(client) = state.analytics {
        let now = chrono::Utc::now();
        let query = ProductAnalyticsQuery {
            api_key: project,
            panel: Some("series".into()),
            date_from: Some(
                (now - chrono::Duration::days(1))
                    .format("%Y-%m-%d")
                    .to_string(),
            ),
            date_to: Some(now.format("%Y-%m-%d").to_string()),
            ..Default::default()
        };
        if client.query(query).await.is_ok() {
            json!({"name":"analytics","status":"ready","detail":"The query service answered a project trend query."})
        } else {
            ready = false;
            json!({"name":"analytics","status":"unavailable","detail":"Check the query service URL, service token and warehouse access."})
        }
    } else {
        ready = false;
        json!({"name":"analytics","status":"disabled","detail":"Configure the native query service and HOGFLARE_QUERY_URL."})
    };
    checks.push(analytics);
    axum::Json(json!({"status":if ready {"ready"} else {"degraded"}, "checks":checks}))
}

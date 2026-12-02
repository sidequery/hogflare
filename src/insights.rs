use std::collections::BTreeMap;

use axum::{
    extract::{DefaultBodyLimit, FromRef, Path, Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::json;
use uuid::Uuid;

pub(crate) mod access;
pub(crate) mod alerts;
pub(crate) mod behavioral;
mod cohorts;
mod dashboards;
#[cfg(target_arch = "wasm32")]
mod durable;
#[cfg(not(target_arch = "wasm32"))]
mod file;
#[cfg(target_arch = "wasm32")]
pub use durable::InsightDurableObject;
#[cfg(target_arch = "wasm32")]
pub(crate) use durable::InsightStore;
#[cfg(not(target_arch = "wasm32"))]
pub(crate) use file::InsightStore;

impl FromRef<crate::AppState> for InsightStore {
    fn from_ref(state: &crate::AppState) -> Self {
        state.insights.clone()
    }
}

pub(crate) fn routes<S>() -> Router<S>
where
    S: Clone + Send + Sync + 'static,
    InsightStore: FromRef<S>,
    behavioral::Warehouse: FromRef<S>,
{
    Router::new()
        .merge(dashboards::routes())
        .route("/analytics/api/insights", get(list).post(create))
        .route("/analytics/api/insights/:id", get(open))
        .layer(DefaultBodyLimit::max(32 * 1024))
}

// Store the URL-shaped query definition. Only fields interpreted by the analyst UI
// belong here; a reopened insight always gets its project scope from the reviewer.
const QUERY_FIELDS: &[&str] = &[
    "date_preset",
    "date_from",
    "date_to",
    "granularity",
    "metric",
    "dimension",
    "event_name",
    "distinct_id",
    "session_id",
    "url",
    "semantic_filters",
    "property_key",
    "property_value",
    "breakdown_property",
    "compare_previous",
    "limit",
];

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NewInsight {
    name: String,
    query: BTreeMap<String, String>,
    import_id: Option<Uuid>,
}

#[derive(Debug, Deserialize, Serialize)]
struct SavedInsight {
    id: String,
    name: String,
    query: BTreeMap<String, String>,
    created_at: String,
    url: String,
}

#[derive(Deserialize, Serialize)]
struct Page {
    insights: Vec<SavedInsight>,
    next_cursor: Option<String>,
}

impl Page {
    fn from_rows(mut rows: Vec<SavedInsight>, limit: usize) -> Self {
        let has_more = rows.len() > limit;
        rows.truncate(limit);
        let next_cursor = rows.last().filter(|_| has_more).map(|row| row.id.clone());
        Self {
            insights: rows,
            next_cursor,
        }
    }
}

#[derive(Deserialize, Serialize)]
enum Operation {
    Cohort(cohorts::Action),
    Alert(alerts::Action),
    Dashboard(dashboards::Action),
    Save(SavedInsight),
    Open(String),
    ReadAccess(String),
    SetAccess {
        id: String,
        digest: Option<String>,
    },
    List {
        cursor: Option<String>,
        limit: usize,
    },
}

#[derive(Deserialize, Serialize)]
#[serde(untagged)]
enum Output {
    Cohort(cohorts::Reply),
    Alert(alerts::Reply),
    Dashboard(dashboards::ResultBody),
    One(SavedInsight),
    Page(Page),
    Access { digest: Option<String> },
    Missing,
}

#[derive(Deserialize)]
struct Scope {
    api_key: String,
    cursor: Option<String>,
    limit: Option<usize>,
}

fn error(status: StatusCode, message: &str) -> Response {
    (status, Json(json!({"error": message}))).into_response()
}

fn parse_id(id: &str) -> Option<String> {
    Uuid::parse_str(id).ok().map(|uuid| uuid.to_string())
}

fn import_id(id: Option<Uuid>) -> Result<Option<String>, Response> {
    match id {
        Some(value) if value.get_version_num() == 5 => Ok(Some(value.to_string())),
        Some(_) => Err(error(StatusCode::BAD_REQUEST, "Import IDs must be UUIDv5.")),
        None => Ok(None),
    }
}

// Imported UUIDv5 keys sort below timestamp-ordered reviewer saves in both stores.
fn insight_storage_key(id: &str) -> String {
    if id.as_bytes().get(14) == Some(&b'5') {
        format!("!{id}")
    } else {
        id.to_owned()
    }
}

#[cfg_attr(target_arch = "wasm32", worker::send)]
async fn create(
    State(store): State<InsightStore>,
    State(warehouse): State<behavioral::Warehouse>,
    Query(scope): Query<Scope>,
    Json(mut body): Json<NewInsight>,
) -> Response {
    let name = body.name.trim();
    if name.is_empty() || name.chars().count() > 120 {
        return error(
            StatusCode::BAD_REQUEST,
            "Use a name between 1 and 120 characters.",
        );
    }
    let kind = if body.query.contains_key("kind") {
        if scope.api_key.trim().is_empty() {
            return error(StatusCode::BAD_REQUEST, "A project is required.");
        }
        match behavioral::validate_saved(&warehouse, &scope.api_key, &mut body.query).await {
            Ok(kind) => Some(kind),
            Err(response) => return response,
        }
    } else if body
        .query
        .keys()
        .any(|key| !QUERY_FIELDS.contains(&key.as_str()))
    {
        return error(
            StatusCode::BAD_REQUEST,
            "The insight contains an unsupported query field.",
        );
    } else {
        None
    };
    let now = Utc::now();
    let mut random = [0; 10];
    if getrandom::getrandom(&mut random).is_err() {
        return error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Could not allocate an insight ID.",
        );
    }
    // UUIDv7 makes the same newest-first cursor work in the directory and DO stores.
    let imported = match import_id(body.import_id) {
        Ok(value) => value,
        Err(response) => return response,
    };
    let id = imported.unwrap_or_else(|| {
        uuid::Builder::from_unix_timestamp_millis(now.timestamp_millis() as u64, &random)
            .into_uuid()
            .to_string()
    });
    let record = SavedInsight {
        url: format!(
            "{}?insight={id}",
            kind.map_or("/analytics", |kind| kind.path())
        ),
        id,
        name: name.to_string(),
        query: body.query,
        created_at: now.to_rfc3339(),
    };
    if body.import_id.is_some() {
        let expected = (record.name.clone(), record.query.clone());
        if scope.api_key.trim().is_empty() {
            return error(StatusCode::BAD_REQUEST, "A project is required.");
        }
        return match store.execute(&scope.api_key, Operation::Save(record)).await {
            Ok(Output::One(saved)) if (&saved.name, &saved.query) == (&expected.0, &expected.1) => {
                (StatusCode::OK, Json(saved)).into_response()
            }
            Ok(Output::One(_)) => error(
                StatusCode::CONFLICT,
                "Imported insight already exists with another definition.",
            ),
            _ => error(
                StatusCode::SERVICE_UNAVAILABLE,
                "Saved insight storage is unavailable.",
            ),
        };
    }
    execute(store, scope, Operation::Save(record), StatusCode::CREATED).await
}

#[cfg_attr(target_arch = "wasm32", worker::send)]
async fn list(State(store): State<InsightStore>, Query(scope): Query<Scope>) -> Response {
    let cursor = match &scope.cursor {
        Some(raw) => match parse_id(raw) {
            Some(id) => Some(id),
            None => return error(StatusCode::BAD_REQUEST, "Invalid insight cursor."),
        },
        None => None,
    };
    let limit = scope.limit.unwrap_or(50).clamp(1, 100);
    execute(
        store,
        scope,
        Operation::List { cursor, limit },
        StatusCode::OK,
    )
    .await
}

#[cfg_attr(target_arch = "wasm32", worker::send)]
async fn open(
    State(store): State<InsightStore>,
    Query(scope): Query<Scope>,
    Path(id): Path<String>,
) -> Response {
    let Some(id) = parse_id(&id) else {
        return error(StatusCode::NOT_FOUND, "Insight not found.");
    };
    execute(store, scope, Operation::Open(id), StatusCode::OK).await
}

async fn execute(
    store: InsightStore,
    scope: Scope,
    operation: Operation,
    status: StatusCode,
) -> Response {
    if scope.api_key.trim().is_empty() {
        return error(
            StatusCode::BAD_REQUEST,
            "A project is required to use saved insights.",
        );
    }
    match store.execute(&scope.api_key, operation).await {
        Ok(Output::Missing) => error(StatusCode::NOT_FOUND, "Insight not found."),
        Ok(output) => (status, Json(output)).into_response(),
        Err(err) => {
            tracing::error!(error = %err, "saved insight storage unavailable");
            error(
                StatusCode::SERVICE_UNAVAILABLE,
                "Saved insight storage is unavailable.",
            )
        }
    }
}

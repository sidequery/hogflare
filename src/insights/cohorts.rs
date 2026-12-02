use super::{
    behavioral::{Kind, Warehouse},
    error, parse_id, InsightStore, Operation, Output, Scope,
};
use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use uuid::Uuid;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Source {
    definition: Value,
    date_from: String,
    date_to: String,
    as_of: String,
    step: usize,
    cohort: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    bucket: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    breakdown_value: Option<String>,
}

#[derive(Deserialize, Serialize)]
pub(super) struct Cohort {
    pub(super) id: String,
    name: String,
    source: Source,
}

#[derive(Deserialize, Serialize)]
pub(super) enum Action {
    Save(Cohort),
    Get(String),
    List {
        before: Option<String>,
        limit: usize,
    },
}

#[derive(Deserialize, Serialize)]
pub(super) struct ListItem {
    id: String,
    name: String,
}

#[derive(Deserialize, Serialize)]
#[serde(untagged)]
pub(super) enum Reply {
    One {
        cohort: Cohort,
    },
    Page {
        cohorts: Vec<ListItem>,
        next_cursor: Option<String>,
    },
}

pub(super) fn page(mut cohorts: Vec<Cohort>, limit: usize) -> Reply {
    let more = cohorts.len() > limit;
    cohorts.truncate(limit);
    let next_cursor = cohorts.last().filter(|_| more).map(|row| row.id.clone());
    Reply::Page {
        cohorts: cohorts
            .into_iter()
            .map(|c| ListItem {
                id: c.id,
                name: c.name,
            })
            .collect(),
        next_cursor,
    }
}

pub(super) fn routes() -> Router<crate::AppState> {
    Router::new()
        .route("/analytics/api/cohorts", get(list).post(create))
        .route("/analytics/api/cohorts/:id/recordings", get(recordings))
}

async fn execute(store: &InsightStore, project: &str, action: Action) -> Result<Reply, Response> {
    if project.trim().is_empty() {
        return Err(error(StatusCode::BAD_REQUEST, "A project is required."));
    }
    match store.execute(project, Operation::Cohort(action)).await {
        Ok(Output::Cohort(reply)) => Ok(reply),
        Ok(Output::Missing) => Err(error(StatusCode::NOT_FOUND, "Cohort not found.")),
        _ => Err(error(
            StatusCode::SERVICE_UNAVAILABLE,
            "Cohort storage is unavailable.",
        )),
    }
}

pub(super) async fn source(
    store: &InsightStore,
    project: &str,
    id: &str,
) -> Result<Value, Response> {
    let id = parse_id(id).ok_or_else(|| error(StatusCode::BAD_REQUEST, "Invalid cohort ID."))?;
    match execute(store, project, Action::Get(id)).await? {
        Reply::One { cohort } => Ok(json!(cohort.source)),
        _ => Err(error(
            StatusCode::SERVICE_UNAVAILABLE,
            "Could not read cohort.",
        )),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NewCohort {
    name: String,
    source: Source,
}

#[cfg_attr(target_arch = "wasm32", worker::send)]
async fn create(
    State(store): State<InsightStore>,
    State(warehouse): State<Warehouse>,
    Query(scope): Query<Scope>,
    Json(mut body): Json<NewCohort>,
) -> Result<Response, Response> {
    let name = body.name.trim();
    if name.is_empty() || name.chars().count() > 120 {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "Use a cohort name between 1 and 120 characters.",
        ));
    }
    let mut payload = json!(body.source);
    payload["panel"] = json!("validate_cohort");
    let validated = warehouse
        .execute(&scope.api_key, Kind::Funnel, payload)
        .await?;
    if !validated["definition"].is_object() {
        return Err(error(
            StatusCode::BAD_GATEWAY,
            "Could not validate the funnel.",
        ));
    }
    body.source.definition = validated["definition"].clone();
    let cohort = Cohort {
        id: Uuid::new_v4().to_string(),
        name: name.to_owned(),
        source: body.source,
    };
    let saved = execute(&store, &scope.api_key, Action::Save(cohort)).await?;
    Ok((StatusCode::CREATED, Json(saved)).into_response())
}

#[cfg_attr(target_arch = "wasm32", worker::send)]
async fn list(
    State(store): State<InsightStore>,
    Query(scope): Query<Scope>,
) -> Result<Json<Reply>, Response> {
    let before = scope
        .cursor
        .as_deref()
        .map(|cursor| {
            parse_id(cursor).ok_or_else(|| error(StatusCode::BAD_REQUEST, "Invalid cohort cursor."))
        })
        .transpose()?;
    let limit = scope.limit.unwrap_or(50).clamp(1, 100);
    execute(&store, &scope.api_key, Action::List { before, limit })
        .await
        .map(Json)
}

#[derive(Deserialize)]
struct RecordingQuery {
    api_key: String,
    before_time: Option<String>,
    after_session: Option<String>,
}

#[cfg_attr(target_arch = "wasm32", worker::send)]
async fn recordings(
    State(store): State<InsightStore>,
    State(warehouse): State<Warehouse>,
    Path(id): Path<String>,
    Query(query): Query<RecordingQuery>,
) -> Result<Json<Value>, Response> {
    let source = source(&store, &query.api_key, &id).await?;
    warehouse
        .execute(
            &query.api_key,
            Kind::Funnel,
            json!({"panel":"cohort_recordings","source":source,
                   "before_time":query.before_time,"after_session":query.after_session}),
        )
        .await
        .map(Json)
}

use super::{error, parse_id, InsightStore, Operation, Output, Scope};
use axum::{
    extract::{FromRef, Path, Query, State},
    http::StatusCode,
    response::{Html, IntoResponse, Response},
    routing::get,
    Json, Router,
};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use uuid::Uuid;

#[derive(Serialize, Deserialize)]
pub(super) struct Dashboard {
    pub id: String,
    pub name: String,
    pub tiles: Vec<String>,
    pub revision: u32,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Draft {
    name: String,
    tiles: Vec<String>,
    revision: Option<u32>,
    import_id: Option<Uuid>,
}

#[derive(Serialize, Deserialize)]
pub(super) enum Action {
    List {
        cursor: Option<String>,
        limit: usize,
    },
    Open(String),
    Write(Dashboard),
}

#[derive(Serialize, Deserialize)]
pub(super) enum ResultBody {
    Page {
        dashboards: Vec<Dashboard>,
        next_cursor: Option<String>,
    },
    Board(Dashboard),
    Missing,
    Conflict,
}

pub(super) fn page(mut dashboards: Vec<Dashboard>, limit: usize) -> ResultBody {
    let more = dashboards.len() > limit;
    dashboards.truncate(limit);
    let next_cursor = dashboards.last().filter(|_| more).map(|d| d.id.clone());
    ResultBody::Page {
        dashboards,
        next_cursor,
    }
}

pub(super) fn routes<S>() -> Router<S>
where
    S: Clone + Send + Sync + 'static,
    InsightStore: FromRef<S>,
{
    Router::new()
        .route("/dashboards", get(scene))
        .route("/dashboards/", get(scene))
        .route("/analytics/api/dashboards", get(list).post(create))
        .route("/analytics/api/dashboards/:id", get(open).put(update))
}

async fn scene(axum::Extension(role): axum::Extension<crate::reviewer::AdminRole>) -> Html<String> {
    Html(crate::ui::reviewer_html(include_str!("../dashboards.html"), role))
}

#[cfg_attr(target_arch = "wasm32", worker::send)]
async fn list(State(store): State<InsightStore>, Query(scope): Query<Scope>) -> Response {
    let cursor = scope.cursor.as_deref().and_then(parse_id);
    if scope.cursor.is_some() && cursor.is_none() {
        return error(StatusCode::BAD_REQUEST, "Invalid dashboard cursor.");
    }
    let limit = scope.limit.unwrap_or(50).clamp(1, 100);
    run(store, scope, Action::List { cursor, limit }, StatusCode::OK).await
}

#[cfg_attr(target_arch = "wasm32", worker::send)]
async fn open(
    State(store): State<InsightStore>,
    Query(scope): Query<Scope>,
    Path(raw): Path<String>,
) -> Response {
    let Some(id) = parse_id(&raw) else {
        return missing();
    };
    run(store, scope, Action::Open(id), StatusCode::OK).await
}

#[cfg_attr(target_arch = "wasm32", worker::send)]
async fn create(
    State(store): State<InsightStore>,
    Query(scope): Query<Scope>,
    Json(draft): Json<Draft>,
) -> Response {
    if draft.revision.is_some() {
        return error(
            StatusCode::BAD_REQUEST,
            "Omit revision when creating a dashboard.",
        );
    }
    let id = match super::import_id(draft.import_id) {
        Ok(value) => value.unwrap_or_else(|| Uuid::now_v7().to_string()),
        Err(response) => return response,
    };
    write(store, scope, id, 1, draft, StatusCode::CREATED).await
}

#[cfg_attr(target_arch = "wasm32", worker::send)]
async fn update(
    State(store): State<InsightStore>,
    Query(scope): Query<Scope>,
    Path(raw): Path<String>,
    Json(draft): Json<Draft>,
) -> Response {
    if draft.import_id.is_some() {
        return error(
            StatusCode::BAD_REQUEST,
            "Omit import_id when editing a dashboard.",
        );
    }
    let Some(id) = parse_id(&raw) else {
        return missing();
    };
    let Some(revision) = draft
        .revision
        .filter(|n| *n > 0)
        .and_then(|n| n.checked_add(1))
    else {
        return error(
            StatusCode::BAD_REQUEST,
            "Supply the current dashboard revision.",
        );
    };
    write(store, scope, id, revision, draft, StatusCode::OK).await
}

async fn write(
    store: InsightStore,
    scope: Scope,
    id: String,
    revision: u32,
    draft: Draft,
    status: StatusCode,
) -> Response {
    if scope.api_key.trim().is_empty() {
        return error(StatusCode::BAD_REQUEST, "A project is required.");
    }
    let name = draft.name.trim();
    if name.is_empty() || name.chars().count() > 120 || draft.tiles.len() > 32 {
        return error(
            StatusCode::BAD_REQUEST,
            "Use a name of 1–120 characters and up to 32 saved insights.",
        );
    }
    let mut seen = HashSet::new();
    let mut tiles = Vec::with_capacity(draft.tiles.len());
    for raw in draft.tiles {
        let Some(id) = parse_id(&raw) else {
            return error(StatusCode::BAD_REQUEST, "Invalid saved insight ID.");
        };
        if !seen.insert(id.clone()) {
            return error(
                StatusCode::BAD_REQUEST,
                "A saved insight may appear only once.",
            );
        }
        // Saved insights are immutable, so an existing project-scoped reference remains valid.
        match store
            .execute(&scope.api_key, Operation::Open(id.clone()))
            .await
        {
            Ok(Output::One(_)) => tiles.push(id),
            Ok(Output::Missing) => {
                return error(
                    StatusCode::BAD_REQUEST,
                    "A selected insight is unavailable in this project.",
                )
            }
            _ => return unavailable(),
        }
    }
    let board = Dashboard {
        id,
        name: name.into(),
        tiles,
        revision,
    };
    run(store, scope, Action::Write(board), status).await
}

fn missing() -> Response {
    error(StatusCode::NOT_FOUND, "Dashboard not found.")
}
fn unavailable() -> Response {
    error(
        StatusCode::SERVICE_UNAVAILABLE,
        "Dashboard storage is unavailable.",
    )
}

async fn run(store: InsightStore, scope: Scope, action: Action, status: StatusCode) -> Response {
    if scope.api_key.trim().is_empty() {
        return error(StatusCode::BAD_REQUEST, "A project is required.");
    }
    match store
        .execute(&scope.api_key, Operation::Dashboard(action))
        .await
    {
        Ok(Output::Dashboard(ResultBody::Board(board))) => (status, Json(board)).into_response(),
        Ok(Output::Dashboard(ResultBody::Page {
            dashboards,
            next_cursor,
        })) => Json(serde_json::json!({ "dashboards": dashboards, "next_cursor": next_cursor }))
            .into_response(),
        Ok(Output::Dashboard(ResultBody::Missing)) => missing(),
        Ok(Output::Dashboard(ResultBody::Conflict)) => error(
            StatusCode::CONFLICT,
            "Another reviewer changed this dashboard. Reload it to use the latest revision.",
        ),
        _ => unavailable(),
    }
}

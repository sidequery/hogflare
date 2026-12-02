use super::{
    access::{chart_query, Dates},
    error, SavedInsight, Scope,
};
use crate::{product_analytics::ProductAnalyticsClient, AppState};
use axum::{
    extract::{DefaultBodyLimit, FromRef, Query, State},
    http::StatusCode,
    response::{Html, IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::{collections::BTreeMap, sync::Arc};

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Kind {
    Funnel,
    Retention,
}

impl Kind {
    pub(super) fn path(self) -> &'static str {
        match self {
            Self::Funnel => "/analytics/funnels",
            Self::Retention => "/analytics/retention",
        }
    }

    fn operation(self) -> &'static str {
        match self {
            Self::Funnel => "product_funnel",
            Self::Retention => "product_retention",
        }
    }
}

#[derive(Clone, Default)]
pub(crate) struct Warehouse {
    client: Option<Arc<ProductAnalyticsClient>>,
    team: Option<i64>,
    store: super::InsightStore,
}

impl FromRef<AppState> for Warehouse {
    fn from_ref(state: &AppState) -> Self {
        Self {
            client: state.analytics.clone(),
            team: state.posthog_team_id,
            store: state.insights.clone(),
        }
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
impl FromRef<super::InsightStore> for Warehouse {
    fn from_ref(_: &super::InsightStore) -> Self {
        Self::default()
    }
}

impl Warehouse {
    pub(super) async fn execute(
        &self,
        project: &str,
        kind: Kind,
        mut payload: Value,
    ) -> Result<Value, Response> {
        if project.trim().is_empty() {
            return Err(error(StatusCode::BAD_REQUEST, "A project is required."));
        }
        let client = self
            .client
            .as_ref()
            .ok_or_else(|| error(StatusCode::SERVICE_UNAVAILABLE, "Analytics is unavailable."))?;
        payload["api_key"] = json!(project);
        payload["team_id"] = json!(self.team);
        payload["operation"] = json!(kind.operation());
        if let (Kind::Retention, Some(id)) = (kind, payload["definition"]["cohort_id"].as_str()) {
            payload["cohort_source"] = super::cohorts::source(&self.store, project, id).await?;
        }
        let result = client.execute(payload).await.map_err(|cause| {
            tracing::error!(error = %cause, "saved analysis query failed");
            error(StatusCode::BAD_GATEWAY, "The insight query failed.")
        })?;
        if let Some(message) = result["validation_error"].as_str() {
            return Err(error(StatusCode::BAD_REQUEST, message));
        }
        Ok(result)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Analysis {
    kind: Kind,
    definition: Value,
    date_from: String,
    date_to: String,
    selection: Option<Map<String, Value>>,
}

pub(crate) fn routes() -> Router<AppState> {
    Router::new()
        .merge(super::cohorts::routes())
        .route("/analytics/funnels", get(page))
        .route("/analytics/retention", get(page))
        .route("/analytics/api/behavioral-insights", post(analyze))
        .route(
            "/static/behavioral-ui.js",
            get(|| async { javascript(include_str!("../behavioral_ui.js")) }),
        )
        .route(
            "/static/product-funnels.js",
            get(|| async { javascript(include_str!("../product_funnels.js")) }),
        )
        .route(
            "/static/product-retention.js",
            get(|| async { javascript(include_str!("../product_retention.js")) }),
        )
        .layer(DefaultBodyLimit::max(32 * 1024))
}

fn javascript(body: &'static str) -> impl IntoResponse {
    ([("content-type", "text/javascript; charset=utf-8")], body)
}

async fn page(axum::Extension(role): axum::Extension<crate::reviewer::AdminRole>) -> Html<String> {
    Html(crate::ui::reviewer_html(include_str!("../behavioral.html"), role))
}

#[cfg_attr(target_arch = "wasm32", worker::send)]
async fn analyze(
    State(warehouse): State<Warehouse>,
    Query(scope): Query<Scope>,
    Json(body): Json<Analysis>,
) -> Response {
    let mut args = body.selection.unwrap_or_default();
    if args.keys().any(|key| {
        !matches!(
            key.as_str(),
            "step"
                | "cohort"
                | "offset"
                | "limit"
                | "bucket"
                | "breakdown_value"
                | "as_of"
                | "cohort_date"
                | "period_index"
                | "group_id"
        )
    }) {
        return error(
            StatusCode::BAD_REQUEST,
            "Unsupported contributor selection.",
        );
    }
    let panel = if args.is_empty() {
        "summary"
    } else {
        "contributors"
    };
    args.insert("panel".into(), json!(panel));
    args.insert("definition".into(), body.definition);
    args.insert("date_from".into(), json!(body.date_from));
    args.insert("date_to".into(), json!(body.date_to));
    match warehouse
        .execute(&scope.api_key, body.kind, Value::Object(args))
        .await
    {
        Ok(result) => Json(result).into_response(),
        Err(response) => response,
    }
}

fn saved_definition(saved: &BTreeMap<String, String>) -> Result<(Kind, Value), Response> {
    let kind = serde_json::from_value(json!(saved.get("kind")))
        .map_err(|_| error(StatusCode::BAD_REQUEST, "Unknown insight type."))?;
    let definition = saved
        .get("definition")
        .and_then(|value| serde_json::from_str::<Value>(value).ok())
        .filter(Value::is_object)
        .ok_or_else(|| error(StatusCode::BAD_REQUEST, "Supply an insight definition."))?;
    Ok((kind, definition))
}

pub(super) async fn validate_saved(
    warehouse: &Warehouse,
    project: &str,
    saved: &mut BTreeMap<String, String>,
) -> Result<Kind, Response> {
    if saved.keys().any(|key| {
        !matches!(
            key.as_str(),
            "kind" | "definition" | "date_from" | "date_to" | "date_preset"
        )
    }) {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "Unsupported field for this insight type.",
        ));
    }
    let (kind, definition) = saved_definition(saved)?;
    let bounds = chart_query(
        saved,
        project,
        Dates {
            date_from: None,
            date_to: None,
        },
    )
    .map_err(|message| error(StatusCode::BAD_REQUEST, message))?;
    if bounds.date_from.is_none() || bounds.date_to.is_none() {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "Choose a bounded date range.",
        ));
    }
    let validated = warehouse
        .execute(
            project,
            kind,
            json!({"panel":"validate","definition":definition,
                   "date_from":bounds.date_from,"date_to":bounds.date_to}),
        )
        .await?;
    if !validated["definition"].is_object() {
        return Err(error(
            StatusCode::BAD_GATEWAY,
            "Analytics did not validate the definition.",
        ));
    }
    saved.insert("definition".into(), validated["definition"].to_string());
    Ok(kind)
}

pub(super) async fn saved_result(
    state: &AppState,
    project: &str,
    record: &SavedInsight,
    dates: Dates,
) -> Response {
    let (kind, definition) = match saved_definition(&record.query) {
        Ok(value) => value,
        Err(response) => return response,
    };
    let query = match chart_query(&record.query, project, dates) {
        Ok(value) => value,
        Err(message) => return error(StatusCode::BAD_REQUEST, message),
    };
    let period = json!({"date_from":query.date_from, "date_to":query.date_to});
    let result = Warehouse::from_ref(state).execute(project, kind, json!({
        "panel":"summary", "definition":definition, "date_from":query.date_from, "date_to":query.date_to
    })).await;
    match result {
        Ok(result) => Json(json!({"id":record.id, "name":record.name, "kind":kind, "period":period,
            "freshness":{"queried_at":Utc::now(), "latest_matching_at":result["latest_matching_at"]},
            "result":result})).into_response(),
        Err(response) => response,
    }
}

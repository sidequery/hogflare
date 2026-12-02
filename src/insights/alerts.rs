mod evaluation;
mod state;
#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests;
mod webhook;

use std::sync::Arc;

use axum::{
    extract::{DefaultBodyLimit, Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post, put},
    Json, Router,
};
use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::json;
use uuid::Uuid;

use crate::{product_analytics::ProductAnalyticsClient, AppState};

use super::{error, parse_id, InsightStore, Operation, Output, SavedInsight};
pub(super) use state::{Action, Book, Reply};
use state::{Completion, Observation, ObservationState, RuleSpec, Window, Work, POLL_INTERVAL};
pub(crate) use webhook::Settings;

pub(crate) fn routes() -> Router<AppState> {
    Router::new()
        .route("/analytics/api/insights/:id/alerts", get(list).post(create))
        .route("/analytics/api/insights/:id/alerts/test", post(test))
        .route(
            "/analytics/api/insights/:id/alerts/:alert_id",
            put(update).delete(remove),
        )
        .layer(DefaultBodyLimit::max(4 * 1024))
}

fn unavailable() -> Response {
    error(
        StatusCode::SERVICE_UNAVAILABLE,
        "Insight alerts are unavailable.",
    )
}

fn missing() -> Response {
    error(StatusCode::NOT_FOUND, "Insight or alert not found.")
}

async fn open(store: &InsightStore, project: &str, id: &str) -> Result<SavedInsight, Response> {
    let id = parse_id(id).ok_or_else(missing)?;
    match store.execute(project, Operation::Open(id)).await {
        Ok(Output::One(insight)) => Ok(insight),
        Ok(Output::Missing) => Err(missing()),
        _ => Err(unavailable()),
    }
}

async fn store_action(store: &InsightStore, project: &str, action: Action) -> Result<Reply, ()> {
    match store.execute(project, Operation::Alert(action)).await {
        Ok(Output::Alert(reply)) => Ok(reply),
        Ok(_) => Err(()),
        Err(err) => {
            tracing::error!(error = %err, "insight alert storage unavailable");
            Err(())
        }
    }
}

#[cfg_attr(target_arch = "wasm32", worker::send)]
async fn list(State(state): State<AppState>, Path(id): Path<String>) -> Response {
    let Some(project) = state.reviewer.project() else {
        return unavailable();
    };
    let insight = match open(&state.insights, project, &id).await {
        Ok(insight) => insight,
        Err(response) => return response,
    };
    let supported = evaluation::maturity_lag(&insight).is_some();
    match store_action(&state.insights, project, Action::List { insight_id: insight.id }).await {
        Ok(Reply::List(rules)) => Json(json!({"supported": supported, "webhook_configured": state.alerts.webhook.is_some(), "rules": rules})).into_response(),
        _ => unavailable(),
    }
}

#[cfg_attr(target_arch = "wasm32", worker::send)]
async fn create(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(spec): Json<RuleSpec>,
) -> Response {
    write(state, id, Uuid::new_v4(), None, spec).await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Update {
    revision: u32,
    spec: RuleSpec,
}

#[cfg_attr(target_arch = "wasm32", worker::send)]
async fn update(
    State(state): State<AppState>,
    Path((id, alert_id)): Path<(String, Uuid)>,
    Json(body): Json<Update>,
) -> Response {
    write(state, id, alert_id, Some(body.revision), body.spec).await
}

async fn write(
    state: AppState,
    id: String,
    alert_id: Uuid,
    expected: Option<u32>,
    mut spec: RuleSpec,
) -> Response {
    let Some(project) = state.reviewer.project() else {
        return unavailable();
    };
    let insight = match open(&state.insights, project, &id).await {
        Ok(insight) => insight,
        Err(response) => return response,
    };
    let Some(maturity_lag) = evaluation::maturity_lag(&insight) else {
        return error(
            StatusCode::BAD_REQUEST,
            "Alerts are unavailable for this insight type.",
        );
    };
    if let Err(message) = spec.validate() {
        return error(StatusCode::BAD_REQUEST, message);
    }
    if spec.enabled && state.alerts.webhook.is_none() {
        return error(
            StatusCode::CONFLICT,
            "Configure the deployment webhook before enabling this alert.",
        );
    }
    let status = if expected.is_none() {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    let action = Action::Write {
        insight_id: insight.id,
        alert_id,
        expected,
        spec,
        maturity_secs: maturity_lag.num_seconds(),
        now: Utc::now(),
    };
    match store_action(&state.insights, project, action).await {
        Ok(Reply::Rule(rule)) => (status, Json(rule)).into_response(),
        result => mutation_response(result),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Delete {
    revision: u32,
}

#[cfg_attr(target_arch = "wasm32", worker::send)]
async fn remove(
    State(state): State<AppState>,
    Path((id, alert_id)): Path<(String, Uuid)>,
    Json(body): Json<Delete>,
) -> Response {
    let Some(project) = state.reviewer.project() else {
        return unavailable();
    };
    let Some(insight_id) = parse_id(&id) else {
        return missing();
    };
    let action = Action::Delete {
        insight_id,
        alert_id,
        revision: body.revision,
    };
    mutation_response(store_action(&state.insights, project, action).await)
}

fn mutation_response(result: Result<Reply, ()>) -> Response {
    match result {
        Ok(Reply::Done) => Json(json!({"deleted": true})).into_response(),
        Ok(Reply::Missing) => missing(),
        Ok(Reply::Conflict) => error(
            StatusCode::CONFLICT,
            "This alert changed. Reload the alert list and try again.",
        ),
        Ok(Reply::Limit) => error(
            StatusCode::CONFLICT,
            "A project can have up to 50 alerts and an insight can have up to 10.",
        ),
        _ => unavailable(),
    }
}

#[cfg_attr(target_arch = "wasm32", worker::send)]
async fn test(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(mut spec): Json<RuleSpec>,
) -> Response {
    let Some(project) = state.reviewer.project() else {
        return unavailable();
    };
    let insight = match open(&state.insights, project, &id).await {
        Ok(insight) => insight,
        Err(response) => return response,
    };
    let Some(maturity_lag) = evaluation::maturity_lag(&insight) else {
        return error(
            StatusCode::BAD_REQUEST,
            "Alerts are unavailable for this insight type.",
        );
    };
    if let Err(message) = spec.validate() {
        return error(StatusCode::BAD_REQUEST, message);
    }
    let now = Utc::now();
    let window = spec.period.window(now, state.alerts.settle + maturity_lag);
    let analytics = state.analytics.as_deref();
    let source = evaluation::freshness(
        analytics,
        project,
        state.posthog_team_id,
        now,
        state.alerts.source_max_age,
    )
    .await;
    let observation = evaluation::observe(
        analytics,
        project,
        state.posthog_team_id,
        &insight,
        &spec,
        window,
        source,
        now,
    )
    .await;
    Json(observation).into_response()
}

#[derive(Clone)]
pub(crate) struct Schedule {
    pub(crate) store: InsightStore,
    pub(crate) project: String,
    pub(crate) team_id: Option<i64>,
    pub(crate) analytics: Option<Arc<ProductAnalyticsClient>>,
    pub(crate) settings: Settings,
}

impl Schedule {
    async fn run(&self, clock: impl Fn() -> DateTime<Utc>) {
        let Some(webhook) = &self.settings.webhook else {
            return;
        };
        let settle_secs = self.settings.settle.num_seconds();
        let mut source = None;
        let deadline = clock() + POLL_INTERVAL / 2;
        // Each job uses at most five subrequests. Leave room for freshness and the terminal claim.
        for _ in 0..9 {
            let now = clock();
            if now >= deadline {
                break;
            }
            let Ok(Reply::Claim(claim)) = store_action(
                &self.store,
                &self.project,
                Action::Claim { now, settle_secs },
            )
            .await
            else {
                break;
            };
            let result = match &claim.work {
                Work::Deliver(notification) => Completion::Deliver {
                    sent: webhook.deliver(notification).await,
                },
                Work::Evaluate { spec, window } => {
                    let insight = open(&self.store, &self.project, &claim.insight_id).await;
                    let insight_name = insight
                        .as_ref()
                        .map(|insight| insight.name.clone())
                        .unwrap_or_default();
                    let observation = self
                        .check(*window, spec, now, &mut source, insight.ok())
                        .await;
                    Completion::Evaluate {
                        observation,
                        insight_name,
                        insight_url: webhook.insight_url(&claim.insight_id, *window),
                    }
                }
            };
            let complete = Action::Complete {
                claim: *claim,
                now: clock(),
                settle_secs,
                result,
            };
            if store_action(&self.store, &self.project, complete)
                .await
                .is_err()
            {
                break;
            }
        }
    }

    async fn check(
        &self,
        window: Window,
        spec: &RuleSpec,
        now: DateTime<Utc>,
        source: &mut Option<evaluation::Source>,
        insight: Option<SavedInsight>,
    ) -> Observation {
        if let Some(insight) = insight {
            let analytics = self.analytics.as_deref();
            let reading = match *source {
                Some(reading) => reading,
                None => *source.insert(
                    evaluation::freshness(
                        analytics,
                        &self.project,
                        self.team_id,
                        now,
                        self.settings.source_max_age,
                    )
                    .await,
                ),
            };
            return evaluation::observe(
                analytics,
                &self.project,
                self.team_id,
                &insight,
                spec,
                window,
                reading,
                now,
            )
            .await;
        }
        Observation {
            evaluated_at: now,
            window,
            latest_ingested_at: None,
            current: None,
            previous: None,
            value: None,
            state: ObservationState::SourceUnavailable,
        }
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) async fn poll(self) {
        let mut timer = tokio::time::interval(POLL_INTERVAL.to_std().expect("positive interval"));
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            timer.tick().await;
            self.run(Utc::now).await;
        }
    }

    #[cfg(target_arch = "wasm32")]
    pub(crate) async fn scheduled(self) {
        self.run(Utc::now).await;
    }
}

#[cfg(not(target_arch = "wasm32"))]
pub(crate) fn native_settings() -> Settings {
    Settings::load(|name| std::env::var(name).ok())
}

#[cfg(target_arch = "wasm32")]
pub(crate) fn worker_settings(env: &worker::Env) -> Settings {
    Settings::load(|name| {
        env.secret(name)
            .ok()
            .map(|value| value.to_string())
            .or_else(|| env.var(name).ok().map(|value| value.to_string()))
    })
}

use axum::{routing::post, Extension};
use chrono::TimeDelta;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::*;
use crate::{product_analytics::ProductAnalyticsError, product_analytics_error_response};

const MAX_EXPERIMENTS: usize = 250;
const MAX_FLAG_VERSION: i64 = 9_007_199_254_740_991;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Definition {
    name: String,
    flag: String,
    control: String,
    allocation: Vec<Allocation>,
    conversion_event: String,
    guardrail_event: String,
    window_hours: u32,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Allocation {
    variant: String,
    // Integer basis points keep the definition and expected allocation exact.
    basis_points: u32,
}

#[derive(Deserialize, Serialize)]
pub(super) struct Experiment {
    id: Uuid,
    definition: Definition,
    created_at: DateTime<Utc>,
    started_at: Option<DateTime<Utc>>,
    stopped_at: Option<DateTime<Utc>>,
    shipped_at: Option<DateTime<Utc>>,
    shipped_variant: Option<String>,
    exposure_version: Option<i64>,
    flag_digest: Option<String>,
}

impl Experiment {
    fn followup_ends(&self) -> Option<DateTime<Utc>> {
        self.stopped_at
            .map(|stop| stop + TimeDelta::hours(i64::from(self.definition.window_hours)))
    }

    fn locks_flag(&self, now: DateTime<Utc>) -> bool {
        self.started_at.is_some()
            && self.shipped_at.is_none()
            && self.followup_ends().is_none_or(|end| now < end)
    }

    fn view(&self) -> Value {
        let mut view = json!(self.definition);
        view["id"] = json!(self.id);
        view["created_at"] = json!(self.created_at);
        view["started_at"] = json!(self.started_at);
        view["stopped_at"] = json!(self.stopped_at);
        view["shipped_at"] = json!(self.shipped_at);
        view["shipped_variant"] = json!(self.shipped_variant);
        view["exposure_version"] = json!(self.exposure_version);
        view["followup_ends_at"] = json!(self.followup_ends());
        view["status"] = json!(if self.shipped_at.is_some() {
            "shipped"
        } else if self.stopped_at.is_some() {
            "stopped"
        } else if self.started_at.is_some() {
            "running"
        } else {
            "draft"
        });
        view
    }
}

fn invalid(message: impl Into<String>) -> FlagControlError {
    FlagControlError::Invalid(message.into())
}

fn flags_mut(config: &mut Value) -> Result<&mut Vec<Value>, FlagControlError> {
    let flags = if config.is_array() {
        config.as_array_mut()
    } else {
        config.get_mut("flags").and_then(Value::as_array_mut)
    };
    flags.ok_or_else(|| invalid("Provide a flags array."))
}

fn digest(flag: &Value) -> String {
    let mut normalized = flag.clone();
    normalize_json_numbers(&mut normalized);
    normalized.sort_all_objects();
    hex::encode(Sha256::digest(normalized.to_string().as_bytes()))
}

fn normalize_json_numbers(value: &mut Value) {
    match value {
        Value::Array(items) => items.iter_mut().for_each(normalize_json_numbers),
        Value::Object(fields) => fields.values_mut().for_each(normalize_json_numbers),
        Value::Number(number) if number.is_f64() => {
            // A browser round-trip writes JSON such as 50.0 as 50. Preserve
            // exact large integers and treat safe integral floats as equivalent.
            if let Some(n) = number
                .as_f64()
                .filter(|n| n.fract() == 0.0 && n.abs() <= MAX_FLAG_VERSION as f64)
            {
                *number = (n as i64).into();
            }
        }
        _ => {}
    }
}

fn unique_flag<'a>(config: &'a Value, key: &str) -> Option<&'a Value> {
    let mut matches = config
        .as_array()
        .or_else(|| config.get("flags")?.as_array())?
        .iter()
        .filter(|flag| flag["key"] == key);
    let flag = matches.next()?;
    matches.next().is_none().then_some(flag)
}

pub(super) fn preserve_locked_flags(
    experiments: &[Experiment],
    current: &Value,
    target: &mut Value,
    now: DateTime<Utc>,
) -> Result<(), FlagControlError> {
    for experiment in experiments.iter().filter(|e| e.locks_flag(now)) {
        let key = &experiment.definition.flag;
        let proposed = unique_flag(target, key).map(digest);
        if experiment.flag_digest != proposed {
            return Err(invalid(format!(
                "Flag {} is held by experiment {} until enrollment and follow-up finish.",
                key, experiment.definition.name
            )));
        }
        // Retain the stored shape so an equivalent browser round-trip cannot
        // add this flag to the release marker for an unrelated change.
        let preserved = unique_flag(current, key).ok_or(FlagControlError::Storage)?;
        let flag = flags_mut(target)?
            .iter_mut()
            .find(|flag| flag["key"] == key.as_str())
            .ok_or(FlagControlError::Storage)?;
        *flag = preserved.clone();
    }
    Ok(())
}

impl Definition {
    fn validate(&mut self, config: &Value) -> Result<(), FlagControlError> {
        self.name = self.name.trim().to_owned();
        self.conversion_event = self.conversion_event.trim().to_owned();
        self.guardrail_event = self.guardrail_event.trim().to_owned();
        if self.name.is_empty() || self.name.len() > 200 {
            return Err(invalid("Enter an experiment name of 1–200 bytes."));
        }
        if [&self.conversion_event, &self.guardrail_event]
            .into_iter()
            .any(|event| {
                event.is_empty()
                    || event.len() > 200
                    || matches!(
                        event.as_str(),
                        "$feature_flag_called"
                            | "$identify"
                            | "$engage"
                            | "$create_alias"
                            | "$groupidentify"
                            | "$snapshot"
                            | "$snapshot_items"
                            | "$error_issue_status"
                    )
            })
            || self.conversion_event == self.guardrail_event
        {
            return Err(invalid(
                "Enter two distinct capture event names for conversion and guardrail.",
            ));
        }
        if !(1..=720).contains(&self.window_hours) {
            return Err(invalid(
                "Choose a whole-hour outcome window from 1 to 720 hours.",
            ));
        }
        self.validate_flag(config)?;
        let arms: std::collections::BTreeSet<_> = self
            .allocation
            .iter()
            .map(|arm| arm.variant.as_str())
            .collect();
        let total: u64 = self
            .allocation
            .iter()
            .map(|arm| u64::from(arm.basis_points))
            .sum();
        if arms.len() != self.allocation.len()
            || !arms.contains(self.control.as_str())
            || total != 10_000
            || self.allocation.iter().any(|arm| arm.basis_points == 0)
        {
            return Err(invalid(
                "Choose a control and give each variant a positive allocation totaling 100%.",
            ));
        }
        Ok(())
    }

    fn validate_flag(&self, config: &Value) -> Result<(), FlagControlError> {
        let store = FeatureFlagStore::from_configuration(config.clone()).map_err(storage_error)?;
        let variants = store.experiment_variants(&self.flag).ok_or_else(|| {
            invalid("Choose an enabled person-level multivariate flag with 2–8 variants and a shared split across targeting rules.")
        })?;
        // The journal and reviewer configure the whole flag; a missing or ambiguous
        // key must never allow a change to a different flag.
        let keys: std::collections::BTreeSet<_> = variants.iter().map(|v| v.key.as_str()).collect();
        let requested = self
            .allocation
            .iter()
            .map(|arm| arm.variant.as_str())
            .collect();
        if unique_flag(config, &self.flag).is_none()
            || keys.len() != variants.len()
            || keys != requested
        {
            return Err(invalid(
                "The allocation must include every variant on the selected flag.",
            ));
        }
        Ok(())
    }

    fn set_split(
        &self,
        config: &mut Value,
        winner: Option<&str>,
        version_floor: i64,
    ) -> Result<(i64, String), FlagControlError> {
        self.validate_flag(config)?;
        let target = flags_mut(config)?
            .iter_mut()
            .find(|flag| flag["key"] == self.flag)
            .ok_or(FlagControlError::NotFound)?;
        let variants = if target["variants"]
            .as_array()
            .is_some_and(|items| !items.is_empty())
        {
            target.get_mut("variants").and_then(Value::as_array_mut)
        } else {
            target
                .pointer_mut("/filters/multivariate/variants")
                .and_then(Value::as_array_mut)
        };
        let variants =
            variants.ok_or_else(|| invalid("The selected flag has no editable variant split."))?;
        for variant in variants {
            let arm = self
                .allocation
                .iter()
                .find(|arm| variant["key"] == arm.variant)
                .ok_or_else(|| {
                    invalid("A flag variant changed. Create a new experiment for that split.")
                })?;
            let share = match winner {
                Some(key) if key == arm.variant => 100.0,
                Some(_) => 0.0,
                None => f64::from(arm.basis_points) / 100.0,
            };
            variant["rollout_percentage"] = json!(share);
        }
        // Supported SDKs include this metadata on the standard exposure event.
        // Use a new version so cached responses from the old split can be identified.
        let previous = target["version"].as_i64().unwrap_or(0);
        let version = previous
            .checked_add(1)
            .map(|next| next.max(version_floor))
            .filter(|next| {
                *next < MAX_FLAG_VERSION || (winner.is_some() && *next == MAX_FLAG_VERSION)
            })
            .ok_or_else(|| invalid("The flag version cannot be incremented."))?;
        target["version"] = json!(version);
        Ok((version, digest(target)))
    }
}

pub(super) fn routes() -> Router<AppState> {
    Router::new()
        .route(
            "/experiments",
            get(|axum::Extension(role): axum::Extension<crate::reviewer::AdminRole>| async move { Html(crate::ui::reviewer_html(include_str!("experiments.html"), role)) }),
        )
        .route(
            "/static/experiments.js",
            get(|| async {
                (
                    [("content-type", "text/javascript; charset=utf-8")],
                    include_str!("experiments.js"),
                )
            }),
        )
        .route("/experiments/api/definitions", get(list).post(create))
        .route(
            "/experiments/api/definitions/:id",
            post(transition).put(update),
        )
        .route("/experiments/api/definitions/:id/results", get(results))
}

#[cfg_attr(target_arch = "wasm32", worker::send)]
async fn list(State(state): State<AppState>, axum::Extension(role): axum::Extension<crate::reviewer::AdminRole>) -> Result<Json<Value>, FlagControlError> {
    let record = state.flag_control.snapshot(&state.feature_flags).await?;
    let config = &record.revision.configuration;
    let store = FeatureFlagStore::from_configuration(config.clone()).map_err(storage_error)?;
    let flags: Vec<_> = flag_map(config)
        .keys()
        .filter_map(|key| {
            unique_flag(config, key)?;
            let variants = store.experiment_variants(key)?;
            let options: Vec<_> = variants
                .iter()
                .map(|v| json!({"variant":v.key, "percentage":v.rollout_percentage}))
                .collect();
            Some(json!({"key":key,"variants":options}))
        })
        .collect();
    Ok(Json(json!({
        "writable": role == crate::reviewer::AdminRole::Publisher && !matches!(state.flag_control, FlagControl::Deployment),
        "revision": record.revision.revision,
        "flags": flags,
        "experiments": record.experiments.iter().rev().map(Experiment::view).collect::<Vec<_>>(),
    })))
}

#[derive(Deserialize)]
struct Create {
    expected_revision: u32,
    definition: Definition,
}

async fn draft_record(state: &AppState, expected: u32) -> Result<Record, FlagControlError> {
    if matches!(state.flag_control, FlagControl::Deployment) {
        return Err(FlagControlError::ReadOnly);
    }
    let record = state.flag_control.snapshot(&state.feature_flags).await?;
    if record.revision.revision != expected {
        return Err(FlagControlError::Conflict);
    }
    Ok(record)
}

async fn save(
    state: &AppState,
    record: Record,
    index: usize,
) -> Result<Json<Value>, FlagControlError> {
    let experiment = record.experiments[index].view();
    let revision = state
        .flag_control
        .append(
            record.revision.revision,
            record.revision.configuration,
            None,
            state.feature_flags.configuration(),
            record.experiments,
            record.experiment_only,
        )
        .await?;
    Ok(Json(
        json!({"revision":revision.revision, "experiment":experiment}),
    ))
}

#[cfg_attr(target_arch = "wasm32", worker::send)]
async fn create(
    State(state): State<AppState>,
    Json(body): Json<Create>,
) -> Result<(StatusCode, Json<Value>), FlagControlError> {
    let mut record = draft_record(&state, body.expected_revision).await?;
    let mut definition = body.definition;
    definition.validate(&record.revision.configuration)?;
    let index = record.experiments.len();
    if index >= MAX_EXPERIMENTS {
        return Err(invalid(
            "This project has reached its 250-experiment limit.",
        ));
    }
    record.experiments.push(Experiment {
        id: Uuid::new_v4(),
        definition,
        created_at: Utc::now(),
        started_at: None,
        stopped_at: None,
        shipped_at: None,
        shipped_variant: None,
        exposure_version: None,
        flag_digest: None,
    });
    record.experiment_only = true;
    Ok((StatusCode::CREATED, save(&state, record, index).await?))
}

#[cfg_attr(target_arch = "wasm32", worker::send)]
async fn update(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    Json(body): Json<Create>,
) -> Result<Json<Value>, FlagControlError> {
    let mut record = draft_record(&state, body.expected_revision).await?;
    let index = record
        .experiments
        .iter()
        .position(|e| e.id == id)
        .ok_or(FlagControlError::ExperimentNotFound)?;
    if record.experiments[index].started_at.is_some() {
        return Err(invalid("Only draft definitions can be edited."));
    }
    let mut definition = body.definition;
    definition.validate(&record.revision.configuration)?;
    record.experiments[index].definition = definition;
    record.experiment_only = true;
    save(&state, record, index).await
}

#[derive(Deserialize)]
struct Transition {
    expected_revision: u32,
    #[serde(flatten)]
    action: Action,
}

#[derive(Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
enum Action {
    Start,
    Stop,
    Ship { variant: String },
}

#[cfg_attr(target_arch = "wasm32", worker::send)]
async fn transition(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    Json(body): Json<Transition>,
) -> Result<Json<Value>, FlagControlError> {
    let mut record = draft_record(&state, body.expected_revision).await?;
    let index = record
        .experiments
        .iter()
        .position(|e| e.id == id)
        .ok_or(FlagControlError::ExperimentNotFound)?;
    let now = Utc::now();
    let key = &record.experiments[index].definition.flag;
    let other_holds_flag = record
        .experiments
        .iter()
        .any(|e| e.id != id && &e.definition.flag == key && e.locks_flag(now));
    // A rollback may restore an older flag version. Reserve the version after
    // a run for its shipment, and skip both versions for every subsequent run.
    let start_version = record
        .experiments
        .iter()
        .filter(|e| &e.definition.flag == key)
        .filter_map(|e| e.exposure_version.map(|version| version + 2))
        .max()
        .unwrap_or(1)
        .max(i64::from(body.expected_revision) + 1);
    let experiment = &mut record.experiments[index];
    let configuration = &mut record.revision.configuration;
    record.experiment_only = false;
    match body.action {
        Action::Start if experiment.started_at.is_none() && !other_holds_flag => {
            let (version, digest) =
                experiment
                    .definition
                    .set_split(configuration, None, start_version)?;
            experiment.exposure_version = Some(version);
            experiment.flag_digest = Some(digest);
            experiment.started_at = Some(now);
        }
        Action::Stop if experiment.started_at.is_some() && experiment.stopped_at.is_none() => {
            experiment.stopped_at = Some(now);
            record.experiment_only = true;
        }
        Action::Ship { variant }
            if experiment.followup_ends().is_some_and(|end| now >= end)
                && experiment.shipped_at.is_none()
                && !other_holds_flag =>
        {
            if !experiment
                .definition
                .allocation
                .iter()
                .any(|arm| arm.variant == variant)
            {
                return Err(invalid("Choose a variant from this experiment."));
            }
            let current = unique_flag(configuration, &experiment.definition.flag).map(digest);
            if current != experiment.flag_digest {
                return Err(invalid("The experiment flag changed after enrollment began. Review it in Feature flags before publishing a split."));
            }
            experiment
                .definition
                .set_split(configuration, Some(&variant), 1)?;
            experiment.shipped_at = Some(now);
            experiment.shipped_variant = Some(variant);
        }
        Action::Start => {
            return Err(invalid(
                "Start a draft whose flag is available for enrollment.",
            ))
        }
        Action::Stop => return Err(invalid("Only a running experiment can stop enrollment.")),
        Action::Ship { .. } => {
            return Err(invalid(
                "Stop enrollment and finish follow-up before shipping a variant.",
            ))
        }
    }
    save(&state, record, index).await
}

#[cfg_attr(target_arch = "wasm32", worker::send)]
async fn results(
    State(state): State<AppState>,
    Extension(access): Extension<crate::reviewer::ReviewerAccess>,
    Path(id): Path<Uuid>,
) -> Response {
    let record = match state.flag_control.snapshot(&state.feature_flags).await {
        Ok(record) => record,
        Err(error) => return error.into_response(),
    };
    let Some(experiment) = record.experiments.iter().find(|e| e.id == id) else {
        return FlagControlError::ExperimentNotFound.into_response();
    };
    let Some(started_at) = experiment.started_at else {
        return Json(json!({"status":"draft"})).into_response();
    };
    let Some(client) = &state.analytics else {
        return product_analytics_error_response(ProductAnalyticsError::NotConfigured);
    };
    let query = json!({
        "operation":"experiments",
        "api_key":access.project(),
        "team_id":state.posthog_team_id,
        "definition":experiment.definition,
        "exposure_version":experiment.exposure_version,
        "started_at":started_at,
        "stopped_at":experiment.stopped_at,
    });
    match client.execute(query).await {
        Ok(value) => Json(value).into_response(),
        Err(error) => product_analytics_error_response(error),
    }
}

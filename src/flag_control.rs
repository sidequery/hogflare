use std::sync::Arc;

use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    response::{Html, IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use chrono::{DateTime, Utc};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{json, Value};
use thiserror::Error;

use crate::{evaluate_with_flag_store, feature_flags::FeatureFlagStore, AppState, DecideRequest};

mod experiments;

#[derive(Clone, Default)]
pub(crate) enum FlagControl {
    #[default]
    Deployment,
    #[cfg(not(target_arch = "wasm32"))]
    Native(std::path::PathBuf),
    #[cfg(target_arch = "wasm32")]
    Worker(worker::durable::ObjectNamespace, String),
}

#[derive(Debug, Error)]
pub(crate) enum FlagControlError {
    #[error("Enable a persistent flag store to publish changes.")]
    ReadOnly,
    #[error("A newer revision was published. Reload the configuration before publishing.")]
    Conflict,
    #[error("Flag revision does not exist.")]
    NotFound,
    #[error("Experiment does not exist.")]
    ExperimentNotFound,
    #[error("{0}")]
    Invalid(String),
    #[error("Could not access the flag revision store.")]
    Storage,
}

impl FlagControlError {
    pub(super) fn status(&self) -> StatusCode {
        match self {
            Self::Invalid(_) => StatusCode::BAD_REQUEST,
            Self::ReadOnly | Self::Storage => StatusCode::SERVICE_UNAVAILABLE,
            Self::NotFound | Self::ExperimentNotFound => StatusCode::NOT_FOUND,
            Self::Conflict => StatusCode::CONFLICT,
        }
    }
}

impl IntoResponse for FlagControlError {
    fn into_response(self) -> Response {
        (self.status(), Json(json!({"error": self.to_string()}))).into_response()
    }
}

fn storage_error(error: impl std::fmt::Display) -> FlagControlError {
    tracing::error!(%error, "flag revision store failed");
    FlagControlError::Storage
}

#[derive(Clone, Deserialize, Serialize)]
struct Revision {
    revision: u32,
    configuration: Value,
    published_at: Option<DateTime<Utc>>,
    restored_from: Option<u32>,
}

impl Revision {
    fn baseline(configuration: Value) -> Self {
        Self {
            revision: 0,
            configuration,
            published_at: None,
            restored_from: None,
        }
    }
}

#[derive(Serialize, Deserialize)]
struct Record {
    revision: Revision,
    // Capture the deployment configuration with the first edit, so revision 0
    // can be restored even after a later deploy changes the environment.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    baseline: Option<Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    experiments: Vec<experiments::Experiment>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    experiment_only: bool,
}

#[derive(Deserialize, Serialize)]
enum Operation {
    Snapshot,
    Read {
        revision: Option<u32>,
    },
    History {
        before: Option<u32>,
    },
    Markers {
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    },
    Append {
        expected: u32,
        record: Record,
    },
}

trait RevisionStore {
    fn latest_version(&self) -> Result<u32, FlagControlError>;
    fn read(&self, revision: u32) -> Result<Option<Record>, FlagControlError>;
    fn read_revision(&self, revision: u32) -> Result<Option<Revision>, FlagControlError>;
    fn insert(&self, record: &Record) -> Result<(), FlagControlError>;
}

fn history_item(entry: &Revision) -> Value {
    json!({"revision":entry.revision, "published_at":entry.published_at, "restored_from":entry.restored_from})
}

fn execute(store: &impl RevisionStore, operation: Operation) -> Result<Value, FlagControlError> {
    match operation {
        Operation::Snapshot => {
            let latest = store.latest_version()?;
            Ok(json!(store.read(latest)?))
        }
        Operation::Markers { start, end } => {
            let mut markers = Vec::new();
            let latest = store.latest_version()?;
            // Revisions are append-only. Seek to the last publication before end.
            let mut low = 0;
            let mut high = latest;
            while low < high {
                let mid = low + (high - low).div_ceil(2);
                let entry = store.read_revision(mid)?.ok_or(FlagControlError::Storage)?;
                if entry.published_at.is_some_and(|time| time < end) {
                    low = mid;
                } else {
                    high = mid - 1;
                }
            }
            for version in (1..=low).rev() {
                let record = store.read(version)?.ok_or(FlagControlError::Storage)?;
                let time = record
                    .revision
                    .published_at
                    .ok_or(FlagControlError::Storage)?;
                if time < start {
                    break;
                }
                // Draft and stop share the atomic control journal but do not
                // generate a release marker.
                if record.experiment_only {
                    continue;
                }
                let previous = if version == 1 {
                    record.baseline.unwrap_or(Value::Null)
                } else {
                    store
                        .read_revision(version - 1)?
                        .ok_or(FlagControlError::Storage)?
                        .configuration
                };
                let old = flag_map(&previous);
                let new = flag_map(&record.revision.configuration);
                let keys: std::collections::BTreeSet<_> = old
                    .keys()
                    .chain(new.keys())
                    .filter(|key| old.get(*key) != new.get(*key))
                    .collect();
                let kind = if record.revision.restored_from.is_some() {
                    "rollback"
                } else {
                    "publish"
                };
                markers.push(json!({"id":format!("flag-{version}"),"kind":kind,"at":time,"label":format!("Flag {kind} · r{version}"),"flags":keys,"revision":version,"restored_from":record.revision.restored_from}));
                if markers.len() == 101 {
                    break;
                }
            }
            Ok(json!(markers))
        }
        Operation::Read { revision } => {
            let revision = match revision {
                Some(value) => value,
                None => match store.latest_version()? {
                    0 => return Ok(Value::Null),
                    latest => latest,
                },
            };
            let result = if revision == 0 {
                store
                    .read(1)?
                    .and_then(|record| record.baseline)
                    .map(Revision::baseline)
            } else {
                Some(
                    store
                        .read_revision(revision)?
                        .ok_or(FlagControlError::NotFound)?,
                )
            };
            Ok(json!(result))
        }
        Operation::Append { expected, record } => {
            if store.latest_version()? != expected {
                return Err(FlagControlError::Conflict);
            }
            store.insert(&record)?;
            Ok(json!(record.revision))
        }
        Operation::History { before } => {
            let latest = store.latest_version()?;
            let start = match before {
                Some(0) => return Ok(json!([])),
                Some(number) => latest.min(number - 1),
                None => latest,
            };
            let mut result = Vec::new();
            for version in (0..=start).rev().take(20) {
                if version == 0 {
                    result.push(history_item(&Revision::baseline(Value::Null)));
                } else {
                    let entry = store.read(version)?.ok_or(FlagControlError::Storage)?;
                    let mut item = history_item(&entry.revision);
                    if entry.experiment_only {
                        item["experiment_only"] = json!(true);
                    }
                    result.push(item);
                }
            }
            Ok(json!(result))
        }
    }
}

fn flag_map(configuration: &Value) -> std::collections::BTreeMap<&str, &Value> {
    configuration
        .as_array()
        .or_else(|| configuration.get("flags")?.as_array())
        .into_iter()
        .flatten()
        .filter_map(|flag| Some((flag.get("key")?.as_str()?, flag)))
        .collect()
}

#[cfg(not(target_arch = "wasm32"))]
mod files {
    use super::*;
    use std::{
        fs,
        io::{BufReader, ErrorKind, Write},
        path::{Path, PathBuf},
    };

    pub(super) struct Files(pub PathBuf);

    impl Files {
        fn load<T: DeserializeOwned>(&self, number: u32) -> Result<Option<T>, FlagControlError> {
            match fs::File::open(self.0.join(format!("{number}.json"))) {
                Ok(file) => serde_json::from_reader(BufReader::new(file))
                    .map(Some)
                    .map_err(storage_error),
                Err(err) if err.kind() == ErrorKind::NotFound => Ok(None),
                Err(err) => Err(storage_error(err)),
            }
        }
    }

    impl RevisionStore for Files {
        fn latest_version(&self) -> Result<u32, FlagControlError> {
            let entries = match fs::read_dir(&self.0) {
                Ok(value) => value,
                Err(err) if err.kind() == ErrorKind::NotFound => return Ok(0),
                Err(err) => return Err(storage_error(err)),
            };
            let mut latest = 0;
            for entry in entries {
                let name = entry.map_err(storage_error)?.file_name();
                if let Some(v) = name
                    .to_str()
                    .and_then(|s| s.strip_suffix(".json"))
                    .and_then(|s| s.parse::<u32>().ok())
                {
                    latest = latest.max(v);
                }
            }
            Ok(latest)
        }

        fn read(&self, number: u32) -> Result<Option<Record>, FlagControlError> {
            self.load(number)
        }

        fn read_revision(&self, number: u32) -> Result<Option<Revision>, FlagControlError> {
            #[derive(Deserialize)]
            struct FlagRecord {
                revision: Revision,
            }
            Ok(self
                .load::<FlagRecord>(number)?
                .map(|record| record.revision))
        }

        fn insert(&self, record: &Record) -> Result<(), FlagControlError> {
            fs::create_dir_all(&self.0).map_err(storage_error)?;
            let temp = self.0.join(format!(".{}", uuid::Uuid::new_v4()));
            let final_path = self.0.join(format!("{}.json", record.revision.revision));
            let result = write_revision(&temp, &final_path, record);
            let _ = fs::remove_file(&temp);
            result?;
            fs::File::open(&self.0)
                .and_then(|dir| dir.sync_all())
                .map_err(storage_error)
        }
    }

    fn write_revision(
        temp: &Path,
        final_path: &Path,
        record: &Record,
    ) -> Result<(), FlagControlError> {
        let mut file = fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(temp)
            .map_err(storage_error)?;
        serde_json::to_writer(&mut file, record).map_err(storage_error)?;
        file.flush()
            .and_then(|_| file.sync_all())
            .map_err(storage_error)?;
        // A completed revision becomes visible atomically. Competing publishers
        // of the same version cannot overwrite each other's changes.
        fs::hard_link(temp, final_path).map_err(|error| match error.kind() {
            ErrorKind::AlreadyExists => FlagControlError::Conflict,
            _ => storage_error(error),
        })
    }
}

#[cfg(target_arch = "wasm32")]
mod durable;
#[cfg(target_arch = "wasm32")]
pub use durable::FlagConfigDurableObject;

impl FlagControl {
    pub(crate) async fn markers(
        &self,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    ) -> Result<Vec<Value>, FlagControlError> {
        self.run(Operation::Markers { start, end }).await
    }
    pub(crate) async fn marker_time(
        &self,
        version: u32,
    ) -> Result<DateTime<Utc>, FlagControlError> {
        let revision: Option<Revision> = self
            .run(Operation::Read {
                revision: Some(version),
            })
            .await?;
        revision
            .and_then(|r| r.published_at)
            .ok_or(FlagControlError::NotFound)
    }
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn native(path: std::path::PathBuf, project: &str) -> Self {
        use sha2::{Digest, Sha256};
        Self::Native(path.join(hex::encode(Sha256::digest(project.as_bytes()))))
    }

    #[cfg(target_arch = "wasm32")]
    pub(crate) fn worker(env: &worker::Env, project: &str) -> Self {
        match env.durable_object("FLAG_CONFIG") {
            Ok(ns) => Self::Worker(ns, project.to_owned()),
            Err(_) => Self::Deployment,
        }
    }

    async fn run<T: DeserializeOwned>(&self, op: Operation) -> Result<T, FlagControlError> {
        let value = match self {
            Self::Deployment => match op {
                Operation::Markers { .. } => json!([]),
                Operation::Read {
                    revision: Some(1..),
                    ..
                } => return Err(FlagControlError::NotFound),
                Operation::Read { .. } | Operation::Snapshot => Value::Null,
                Operation::History { before: Some(0) } => json!([]),
                Operation::History { .. } => {
                    json!([history_item(&Revision::baseline(Value::Null))])
                }
                Operation::Append { .. } => return Err(FlagControlError::ReadOnly),
            },
            #[cfg(not(target_arch = "wasm32"))]
            Self::Native(path) => {
                let store = files::Files(path.clone());
                tokio::task::spawn_blocking(move || execute(&store, op))
                    .await
                    .map_err(storage_error)??
            }
            #[cfg(target_arch = "wasm32")]
            Self::Worker(ns, project) => durable::run(ns, project, op).await?,
        };
        serde_json::from_value(value).map_err(storage_error)
    }

    async fn load(
        &self,
        revision: Option<u32>,
        initial: &FeatureFlagStore,
    ) -> Result<Revision, FlagControlError> {
        let stored: Option<Revision> = self.run(Operation::Read { revision }).await?;
        Ok(stored.unwrap_or_else(|| Revision::baseline(initial.configuration().clone())))
    }

    pub(crate) async fn effective(
        &self,
        initial: &Arc<FeatureFlagStore>,
    ) -> Result<Arc<FeatureFlagStore>, FlagControlError> {
        Ok(self.effective_revision(initial).await?.1)
    }

    pub(crate) async fn effective_revision(
        &self,
        initial: &Arc<FeatureFlagStore>,
    ) -> Result<(u32, Arc<FeatureFlagStore>), FlagControlError> {
        if matches!(self, Self::Deployment) {
            return Ok((0, initial.clone()));
        }
        let entry: Option<Revision> = self.run(Operation::Read { revision: None }).await?;
        match entry {
            Some(entry) => FeatureFlagStore::from_configuration(entry.configuration)
                .map(|store| (entry.revision, Arc::new(store)))
                .map_err(storage_error),
            None => Ok((0, initial.clone())),
        }
    }

    async fn publish(
        &self,
        expected: u32,
        mut configuration: Value,
        restored_from: Option<u32>,
        initial: &FeatureFlagStore,
    ) -> Result<Revision, FlagControlError> {
        if restored_from.is_none() {
            validate_draft(&configuration)?;
        }
        let record = self.snapshot(initial).await?;
        if record.revision.revision != expected {
            return Err(FlagControlError::Conflict);
        }
        experiments::preserve_locked_flags(
            &record.experiments,
            &record.revision.configuration,
            &mut configuration,
            Utc::now(),
        )?;
        self.append(
            expected,
            configuration,
            restored_from,
            initial.configuration(),
            record.experiments,
            false,
        )
        .await
    }

    async fn snapshot(&self, initial: &FeatureFlagStore) -> Result<Record, FlagControlError> {
        let record: Option<Record> = self.run(Operation::Snapshot).await?;
        Ok(record.unwrap_or_else(|| Record {
            revision: Revision::baseline(initial.configuration().clone()),
            baseline: None,
            experiments: Vec::new(),
            experiment_only: false,
        }))
    }

    fn replay_store(&self) -> Self {
        match self {
            Self::Deployment => Self::Deployment,
            #[cfg(not(target_arch = "wasm32"))]
            Self::Native(path) => Self::Native(path.join("replay")),
            #[cfg(target_arch = "wasm32")]
            Self::Worker(ns, project) => Self::Worker(ns.clone(), format!("replay\0{project}")),
        }
    }

    pub(crate) async fn replay_config(
        &self,
    ) -> Result<(u32, crate::replay_controls::Settings), FlagControlError> {
        let current: Option<Revision> = self
            .replay_store()
            .run(Operation::Read { revision: None })
            .await?;
        match current {
            Some(revision) => Ok((
                revision.revision,
                serde_json::from_value(revision.configuration).map_err(storage_error)?,
            )),
            None => Ok((0, Default::default())),
        }
    }

    pub(crate) async fn save_replay_config(
        &self,
        expected: u32,
        settings: &crate::replay_controls::Settings,
    ) -> Result<u32, FlagControlError> {
        Ok(self
            .replay_store()
            .append(
                expected,
                json!(settings),
                None,
                &Value::Null,
                Vec::new(),
                false,
            )
            .await?
            .revision)
    }

    async fn append(
        &self,
        expected: u32,
        configuration: Value,
        restored_from: Option<u32>,
        baseline: &Value,
        experiments: Vec<experiments::Experiment>,
        experiment_only: bool,
    ) -> Result<Revision, FlagControlError> {
        let number = expected.checked_add(1).ok_or(FlagControlError::Conflict)?;
        let record = Record {
            revision: Revision {
                revision: number,
                configuration,
                published_at: Some(Utc::now()),
                restored_from,
            },
            baseline: (expected == 0).then(|| baseline.clone()),
            experiments,
            experiment_only,
        };
        self.run(Operation::Append { expected, record }).await
    }
}

fn validate_draft(value: &Value) -> Result<FeatureFlagStore, FlagControlError> {
    let flags = value
        .as_array()
        .or_else(|| value.get("flags")?.as_array())
        .ok_or_else(|| FlagControlError::Invalid("Provide a flags array.".into()))?;
    let store = FeatureFlagStore::from_configuration(value.clone())
        .map_err(|err| FlagControlError::Invalid(err.to_string()))?;
    let mut keys = std::collections::HashSet::new();
    for flag in flags {
        let key = flag["key"].as_str().unwrap_or_default();
        if key.trim().is_empty() || !keys.insert(key) {
            return Err(FlagControlError::Invalid(
                "Each flag needs a unique, nonempty key.".into(),
            ));
        }
    }
    store
        .validate_rollouts()
        .map_err(FlagControlError::Invalid)?;
    Ok(store)
}

pub(crate) fn routes() -> Router<AppState> {
    Router::new()
        .merge(experiments::routes())
        .route(
            "/feature-flags",
            get(|axum::Extension(role): axum::Extension<crate::reviewer::AdminRole>| async move { Html(crate::ui::reviewer_html(include_str!("flag_control.html"), role)) }),
        )
        .route("/feature-flags/api/config", get(current).put(publish))
        .route("/feature-flags/api/history", get(history))
        .route("/feature-flags/api/history/:revision", get(revision))
        .route("/feature-flags/api/rollback", post(rollback))
        .route("/feature-flags/api/preview", post(preview))
}

#[cfg_attr(target_arch = "wasm32", worker::send)]
async fn current(State(state): State<AppState>, axum::Extension(role): axum::Extension<crate::reviewer::AdminRole>) -> Result<Json<Value>, FlagControlError> {
    let revision = state.flag_control.load(None, &state.feature_flags).await?;
    Ok(Json(
        json!({"current":revision, "writable":role == crate::reviewer::AdminRole::Publisher && !matches!(state.flag_control, FlagControl::Deployment)}),
    ))
}

#[derive(Deserialize)]
struct Publish {
    expected_revision: u32,
    configuration: Value,
}

#[cfg_attr(target_arch = "wasm32", worker::send)]
async fn publish(
    State(state): State<AppState>,
    Json(body): Json<Publish>,
) -> Result<Json<Revision>, FlagControlError> {
    state
        .flag_control
        .publish(
            body.expected_revision,
            body.configuration,
            None,
            &state.feature_flags,
        )
        .await
        .map(Json)
}

#[derive(Deserialize)]
struct Page {
    before: Option<u32>,
}

#[cfg_attr(target_arch = "wasm32", worker::send)]
async fn history(
    State(state): State<AppState>,
    Query(page): Query<Page>,
) -> Result<Json<Value>, FlagControlError> {
    state
        .flag_control
        .run(Operation::History {
            before: page.before,
        })
        .await
        .map(Json)
}

#[cfg_attr(target_arch = "wasm32", worker::send)]
async fn revision(
    State(state): State<AppState>,
    Path(version): Path<u32>,
) -> Result<Json<Revision>, FlagControlError> {
    state
        .flag_control
        .load(Some(version), &state.feature_flags)
        .await
        .map(Json)
}

#[derive(Deserialize)]
struct Restore {
    expected_revision: u32,
    revision: u32,
}

#[cfg_attr(target_arch = "wasm32", worker::send)]
async fn rollback(
    State(state): State<AppState>,
    Json(body): Json<Restore>,
) -> Result<Json<Revision>, FlagControlError> {
    if body.revision >= body.expected_revision {
        return Err(FlagControlError::Invalid(
            "Choose an earlier revision to restore.".into(),
        ));
    }
    let target = state
        .flag_control
        .load(Some(body.revision), &state.feature_flags)
        .await?;
    state
        .flag_control
        .publish(
            body.expected_revision,
            target.configuration,
            Some(body.revision),
            &state.feature_flags,
        )
        .await
        .map(Json)
}

#[derive(Deserialize)]
struct Preview {
    configuration: Option<Value>,
    context: DecideRequest,
}

#[cfg_attr(target_arch = "wasm32", worker::send)]
async fn preview(State(state): State<AppState>, Json(body): Json<Preview>) -> Response {
    if body
        .context
        .distinct_id
        .as_deref()
        .is_none_or(|s| s.trim().is_empty())
    {
        return FlagControlError::Invalid("Enter a distinct ID to preview.".into()).into_response();
    }
    let store = match body.configuration {
        Some(draft) => validate_draft(&draft).map(Arc::new),
        None => state.flag_control.effective(&state.feature_flags).await,
    };
    let store = match store {
        Ok(store) => store,
        Err(error) => return error.into_response(),
    };
    match evaluate_with_flag_store(&state, &body.context, &store).await {
        Ok(result) => Json(result.to_flag_details(2)).into_response(),
        Err(error) => error.into_response(),
    }
}

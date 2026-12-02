#[cfg(not(target_arch = "wasm32"))]
use std::path::PathBuf;
#[cfg(not(target_arch = "wasm32"))]
use std::process::Stdio;
#[cfg(not(target_arch = "wasm32"))]
use std::sync::atomic::{AtomicU64, Ordering};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use thiserror::Error;

#[cfg(not(target_arch = "wasm32"))]
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines},
    process::{Child, ChildStdin, ChildStdout, Command},
    sync::Mutex,
};

#[derive(Clone)]
pub enum ProductAnalyticsConfig {
    #[cfg(not(target_arch = "wasm32"))]
    Native(WarehouseConfig),
    Remote {
        endpoint: url::Url,
        token: String,
    },
}

impl std::fmt::Debug for ProductAnalyticsConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            #[cfg(not(target_arch = "wasm32"))]
            Self::Native(_) => f.write_str("Native"),
            Self::Remote { .. } => f.write_str("Remote"),
        }
    }
}

#[cfg(not(target_arch = "wasm32"))]
#[derive(Clone)]
pub struct WarehouseConfig {
    account_id: String,
    bucket_name: String,
    auth_token: String,
    events_table: String,
}

impl ProductAnalyticsConfig {
    #[cfg(not(target_arch = "wasm32"))]
    pub fn new(
        account_id: String,
        bucket_name: String,
        auth_token: String,
        events_table: Option<String>,
    ) -> Self {
        Self::Native(WarehouseConfig {
            account_id,
            bucket_name,
            auth_token,
            events_table: events_table.unwrap_or_else(|| "default.hogflare_events".to_string()),
        })
    }
}

#[derive(Clone)]
#[cfg_attr(target_arch = "wasm32", allow(dead_code))]
pub struct ProductAnalyticsClient {
    config: ProductAnalyticsConfig,
    #[cfg(not(target_arch = "wasm32"))]
    worker: std::sync::Arc<Mutex<Option<SidemanticWorker>>>,
    #[cfg(not(target_arch = "wasm32"))]
    request_id: std::sync::Arc<AtomicU64>,
    #[cfg(not(target_arch = "wasm32"))]
    log_queue_timings: bool,
}

impl ProductAnalyticsClient {
    pub fn new(config: ProductAnalyticsConfig) -> Self {
        Self {
            config,
            #[cfg(not(target_arch = "wasm32"))]
            worker: std::sync::Arc::new(Mutex::new(None)),
            #[cfg(not(target_arch = "wasm32"))]
            request_id: std::sync::Arc::new(AtomicU64::new(0)),
            #[cfg(not(target_arch = "wasm32"))]
            log_queue_timings: std::env::var("HOGFLARE_QUERY_QUEUE_TIMINGS").as_deref() == Ok("1"),
        }
    }

    pub async fn query(
        &self,
        query: ProductAnalyticsQuery,
    ) -> Result<ProductAnalyticsResponse, ProductAnalyticsError> {
        let value = serde_json::to_value(query).map_err(ProductAnalyticsError::Serialize)?;
        serde_json::from_value(self.execute(value).await?)
            .map_err(ProductAnalyticsError::InvalidResponse)
    }

    pub async fn issue_query(&self, mut query: Value) -> Result<Value, ProductAnalyticsError> {
        query["operation"] = json!("issues");
        self.execute(query).await
    }

    pub async fn execute(&self, query: Value) -> Result<Value, ProductAnalyticsError> {
        match &self.config {
            ProductAnalyticsConfig::Remote { endpoint, token } => {
                remote_query(endpoint, token, query).await
            }
            #[cfg(not(target_arch = "wasm32"))]
            ProductAnalyticsConfig::Native(config) => self.native_query(config, query).await,
        }
    }

    #[cfg(not(target_arch = "wasm32"))]
    async fn native_query(
        &self,
        config: &WarehouseConfig,
        mut payload_value: Value,
    ) -> Result<Value, ProductAnalyticsError> {
        let request_id = self.request_id.fetch_add(1, Ordering::Relaxed) + 1;
        if let Value::Object(fields) = &mut payload_value {
            fields.insert("_request_id".to_string(), json!(request_id));
        }
        let payload =
            serde_json::to_string(&payload_value).map_err(ProductAnalyticsError::Serialize)?;
        let runtime = SidemanticRuntimeConfig::from_config(config);
        let queued = self.log_queue_timings.then(std::time::Instant::now);
        let mut worker = self.worker.lock().await;
        if let Some(started) = queued {
            let queue_us = started.elapsed().as_micros() as u64;
            eprintln!(
                "{}",
                json!({"type": "hogflare_query_queue", "acquired_utc": chrono::Utc::now(),
                "request_id": request_id, "queue_us": queue_us})
            );
        }
        if worker
            .as_ref()
            .map(|existing| existing.runtime != runtime)
            .unwrap_or(true)
        {
            *worker = Some(SidemanticWorker::start(runtime.clone(), config).await?);
        }

        let active = worker
            .as_mut()
            .expect("sidemantic worker must be initialized before querying");
        match active.query(&payload, request_id).await {
            Ok(response) => Ok(response),
            Err(err) if err.should_restart_worker() => {
                drop(worker.take());
                let mut restarted = SidemanticWorker::start(runtime, config).await?;
                let response = restarted
                    .query(&payload, request_id)
                    .await
                    .map_err(SidemanticWorkerError::into_product_analytics_error)?;
                *worker = Some(restarted);
                Ok(response)
            }
            Err(err) => Err(err.into_product_analytics_error()),
        }
    }
}

async fn remote_query(
    endpoint: &url::Url,
    token: &str,
    query: Value,
) -> Result<Value, ProductAnalyticsError> {
    let transport_error = |err: String| {
        ProductAnalyticsError::Failed(format!("query service connection failed: {err}"))
    };
    #[cfg(not(target_arch = "wasm32"))]
    let (status, body) = {
        let client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(120))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|e| transport_error(e.to_string()))?;
        let response = client
            .post(endpoint.clone())
            .bearer_auth(token)
            .json(&query)
            .send()
            .await
            .map_err(|e| transport_error(e.to_string()))?;
        let status = response.status().as_u16();
        (
            status,
            response
                .text()
                .await
                .map_err(|e| transport_error(e.to_string()))?,
        )
    };
    #[cfg(target_arch = "wasm32")]
    let (status, body) = {
        use worker::{
            wasm_bindgen::JsValue, Fetch, Headers, Method, Request, RequestInit, RequestRedirect,
        };
        let headers = Headers::new();
        headers
            .set("content-type", "application/json")
            .map_err(|e| transport_error(e.to_string()))?;
        headers
            .set("authorization", &format!("Bearer {token}"))
            .map_err(|e| transport_error(e.to_string()))?;
        let mut init = RequestInit::new();
        init.with_method(Method::Post)
            .with_headers(headers)
            .with_redirect(RequestRedirect::Manual)
            .with_body(Some(JsValue::from_str(&query.to_string())));
        let request = Request::new_with_init(endpoint.as_str(), &init)
            .map_err(|e| transport_error(e.to_string()))?;
        let mut response = Fetch::Request(request)
            .send()
            .await
            .map_err(|e| transport_error(e.to_string()))?;
        (
            response.status_code(),
            response
                .text()
                .await
                .map_err(|e| transport_error(e.to_string()))?,
        )
    };
    if !(200..300).contains(&status) {
        return Err(ProductAnalyticsError::Failed(format!(
            "query service returned HTTP {status}"
        )));
    }
    serde_json::from_str(&body).map_err(ProductAnalyticsError::InvalidResponse)
}

#[derive(Debug, Error)]
pub enum ProductAnalyticsError {
    #[error("product analytics is not configured")]
    NotConfigured,
    #[error("failed to serialize sidemantic analytics query: {0}")]
    Serialize(#[source] serde_json::Error),
    #[error("failed to run sidemantic analytics: {0}")]
    #[cfg(not(target_arch = "wasm32"))]
    Process(#[source] std::io::Error),
    #[error("sidemantic analytics failed: {0}")]
    Failed(String),
    #[error("invalid sidemantic analytics response: {0}")]
    InvalidResponse(#[source] serde_json::Error),
}

#[derive(Debug, Default, Deserialize, Serialize)]
pub struct ProductAnalyticsQuery {
    #[serde(default)]
    pub api_key: Option<String>,
    #[serde(default)]
    pub distinct_id: Option<String>,
    #[serde(default)]
    pub session_id: Option<String>,
    #[serde(default)]
    pub event_name: Option<String>,
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub date_from: Option<String>,
    #[serde(default)]
    pub date_to: Option<String>,
    #[serde(default)]
    pub limit: Option<usize>,
    #[serde(default)]
    pub metric: Option<String>,
    #[serde(default)]
    pub dimension: Option<String>,
    #[serde(default)]
    pub granularity: Option<String>,
    #[serde(default)]
    pub semantic_filters: Option<String>,
    #[serde(default)]
    pub panel: Option<String>,
    pub property_key: Option<String>,
    pub property_value: Option<String>,
    pub breakdown_property: Option<String>,
    pub breakdown_value: Option<String>,
    pub bucket_from: Option<String>,
    pub bucket_to: Option<String>,
    pub compare_previous: Option<bool>,
}

#[derive(Debug, Deserialize, Serialize, Clone, PartialEq)]
pub struct ProductAnalyticsResponse {
    pub focus: ProductAnalyticsFocus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_matching_at: Option<String>,
    pub summary: Vec<ProductAnalyticsMetric>,
    pub series: Vec<ProductAnalyticsSeriesPoint>,
    pub breakdowns: Vec<ProductAnalyticsBreakdown>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub contributors: Vec<ProductAnalyticsContributor>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub has_more: bool,
}

#[derive(Debug, Deserialize, Serialize, Clone, PartialEq)]
pub struct ProductAnalyticsContributor {
    pub distinct_id: String,
    pub session_id: Option<String>,
    pub event: String,
    pub created_at: String,
    pub identity_id: Option<String>,
}

#[derive(Debug, Deserialize, Serialize, Clone, PartialEq)]
pub struct ProductAnalyticsFocus {
    pub metric: String,
    pub metric_label: String,
    pub dimension: String,
    pub dimension_label: String,
    pub granularity: String,
}

#[derive(Debug, Deserialize, Serialize, Clone, PartialEq)]
pub struct ProductAnalyticsMetric {
    pub label: String,
    pub value: f64,
    pub display_value: String,
    pub model: String,
    pub metric: String,
    pub semantic_ref: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub previous_value: Option<f64>,
}

#[derive(Debug, Deserialize, Serialize, Clone, PartialEq)]
pub struct ProductAnalyticsSeriesPoint {
    pub bucket: String,
    pub event_count: usize,
    pub pageviews: usize,
    pub session_count: usize,
    pub recordings: usize,
    pub focused_value: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub previous_value: Option<f64>,
}

#[derive(Debug, Deserialize, Serialize, Clone, PartialEq)]
pub struct ProductAnalyticsBreakdown {
    pub title: String,
    pub model: String,
    pub dimension: String,
    pub metric: String,
    pub rows: Vec<ProductAnalyticsBreakdownRow>,
}

#[derive(Debug, Deserialize, Serialize, Clone, PartialEq)]
pub struct ProductAnalyticsBreakdownRow {
    pub label: String,
    pub value: f64,
    pub percent: f64,
    #[serde(default, skip_serializing_if = "is_false")]
    pub is_other: bool,
}

#[cfg(not(target_arch = "wasm32"))]
#[derive(Clone, PartialEq, Eq)]
struct SidemanticRuntimeConfig {
    manifest_dir: PathBuf,
    python: Option<PathBuf>,
    script_path: PathBuf,
    model_dir: String,
    persons_table: String,
}

#[cfg(not(target_arch = "wasm32"))]
impl SidemanticRuntimeConfig {
    fn from_config(config: &WarehouseConfig) -> Self {
        let manifest_dir = std::env::var_os("HOGFLARE_APP_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from(env!("CARGO_MANIFEST_DIR")));
        let script_path = std::env::var("HOGFLARE_ANALYTICS_SIDEMANTIC_SCRIPT")
            .map(PathBuf::from)
            .unwrap_or_else(|_| manifest_dir.join("scripts/product_analytics_sidemantic.py"));
        let model_dir = std::env::var("HOGFLARE_ANALYTICS_MODEL_DIR")
            .unwrap_or_else(|_| manifest_dir.join("models").display().to_string());
        let persons_table = std::env::var("HOGFLARE_ANALYTICS_PERSONS_TABLE")
            .unwrap_or_else(|_| infer_persons_table(&config.events_table));

        Self {
            manifest_dir,
            python: std::env::var_os("HOGFLARE_ANALYTICS_PYTHON").map(PathBuf::from),
            script_path,
            model_dir,
            persons_table,
        }
    }
}

#[cfg(not(target_arch = "wasm32"))]
struct SidemanticWorker {
    runtime: SidemanticRuntimeConfig,
    child: Child,
    stdin: ChildStdin,
    stdout: Lines<BufReader<ChildStdout>>,
}

#[cfg(not(target_arch = "wasm32"))]
impl SidemanticWorker {
    async fn start(
        runtime: SidemanticRuntimeConfig,
        config: &WarehouseConfig,
    ) -> Result<Self, ProductAnalyticsError> {
        let mut command = match &runtime.python {
            Some(python) => Command::new(python),
            None => {
                let mut command = Command::new("uv");
                command.args(["run", "--script"]);
                command
            }
        };
        let mut child = command
            .arg(&runtime.script_path)
            .arg("--serve")
            .current_dir(&runtime.manifest_dir)
            .env("HOGFLARE_ANALYTICS_ACCOUNT_ID", &config.account_id)
            .env("HOGFLARE_ANALYTICS_BUCKET", &config.bucket_name)
            .env("HOGFLARE_ANALYTICS_R2_SQL_TOKEN", &config.auth_token)
            .env("HOGFLARE_ANALYTICS_EVENTS_TABLE", &config.events_table)
            .env("HOGFLARE_ANALYTICS_PERSONS_TABLE", &runtime.persons_table)
            .env("HOGFLARE_ANALYTICS_MODEL_DIR", &runtime.model_dir)
            .env("UV_NO_PROGRESS", "1")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .map_err(ProductAnalyticsError::Process)?;

        let stdin = child.stdin.take().ok_or_else(|| {
            ProductAnalyticsError::Process(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "sidemantic worker stdin was not available",
            ))
        })?;
        let stdout = child.stdout.take().ok_or_else(|| {
            ProductAnalyticsError::Process(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "sidemantic worker stdout was not available",
            ))
        })?;

        Ok(Self {
            runtime,
            child,
            stdin,
            stdout: BufReader::new(stdout).lines(),
        })
    }

    async fn query(
        &mut self,
        payload: &str,
        request_id: u64,
    ) -> Result<Value, SidemanticWorkerError> {
        self.stdin
            .write_all(payload.as_bytes())
            .await
            .map_err(SidemanticWorkerError::Process)?;
        self.stdin
            .write_all(b"\n")
            .await
            .map_err(SidemanticWorkerError::Process)?;
        self.stdin
            .flush()
            .await
            .map_err(SidemanticWorkerError::Process)?;

        loop {
            let Some(line) = self
                .stdout
                .next_line()
                .await
                .map_err(SidemanticWorkerError::Process)?
            else {
                return Err(SidemanticWorkerError::Eof);
            };
            if line.trim().is_empty() {
                continue;
            }
            let envelope: SidemanticWorkerEnvelope =
                serde_json::from_str(&line).map_err(SidemanticWorkerError::InvalidResponse)?;
            if envelope.request_id != Some(request_id) {
                continue;
            }
            if envelope.ok {
                return envelope.result.ok_or_else(|| {
                    SidemanticWorkerError::Analytics(
                        "sidemantic worker returned ok without a result".to_string(),
                    )
                });
            }
            return Err(SidemanticWorkerError::Analytics(
                envelope
                    .error
                    .unwrap_or_else(|| "sidemantic worker returned an analytics error".to_string()),
            ));
        }
    }
}

#[cfg(not(target_arch = "wasm32"))]
impl Drop for SidemanticWorker {
    fn drop(&mut self) {
        let _ = self.child.start_kill();
    }
}

#[cfg(not(target_arch = "wasm32"))]
#[derive(Deserialize)]
struct SidemanticWorkerEnvelope {
    ok: bool,
    request_id: Option<u64>,
    result: Option<Value>,
    error: Option<String>,
}

#[cfg(not(target_arch = "wasm32"))]
enum SidemanticWorkerError {
    Process(std::io::Error),
    Eof,
    InvalidResponse(serde_json::Error),
    Analytics(String),
}

#[cfg(not(target_arch = "wasm32"))]
impl SidemanticWorkerError {
    fn should_restart_worker(&self) -> bool {
        matches!(
            self,
            Self::Process(_) | Self::Eof | Self::InvalidResponse(_)
        )
    }

    fn into_product_analytics_error(self) -> ProductAnalyticsError {
        match self {
            Self::Process(err) => ProductAnalyticsError::Process(err),
            Self::Eof => ProductAnalyticsError::Process(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "sidemantic worker exited before returning analytics",
            )),
            Self::InvalidResponse(err) => ProductAnalyticsError::InvalidResponse(err),
            Self::Analytics(message) => ProductAnalyticsError::Failed(message),
        }
    }
}

fn is_false(value: &bool) -> bool {
    !*value
}

#[cfg(not(target_arch = "wasm32"))]
fn infer_persons_table(events_table: &str) -> String {
    for (needle, replacement) in [
        ("hogflare_events_v3", "hogflare_persons_v2"),
        ("hogflare_events", "hogflare_persons"),
        ("events", "persons"),
    ] {
        if events_table.contains(needle) {
            return events_table.replace(needle, replacement);
        }
    }
    "default.hogflare_persons_v2".to_string()
}

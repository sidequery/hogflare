use axum::{extract::State, Json};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::{
    flag_control::{FlagControl, FlagControlError},
    AppState,
};

#[derive(Default, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Settings {
    pub console_errors: bool,
    pub failed_requests: bool,
    pub rule: Option<Rule>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Rule {
    path: String,
    flag: String,
    sample_percent: f64,
}

impl Settings {
    fn validate(&self) -> Result<(), FlagControlError> {
        if let Some(rule) = &self.rule {
            if !rule.path.starts_with('/')
                || rule.path.len() > 512
                || rule.path.contains(['?', '#', '\\'])
                || rule.path.chars().any(char::is_whitespace)
            {
                return Err(FlagControlError::Invalid(
                    "Enter a URL path beginning with / without a query or fragment.".into(),
                ));
            }
            if rule.flag.trim().is_empty() || rule.flag.trim() != rule.flag || rule.flag.len() > 256
            {
                return Err(FlagControlError::Invalid(
                    "Enter a feature flag key of up to 256 characters.".into(),
                ));
            }
            if !(0.0..=100.0).contains(&rule.sample_percent) {
                return Err(FlagControlError::Invalid(
                    "Sampling must be between 0 and 100 percent.".into(),
                ));
            }
        }
        Ok(())
    }

    pub fn remote_config(&self, endpoint: &str) -> Value {
        let mut config = json!({
            "endpoint": endpoint, "proxy": true, "recorderVersion":"v2",
            "consoleLogRecordingEnabled":self.console_errors, "networkPayloadCapture": null,
            "sampleRate":null, "minimumDurationMilliseconds":null, "recordCanvas":false,
            "canvasFps":null, "canvasQuality":null, "scriptConfig":{"script":"posthog-recorder"},
            "version":1, "urlTriggers":[], "urlBlocklist":[], "eventTriggers":[],
            "triggerMatchType":null, "masking":null, "linkedFlag":null
        });
        if self.failed_requests {
            // The pinned SDK enables fetch/XHR instrumentation for an options
            // object. Neither side's headers nor bodies are selected.
            config["networkPayloadCapture"] =
                json!({"recordHeaders":{"request":false,"response":false},"recordBody":false});
        }
        if let Some(rule) = &self.rule {
            let path = rule.path.trim_end_matches('/');
            config["urlTriggers"] = json!([{"matching":"regex","url":format!("^https?://[^/?#]+{}(?:[/?#]|$)", regex::escape(path))}]);
            config["linkedFlag"] = json!(rule.flag);
            config["sampleRate"] = json!(rule.sample_percent / 100.0);
            config["triggerMatchType"] = json!("all");
        }
        config
    }
}

#[cfg_attr(target_arch = "wasm32", worker::send)]
pub(crate) async fn current(
    State(state): State<AppState>,
) -> Result<Json<Value>, FlagControlError> {
    let (revision, settings) = state.flag_control.replay_config().await?;
    Ok(Json(
        json!({"revision":revision,"settings":settings,"writable":!matches!(state.flag_control,FlagControl::Deployment)}),
    ))
}

#[derive(Deserialize)]
pub(crate) struct Save {
    expected_revision: u32,
    settings: Settings,
}

#[cfg_attr(target_arch = "wasm32", worker::send)]
pub(crate) async fn save(
    State(state): State<AppState>,
    Json(body): Json<Save>,
) -> Result<Json<Value>, FlagControlError> {
    body.settings.validate()?;
    let version = state
        .flag_control
        .save_replay_config(body.expected_revision, &body.settings)
        .await?;
    Ok(Json(
        json!({"revision":version,"settings":body.settings,"writable":true}),
    ))
}

// Use ordinary rrweb custom markers for normalized diagnostics. Each request
// gets its own timestamp, including when the network plugin batches requests.
fn marker(timestamp: i64, tag: &str, payload: Value) -> Value {
    json!({"type":5,"timestamp":timestamp,"data":{"tag":tag,"payload":payload}})
}

fn normalize_request(request: &Value, timestamp: i64) -> Option<Value> {
    let method = request["method"].as_str()?.to_ascii_uppercase();
    if !matches!(
        method.as_str(),
        "GET" | "POST" | "PUT" | "PATCH" | "HEAD" | "OPTIONS" | "DELETE" | "CONNECT" | "TRACE"
    ) {
        return None;
    }
    let status = request["status"].as_u64().unwrap_or(0);
    if status != 0 && !(400..=599).contains(&status) {
        return None;
    }
    let name = request["name"].as_str()?;
    let base = url::Url::parse("https://relative.invalid").ok()?;
    let url = base.join(name).ok()?;
    if !matches!(url.scheme(), "http" | "https") {
        return None;
    }
    let path: String = url.path().chars().take(1024).collect();
    let duration = request["duration"]
        .as_f64()
        .or_else(|| Some(request["endTime"].as_f64()? - request["startTime"].as_f64()?))
        .filter(|n| n.is_finite() && *n >= 0.)
        .map(|n| n.round() as u64);
    let started = request["timestamp"].as_i64().unwrap_or(timestamp);
    Some(marker(
        started,
        "hogflare/network-error",
        json!({"method":method,"path":path,"status":status,"duration_ms":duration}),
    ))
}

pub(crate) fn filter_diagnostics(items: &mut Vec<Value>, settings: &Settings) -> bool {
    let mut changed = false;
    let mut filtered = Vec::with_capacity(items.len());
    for item in items.drain(..) {
        let event_type = item["type"].as_u64();
        let data = &item["data"];
        let plugin = data["plugin"].as_str();
        let timestamp = item["timestamp"].as_i64().unwrap_or_default();
        if event_type == Some(6) && plugin == Some("rrweb/network@1") {
            if settings.failed_requests {
                if let Some(requests) = data.pointer("/payload/requests").and_then(Value::as_array)
                {
                    filtered.extend(
                        requests
                            .iter()
                            .filter_map(|r| normalize_request(r, timestamp)),
                    );
                }
            }
        } else if event_type == Some(6) && plugin == Some("rrweb/console@1")
            || event_type == Some(3) && data["source"] == 11
        {
            let log = if event_type == Some(6) {
                &data["payload"]
            } else {
                data
            };
            if settings.console_errors && log["level"] == "error" {
                let message: String = log["payload"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .take(4)
                    .map(|part| {
                        serde_json::from_str::<String>(part).unwrap_or_else(|_| part.to_owned())
                    })
                    .collect::<Vec<_>>()
                    .join(" ")
                    .chars()
                    .take(512)
                    .collect();
                filtered.push(marker(
                    timestamp,
                    "hogflare/console-error",
                    json!({"message":message}),
                ));
            }
        } else if event_type == Some(5)
            && matches!(
                data["tag"].as_str(),
                Some("hogflare/console-error" | "hogflare/network-error")
            )
        {
            // These two markers are minted by ingestion, never by an SDK.
        } else if event_type == Some(6) && !data.is_object() {
            // Unknown plugin envelopes cannot be inspected.
        } else {
            filtered.push(item);
            continue;
        }
        changed = true;
    }
    *items = filtered;
    changed
}

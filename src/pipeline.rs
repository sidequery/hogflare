use std::time::Duration;

use chrono::{DateTime, Utc};
use http::StatusCode;
use serde::Serialize;
use serde_json::{Map, Value};
use thiserror::Error;
use tracing::{info, instrument};
use url::Url;
use uuid::Uuid;

#[cfg(not(target_arch = "wasm32"))]
use reqwest::Client;

#[cfg(target_arch = "wasm32")]
use worker::{
    wasm_bindgen::JsValue, wasm_bindgen_futures::spawn_local, AbortController, Delay, Fetch,
    Headers, Method, Request, RequestInit,
};

use crate::models::{
    hash_map_is_empty, AliasRequest, CaptureRequest, EngageRequest, GroupIdentifyRequest,
    IdentifyRequest,
};
use crate::persons::PersonSnapshot;

#[cfg(not(target_arch = "wasm32"))]
const PIPELINE_MAX_RETRIES: usize = 3;

#[derive(Clone)]
pub struct PipelineClient {
    endpoint: Url,
    auth_token: Option<String>,
    #[cfg_attr(not(target_arch = "wasm32"), allow(dead_code))]
    timeout: Duration,
    #[cfg(not(target_arch = "wasm32"))]
    client: Client,
    #[cfg(not(target_arch = "wasm32"))]
    max_retries: usize,
}

impl PipelineClient {
    pub fn new(
        endpoint: Url,
        auth_token: Option<String>,
        timeout: Duration,
    ) -> Result<Self, PipelineError> {
        #[cfg(not(target_arch = "wasm32"))]
        let client = Client::builder()
            .timeout(timeout)
            .build()
            .map_err(PipelineError::ClientBuild)?;

        Ok(Self {
            endpoint,
            auth_token,
            timeout,
            #[cfg(not(target_arch = "wasm32"))]
            client,
            #[cfg(not(target_arch = "wasm32"))]
            max_retries: PIPELINE_MAX_RETRIES,
        })
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub fn new_without_retries(
        endpoint: Url,
        auth_token: Option<String>,
        timeout: Duration,
    ) -> Result<Self, PipelineError> {
        let mut client = Self::new(endpoint, auth_token, timeout)?;
        client.max_retries = 0;
        Ok(client)
    }

    #[instrument(skip(self, events), fields(event_count = events.len()))]
    pub async fn send(&self, events: Vec<PipelineEvent>) -> Result<(), PipelineError> {
        if events.is_empty() {
            return Ok(());
        }
        self.send_records(events).await
    }

    #[instrument(skip(self, records), fields(record_count = records.len()))]
    pub async fn send_records<T>(&self, records: Vec<T>) -> Result<(), PipelineError>
    where
        T: Serialize,
    {
        #[cfg(not(target_arch = "wasm32"))]
        {
            for attempt in 0..=self.max_retries {
                let mut request = self.client.post(self.endpoint.clone()).json(&records);

                if let Some(token) = &self.auth_token {
                    request = request.bearer_auth(token);
                }

                let response = match request.send().await {
                    Ok(response) => response,
                    Err(err) if attempt < self.max_retries => {
                        eprintln!("pipeline request transport error, retrying: {err}");
                        pipeline_sleep_before_retry(attempt).await;
                        continue;
                    }
                    Err(err) => return Err(PipelineError::Transport(err)),
                };
                let status = StatusCode::from_u16(response.status().as_u16())
                    .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
                let body = response.text().await.unwrap_or_default();

                if !status.is_success() {
                    if retryable_pipeline_status(status) && attempt < self.max_retries {
                        pipeline_sleep_before_retry(attempt).await;
                        continue;
                    }
                    return Err(PipelineError::UnexpectedResponse { status, body });
                }

                info!(
                    status = %status,
                    response = %body,
                    "pipeline request successful"
                );

                return Ok(());
            }

            unreachable!("retry loop always returns")
        }

        #[cfg(target_arch = "wasm32")]
        {
            let body = serde_json::to_string(&records).map_err(PipelineError::Serialize)?;

            let headers = Headers::new();
            headers
                .set("content-type", "application/json")
                .map_err(PipelineError::RequestBuild)?;

            if let Some(token) = &self.auth_token {
                headers
                    .set("authorization", &format!("Bearer {token}"))
                    .map_err(PipelineError::RequestBuild)?;
            }

            let mut init = RequestInit::new();
            init.with_method(Method::Post);
            init.with_headers(headers);
            init.with_body(Some(JsValue::from_str(&body)));

            let request = Request::new_with_init(self.endpoint.as_str(), &init)
                .map_err(PipelineError::RequestBuild)?;

            let controller = AbortController::default();
            let signal = controller.signal();
            let timeout = self.timeout;

            if timeout.as_secs() > 0 {
                spawn_local(async move {
                    Delay::from(timeout).await;
                    controller.abort();
                });
            }

            let mut response = Fetch::Request(request)
                .send_with_signal(&signal)
                .await
                .map_err(PipelineError::Transport)?;

            let status = StatusCode::from_u16(response.status_code())
                .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);

            if !status.is_success() {
                let body = response.text().await.unwrap_or_default();
                return Err(PipelineError::UnexpectedResponse { status, body });
            }

            let body = response.text().await.unwrap_or_default();
            info!(
                status = %status,
                response = %body,
                "pipeline request successful"
            );

            Ok(())
        }
    }
}

#[cfg(not(target_arch = "wasm32"))]
fn retryable_pipeline_status(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::INTERNAL_SERVER_ERROR
            | StatusCode::BAD_GATEWAY
            | StatusCode::SERVICE_UNAVAILABLE
            | StatusCode::TOO_MANY_REQUESTS
    )
}

#[cfg(not(target_arch = "wasm32"))]
async fn pipeline_sleep_before_retry(attempt: usize) {
    let seconds = 2_u64.pow(attempt as u32);
    tokio::time::sleep(Duration::from_secs(seconds)).await;
}

#[derive(Debug, Serialize, Clone, PartialEq)]
pub struct PersonPipelineRecord {
    pub uuid: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub team_id: Option<i64>,
    pub source: &'static str,
    pub operation: String,
    pub person_id: String,
    pub person_int_id: i64,
    pub canonical_distinct_id: String,
    pub distinct_ids: Value,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub version: i64,
    pub properties: Value,
    pub properties_set_once: Value,
    pub merged_properties: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub api_key: Option<String>,
    pub source_event_uuid: String,
}

impl PersonPipelineRecord {
    pub fn from_snapshot(
        snapshot: &PersonSnapshot,
        operation: impl Into<String>,
        event: &PipelineEvent,
    ) -> Option<Self> {
        let record = snapshot.record.as_ref()?;
        Some(Self {
            uuid: Uuid::new_v5(
                &Uuid::NAMESPACE_OID,
                format!("{}:{}", event.uuid, record.uuid).as_bytes(),
            )
            .to_string(),
            team_id: record.team_id,
            source: "hogflare",
            operation: operation.into(),
            person_id: record.uuid.clone(),
            person_int_id: record.id,
            canonical_distinct_id: snapshot.canonical_id.clone(),
            distinct_ids: Value::Array(
                record
                    .distinct_ids
                    .iter()
                    .cloned()
                    .map(Value::String)
                    .collect(),
            ),
            created_at: record.created_at,
            updated_at: Utc::now(),
            version: record.version,
            properties: Value::Object(record.properties.clone()),
            properties_set_once: Value::Object(record.properties_set_once.clone()),
            merged_properties: record.merged_properties(),
            api_key: event.api_key.clone(),
            source_event_uuid: event.uuid.clone(),
        })
    }
}

#[derive(Debug, Serialize, Clone, PartialEq)]
pub struct PipelineEvent {
    pub uuid: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub team_id: Option<i64>,
    pub source: &'static str,
    pub event: String,
    pub distinct_id: String,
    pub created_at: DateTime<Utc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timestamp: Option<DateTime<Utc>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub properties: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub context: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub person_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub person_created_at: Option<DateTime<Utc>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub person_properties: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group0: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group1: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group2: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group3: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group4: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group_properties: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub api_key: Option<String>,
    #[serde(skip_serializing_if = "hash_map_is_empty")]
    pub extra: std::collections::HashMap<String, Value>,
}

fn sdk_event_id(extra: &std::collections::HashMap<String, Value>) -> String {
    extra
        .get("uuid")
        .and_then(Value::as_str)
        .and_then(|id| Uuid::parse_str(id).ok())
        .unwrap_or_else(Uuid::new_v4)
        .to_string()
}

impl PipelineEvent {
    pub fn from_capture(payload: CaptureRequest) -> Self {
        Self {
            uuid: sdk_event_id(&payload.extra),
            team_id: None,
            source: "posthog",
            event: payload.event,
            distinct_id: payload.distinct_id,
            created_at: Utc::now(),
            timestamp: payload.timestamp,
            properties: payload.properties,
            context: payload.context,
            person_id: None,
            person_created_at: None,
            person_properties: None,
            group0: None,
            group1: None,
            group2: None,
            group3: None,
            group4: None,
            group_properties: None,
            api_key: payload.api_key,
            extra: payload.extra,
        }
    }

    pub fn from_identify(payload: IdentifyRequest) -> Self {
        Self {
            uuid: sdk_event_id(&payload.extra),
            team_id: None,
            source: "posthog",
            event: "$identify".to_string(),
            distinct_id: payload.distinct_id,
            created_at: Utc::now(),
            timestamp: payload.timestamp,
            properties: None,
            context: payload.context,
            person_id: None,
            person_created_at: None,
            person_properties: payload.properties,
            group0: None,
            group1: None,
            group2: None,
            group3: None,
            group4: None,
            group_properties: None,
            api_key: payload.api_key,
            extra: payload.extra,
        }
    }

    pub fn from_group_identify(payload: GroupIdentifyRequest) -> Self {
        let mut extra = payload.extra;
        extra.insert(
            "group_type".to_string(),
            Value::String(payload.group_type.clone()),
        );
        extra.insert(
            "group_key".to_string(),
            Value::String(payload.group_key.clone()),
        );

        Self {
            uuid: sdk_event_id(&extra),
            team_id: None,
            source: "posthog",
            event: "$groupidentify".to_string(),
            distinct_id: payload.group_key,
            created_at: Utc::now(),
            timestamp: payload.timestamp,
            properties: payload.properties,
            context: None,
            person_id: None,
            person_created_at: None,
            person_properties: None,
            group0: None,
            group1: None,
            group2: None,
            group3: None,
            group4: None,
            group_properties: None,
            api_key: payload.api_key,
            extra,
        }
    }

    pub fn from_alias(payload: AliasRequest) -> Self {
        let mut extra = payload.extra;
        extra.insert("alias".to_string(), Value::String(payload.alias.clone()));

        Self {
            uuid: sdk_event_id(&extra),
            team_id: None,
            source: "posthog",
            event: "$create_alias".to_string(),
            distinct_id: payload.distinct_id,
            created_at: Utc::now(),
            timestamp: payload.timestamp,
            properties: None,
            context: None,
            person_id: None,
            person_created_at: None,
            person_properties: None,
            group0: None,
            group1: None,
            group2: None,
            group3: None,
            group4: None,
            group_properties: None,
            api_key: payload.api_key,
            extra,
        }
    }

    pub fn from_engage(payload: EngageRequest) -> Self {
        let mut extra = payload.extra;
        if let Some(set) = payload.set {
            extra.insert("$set".to_string(), set);
        }
        if let Some(set_once) = payload.set_once {
            extra.insert("$set_once".to_string(), set_once);
        }
        if let Some(unset) = payload.unset {
            extra.insert("$unset".to_string(), unset);
        }
        if let Some(group_set) = payload.group_set {
            extra.insert("$group_set".to_string(), group_set);
        }

        Self {
            uuid: sdk_event_id(&extra),
            team_id: None,
            source: "posthog",
            event: "$engage".to_string(),
            distinct_id: payload.distinct_id,
            created_at: Utc::now(),
            timestamp: payload.timestamp,
            properties: None,
            context: None,
            person_id: None,
            person_created_at: None,
            person_properties: None,
            group0: None,
            group1: None,
            group2: None,
            group3: None,
            group4: None,
            group_properties: None,
            api_key: payload.api_key,
            extra,
        }
    }

    pub fn from_session_recording(
        distinct_id: String,
        event: String,
        properties: Value,
        api_key: Option<String>,
        timestamp: Option<DateTime<Utc>>,
        extra: std::collections::HashMap<String, Value>,
    ) -> Self {
        Self {
            uuid: sdk_event_id(&extra),
            team_id: None,
            source: "posthog",
            event,
            distinct_id,
            created_at: Utc::now(),
            timestamp,
            properties: Some(properties),
            context: None,
            person_id: None,
            person_created_at: None,
            person_properties: None,
            group0: None,
            group1: None,
            group2: None,
            group3: None,
            group4: None,
            group_properties: None,
            api_key,
            extra,
        }
    }

    pub fn with_team_id(mut self, team_id: Option<i64>) -> Self {
        self.team_id = team_id;
        self
    }

    pub(crate) fn as_hogflare_internal(mut self) -> Self {
        self.source = "hogflare";
        self
    }

    pub fn with_person(
        mut self,
        person_id: Option<String>,
        person_created_at: Option<DateTime<Utc>>,
        person_properties: Option<Value>,
    ) -> Self {
        let identified = person_id.is_some()
            && self
                .properties
                .as_ref()
                .and_then(|props| props.get("$is_identified"))
                .and_then(Value::as_bool)
                .unwrap_or(true);
        self.extra
            .insert("hogflare_person_identified".into(), Value::Bool(identified));
        if let Some(person_id) = person_id {
            self.person_id = Some(person_id);
        }
        if let Some(person_created_at) = person_created_at {
            self.person_created_at = Some(person_created_at);
        }
        if let Some(person_properties) = person_properties {
            self.person_properties = Some(person_properties);
        }
        self
    }

    pub fn with_groups(
        mut self,
        group_slots: [Option<String>; 5],
        group_properties: Option<Value>,
    ) -> Self {
        self.group0 = group_slots[0].clone();
        self.group1 = group_slots[1].clone();
        self.group2 = group_slots[2].clone();
        self.group3 = group_slots[3].clone();
        self.group4 = group_slots[4].clone();
        self.group_properties = group_properties;
        self
    }

    pub fn with_sent_at(mut self, sent_at: Option<DateTime<Utc>>) -> Self {
        if let Some(sent_at) = sent_at {
            self.extra
                .entry("$sent_at".to_string())
                .or_insert(Value::String(sent_at.to_rfc3339()));
        }
        self
    }

    pub fn with_enrichment(mut self, enrichment: &Map<String, Value>) -> Self {
        if enrichment.is_empty() {
            return self;
        }

        let merged = match self.properties.take() {
            Some(Value::Object(mut props)) => {
                for (key, value) in enrichment {
                    if !props.contains_key(key) {
                        props.insert(key.clone(), value.clone());
                    }
                }
                Value::Object(props)
            }
            Some(Value::Null) | None => Value::Object(enrichment.clone()),
            Some(other) => other,
        };

        self.properties = Some(merged);
        self
    }
}

#[derive(Debug, Error)]
pub enum PipelineError {
    #[error("failed to create HTTP client: {0}")]
    #[cfg(not(target_arch = "wasm32"))]
    ClientBuild(#[source] reqwest::Error),
    #[error("failed to deliver events to Cloudflare pipeline: {0}")]
    #[cfg(not(target_arch = "wasm32"))]
    Transport(#[source] reqwest::Error),
    #[error("failed to deliver events to Cloudflare pipeline: {0}")]
    #[cfg(target_arch = "wasm32")]
    Transport(#[source] worker::Error),
    #[error("failed to build pipeline request: {0}")]
    #[cfg(target_arch = "wasm32")]
    RequestBuild(#[source] worker::Error),
    #[error("failed to serialize pipeline payload: {0}")]
    #[cfg(target_arch = "wasm32")]
    Serialize(#[source] serde_json::Error),
    #[error("pipeline responded with {status}: {body}")]
    UnexpectedResponse { status: StatusCode, body: String },
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;
    use serde_json::{json, Value};

    #[test]
    fn converts_group_identify_payload() {
        let mut extra = std::collections::HashMap::new();
        extra.insert("source".to_string(), Value::String("sdk".to_string()));

        let payload = GroupIdentifyRequest {
            api_key: Some("phc_group".to_string()),
            group_type: "company".to_string(),
            group_key: "group_1".to_string(),
            properties: Some(json!({ "size": 10 })),
            timestamp: Some(chrono::Utc.timestamp_millis_opt(1_700_000_000_000).unwrap()),
            extra,
        };

        let event = PipelineEvent::from_group_identify(payload);

        assert_eq!(event.event, "$groupidentify");
        assert_eq!(event.distinct_id, "group_1");
        assert_eq!(event.api_key.as_deref(), Some("phc_group"));
        assert_eq!(event.properties, Some(json!({ "size": 10 })));
        assert!(event.context.is_none());
        assert_eq!(
            event.extra.get("group_type"),
            Some(&Value::String("company".to_string()))
        );
        assert_eq!(
            event.extra.get("group_key"),
            Some(&Value::String("group_1".to_string()))
        );
    }

    #[test]
    fn converts_alias_payload() {
        let mut extra = std::collections::HashMap::new();
        extra.insert("source".to_string(), Value::String("sdk".to_string()));

        let payload = AliasRequest {
            api_key: Some("phc_alias".to_string()),
            distinct_id: "primary".to_string(),
            alias: "secondary".to_string(),
            timestamp: Some(chrono::Utc.timestamp_millis_opt(1_700_000_000_000).unwrap()),
            extra,
        };

        let event = PipelineEvent::from_alias(payload);
        assert_eq!(event.event, "$create_alias");
        assert_eq!(event.distinct_id, "primary");
        assert_eq!(
            event.extra.get("alias"),
            Some(&Value::String("secondary".to_string()))
        );
    }

    #[test]
    fn converts_engage_payload() {
        let payload = EngageRequest {
            api_key: Some("phc_people".to_string()),
            distinct_id: "user_123".to_string(),
            set: Some(json!({ "name": "Alex" })),
            set_once: Some(json!({ "created_at": "2024-01-01" })),
            unset: Some(json!(["tmp"])),
            group_set: Some(json!({ "company": "sidequery" })),
            timestamp: None,
            extra: std::collections::HashMap::new(),
        };

        let event = PipelineEvent::from_engage(payload);
        assert_eq!(event.event, "$engage");
        assert_eq!(event.extra.get("$set").unwrap(), &json!({ "name": "Alex" }));
    }

    #[test]
    fn converts_session_recording_payload() {
        let payload = json!({
            "data": {
                "chunk_id": 0,
                "chunk": "base64",
                "metadata": {
                    "distinct_id": "recording-user"
                }
            }
        });

        let event = PipelineEvent::from_session_recording(
            "recording-user".to_string(),
            "$snapshot".to_string(),
            payload.clone(),
            Some("phc_session".to_string()),
            None,
            std::collections::HashMap::new(),
        );

        assert_eq!(event.event, "$snapshot");
        assert_eq!(event.distinct_id, "recording-user");
        assert_eq!(event.api_key.as_deref(), Some("phc_session"));
        assert_eq!(event.properties, Some(payload));
    }

    #[test]
    fn merges_enrichment_without_overwrite() {
        let payload = CaptureRequest {
            api_key: Some("phc_capture".to_string()),
            event: "test-event".to_string(),
            distinct_id: "user-1".to_string(),
            properties: Some(json!({
                "$ip": "203.0.113.1",
                "existing": true
            })),
            timestamp: None,
            context: None,
            extra: std::collections::HashMap::new(),
        };

        let mut enrichment = Map::new();
        enrichment.insert("$ip".to_string(), Value::String("198.51.100.2".to_string()));
        enrichment.insert("cf_ray".to_string(), Value::String("ray-xyz".to_string()));

        let event = PipelineEvent::from_capture(payload).with_enrichment(&enrichment);
        let props = match event.properties {
            Some(Value::Object(props)) => props,
            other => panic!("expected properties object, got {other:?}"),
        };

        assert_eq!(
            props.get("$ip"),
            Some(&Value::String("203.0.113.1".to_string()))
        );
        assert_eq!(
            props.get("cf_ray"),
            Some(&Value::String("ray-xyz".to_string()))
        );
        assert_eq!(props.get("existing"), Some(&Value::Bool(true)));
    }
}

use axum::{
    body::{to_bytes, Body},
    extract::{Request, State},
    http::{header, HeaderMap, HeaderValue, Method, StatusCode},
    middleware::Next,
    response::{IntoResponse, Response},
    Json,
};
use chrono::{DateTime, Duration, Utc};
use flate2::{
    read::{MultiGzDecoder, ZlibDecoder},
    write::GzEncoder,
    Compression,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::{
    collections::BTreeMap,
    io::{Read, Write},
};
use uuid::Uuid;

use crate::{
    extractors::{verify_signature, RequestEnrichment},
    persist_batch_items, AppError, AppState,
};

pub(crate) async fn recorder() -> impl IntoResponse {
    (
        [(
            header::CONTENT_TYPE,
            "application/javascript; charset=utf-8",
        )],
        concat!(
            include_str!("../assets/vendor/posthog-recorder-1.373.4.js"),
            "\n",
            include_str!("replay_plugins.js")
        ),
    )
}

pub(crate) async fn sdk_cors(request: Request, next: Next) -> Response {
    let Some(origin) = request.headers().get(header::ORIGIN).cloned() else {
        return next.run(request).await;
    };
    let preflight = request.method() == Method::OPTIONS;
    let requested_headers = request
        .headers()
        .get(header::ACCESS_CONTROL_REQUEST_HEADERS)
        .cloned();
    let mut response = if preflight {
        StatusCode::NO_CONTENT.into_response()
    } else {
        next.run(request).await
    };
    let headers = response.headers_mut();
    headers.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, origin);
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_CREDENTIALS,
        HeaderValue::from_static("true"),
    );
    headers.append(header::VARY, HeaderValue::from_static("Origin"));
    if preflight {
        headers.insert(
            header::ACCESS_CONTROL_ALLOW_METHODS,
            HeaderValue::from_static("POST, GET, OPTIONS"),
        );
        headers.append(
            header::VARY,
            HeaderValue::from_static("Access-Control-Request-Headers"),
        );
        if let Some(requested) = requested_headers {
            headers.insert(header::ACCESS_CONTROL_ALLOW_HEADERS, requested);
        }
    }
    response
}

// Capture v1 guarantees whole-request rejection for invalid types or UUIDs, before any
// writes, but per-event decisions for content errors. Keep these validation stages separate.
#[derive(Deserialize)]
struct Envelope {
    created_at: String,
    batch: Vec<WireEvent>,
    #[serde(default)]
    historical_migration: Value,
}

#[derive(Deserialize)]
struct WireEvent {
    uuid: String,
    event: String,
    distinct_id: String,
    timestamp: String,
    session_id: Option<String>,
    window_id: Option<String>,
    #[serde(default = "empty_properties")]
    properties: Value,
    #[serde(default)]
    options: Value,
}

fn empty_properties() -> Value {
    Value::Object(Map::new())
}

struct CaptureHeaders<'a> {
    token: &'a str,
    request_time: DateTime<Utc>,
    sdk: Option<(&'a str, &'a str)>,
}

type Failure = (StatusCode, &'static str);
const BAD_REQUEST: StatusCode = StatusCode::BAD_REQUEST;
const INVALID_HEADER: Failure = (BAD_REQUEST, "invalid_header_value");

fn required<'a>(headers: &'a HeaderMap, key: &'static str) -> Result<&'a str, Failure> {
    let value = headers
        .get(key)
        .ok_or((BAD_REQUEST, "missing_required_headers"))?;
    let value = value.to_str().map_err(|_| INVALID_HEADER)?;
    if value.trim().is_empty() {
        return Err(INVALID_HEADER);
    }
    Ok(value)
}

fn parse_headers(headers: &HeaderMap) -> Result<CaptureHeaders<'_>, Failure> {
    let auth = headers
        .get(header::AUTHORIZATION)
        .ok_or((StatusCode::UNAUTHORIZED, "missing_authorization"))?
        .to_str()
        .map_err(|_| INVALID_HEADER)?;
    let (scheme, token) = auth.split_once(' ').ok_or(INVALID_HEADER)?;
    if !scheme.eq_ignore_ascii_case("bearer") {
        return Err(INVALID_HEADER);
    }
    if !token.starts_with("phc_")
        || token.len() == 4
        || token.bytes().any(|b| !(0x21..=0x7e).contains(&b))
    {
        return Err((StatusCode::UNAUTHORIZED, "invalid_api_token"));
    }
    let content_type = required(headers, "content-type")?
        .split(';')
        .next()
        .unwrap_or_default()
        .trim();
    if !content_type.eq_ignore_ascii_case("application/json") {
        return Err((
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "unsupported_content_type",
        ));
    }
    required(headers, "user-agent")?;
    Uuid::parse_str(required(headers, "posthog-request-id")?).map_err(|_| INVALID_HEADER)?;
    if required(headers, "posthog-attempt")?
        .parse::<u32>()
        .unwrap_or(0)
        == 0
    {
        return Err(INVALID_HEADER);
    }
    let request_time = required(headers, "posthog-request-timestamp")?
        .parse()
        .map_err(|_| INVALID_HEADER)?;
    let sdk = required(headers, "posthog-sdk-info")?;
    let sdk = (sdk.len() <= 200)
        .then(|| sdk.split_once('/'))
        .flatten()
        .filter(|(name, version)| !name.is_empty() && !version.is_empty());
    Ok(CaptureHeaders {
        token,
        request_time,
        sdk,
    })
}

const MIB: usize = 1024 * 1024;

async fn decode(
    headers: &HeaderMap,
    body: Body,
    ai: bool,
    signing: Option<&str>,
) -> Result<Vec<u8>, Failure> {
    let compressed_limit = if ai { 20 * MIB } else { 10 * MIB };
    let limit = compressed_limit * 5;
    let too_large = (StatusCode::PAYLOAD_TOO_LARGE, "request_too_large");
    let bytes = to_bytes(body, compressed_limit)
        .await
        .map_err(|_| too_large)?;
    if bytes.is_empty() {
        return Err((BAD_REQUEST, "empty_body"));
    }
    verify_signature(headers, &bytes, signing)
        .map_err(|_| (StatusCode::UNAUTHORIZED, "invalid_signature"))?;
    let Some(encoding) = headers.get(header::CONTENT_ENCODING) else {
        return Ok(bytes.to_vec());
    };
    let decode_error = (BAD_REQUEST, "request_decoding_error");
    let reader: Box<dyn Read> = match encoding
        .to_str()
        .map_err(|_| INVALID_HEADER)?
        .trim()
        .to_ascii_lowercase()
        .as_str()
    {
        "gzip" => Box::new(MultiGzDecoder::new(bytes.as_ref())),
        "deflate" => Box::new(ZlibDecoder::new(bytes.as_ref())),
        "br" => Box::new(brotli::Decompressor::new(bytes.as_ref(), 4096)),
        "zstd" => Box::new(
            ruzstd::decoding::StreamingDecoder::new(bytes.as_ref()).map_err(|_| decode_error)?,
        ),
        _ => return Err((StatusCode::UNSUPPORTED_MEDIA_TYPE, "unsupported_encoding")),
    };
    let mut result = Vec::new();
    reader
        .take((limit + 1) as u64)
        .read_to_end(&mut result)
        .map_err(|_| decode_error)?;
    if result.len() > limit {
        return Err(too_large);
    }
    Ok(result)
}

#[derive(Serialize, Default)]
struct Outcome {
    result: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    details: Option<&'static str>,
    #[serde(skip_serializing_if = "is_zero")]
    duplicates_dropped: usize,
}
fn is_zero(n: &usize) -> bool {
    *n == 0
}
fn outcome(result: &'static str, details: Option<&'static str>) -> Outcome {
    Outcome {
        result,
        details,
        duplicates_dropped: 0,
    }
}

fn bool_option(value: Option<&Value>) -> Result<Option<bool>, &'static str> {
    match value {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Bool(v)) => Ok(Some(*v)),
        Some(v) => match v
            .as_str()
            .map(str::to_ascii_lowercase)
            .unwrap_or_else(|| v.to_string())
            .as_str()
        {
            "true" | "1" => Ok(Some(true)),
            "false" | "0" => Ok(Some(false)),
            _ => Err("invalid_options"),
        },
    }
}

fn string_property<'a>(props: &'a Map<String, Value>, key: &str) -> Option<&'a str> {
    props
        .get(key)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
}

impl WireEvent {
    fn normalize(
        self,
        id: Uuid,
        headers: &CaptureHeaders<'_>,
        now: DateTime<Utc>,
        ai: bool,
        historical: bool,
    ) -> Result<(Value, bool), &'static str> {
        if self.event.is_empty() {
            return Err("missing_event_name");
        }
        if self.event.len() > 200 {
            return Err("event_name_too_long");
        }
        if self.distinct_id.trim().is_empty() {
            return Err("missing_distinct_id");
        }
        if self.distinct_id.len() > 200 {
            return Err("distinct_id_too_large");
        }
        if ai && !self.event.starts_with("$ai_") {
            return Err("misrouted_event");
        }
        let mut timestamp: DateTime<Utc> = self
            .timestamp
            .parse()
            .map_err(|_| "invalid_event_timestamp")?;
        let Value::Object(mut props) = self.properties else {
            return Err("malformed_event_properties");
        };
        let options = match self.options {
            Value::Null => Map::new(),
            Value::Object(map) => map,
            _ => return Err("invalid_options"),
        };
        let placeholder = matches!(
            self.distinct_id.trim().to_ascii_lowercase().as_str(),
            "anonymous"
                | "guest"
                | "distinctid"
                | "distinct_id"
                | "id"
                | "not_authenticated"
                | "email"
                | "undefined"
                | "true"
                | "false"
                | "null"
                | "system"
        );
        let process_person = bool_option(
            options
                .get("process_person_profile")
                .filter(|v| !v.is_null())
                .or_else(|| props.get("$process_person_profile")),
        )?
        .unwrap_or(true)
            && !placeholder;
        if process_person {
            props.remove("$process_person_profile");
        } else {
            props.insert("$process_person_profile".into(), json!(false));
        }
        if let Some(value) = bool_option(
            options
                .get("cookieless_mode")
                .filter(|v| !v.is_null())
                .or_else(|| props.get("$cookieless_mode")),
        )? {
            // Writing identified rows for a cookieless request would silently reverse its privacy setting.
            if value {
                return Err("cookieless_mode_not_enabled");
            }
            props.remove("$cookieless_mode");
        }
        props.remove("$ignore_sent_at");
        if !bool_option(options.get("disable_skew_correction"))?.unwrap_or(false) {
            timestamp = timestamp
                .checked_add_signed(now - headers.request_time)
                .ok_or("invalid_event_timestamp")?;
        } else {
            props.insert("$ignore_sent_at".into(), json!(true));
        }
        if timestamp > now + Duration::hours(23) {
            timestamp = now;
        }
        props.remove("$product_tour_id");
        if let Some(tour) = options.get("product_tour_id").filter(|v| !v.is_null()) {
            let value = match tour {
                Value::String(v) => v.clone(),
                Value::Number(v) if v.is_i64() || v.is_u64() => v.to_string(),
                _ => return Err("invalid_options"),
            };
            if !value.is_empty() {
                props.insert("$product_tour_id".into(), json!(value));
            }
        }
        if let Some(s) = self.session_id {
            props.insert("$session_id".into(), json!(s));
        }
        if let Some(w) = self.window_id {
            props.insert("$window_id".into(), json!(w));
        }
        if let Some((library, version)) = headers.sdk {
            match string_property(&props, "$lib") {
                None => {
                    props.insert("$lib".into(), json!(library));
                    props.insert("$lib_version".into(), json!(version));
                }
                Some(name)
                    if name == library && string_property(&props, "$lib_version").is_none() =>
                {
                    props.insert("$lib_version".into(), json!(version));
                }
                _ => {}
            }
        }
        let mut event = json!({"uuid": id, "event": self.event, "timestamp": timestamp,
            "distinct_id": self.distinct_id, "properties": props});
        if historical {
            event["historical_migration"] = json!(true);
        }
        let size = serde_json::to_vec(&event)
            .map_err(|_| "event_too_big")?
            .len();
        if size > if ai { 8 * MIB } else { MIB } {
            return Err(if self.event.starts_with("$ai_") {
                "ai_event_too_big"
            } else {
                "event_too_big"
            });
        }
        Ok((event, placeholder))
    }
}

#[cfg_attr(target_arch = "wasm32", worker::send)]
pub(crate) async fn capture(
    State(state): State<AppState>,
    enrichment: RequestEnrichment,
    request: Request,
) -> Response {
    let (parts, body) = request.into_parts();
    let ai = parts.uri.path().trim_end_matches('/') == "/i/v1/ai/events";
    let result = process(&state, enrichment, &parts.headers, body, ai).await;
    let mut response = match result {
        Ok(results) => Json(json!({"results":results})).into_response(),
        Err((status, tag)) => (
            status,
            Json(
                json!({"error":tag,"error_description":tag.replace('_', " "),
            "error_uri":"https://posthog.com/docs/api/capture-v1"}),
            ),
        )
            .into_response(),
    };
    if let Some(id) = parts.headers.get("posthog-request-id") {
        response
            .headers_mut()
            .insert("posthog-request-id", id.clone());
    }
    if parts
        .headers
        .get(header::ACCEPT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|value| {
            value
                .split(',')
                .any(|token| token.trim().eq_ignore_ascii_case("gzip"))
        })
    {
        let (mut parts, body) = response.into_parts();
        if let Ok(bytes) = to_bytes(body, usize::MAX).await {
            let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
            if encoder.write_all(&bytes).is_ok() {
                if let Ok(compressed) = encoder.finish() {
                    parts
                        .headers
                        .insert(header::CONTENT_ENCODING, HeaderValue::from_static("gzip"));
                    parts.headers.remove(header::CONTENT_LENGTH);
                    return Response::from_parts(parts, Body::from(compressed));
                }
            }
            return Response::from_parts(parts, Body::from(bytes));
        }
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    response
}

async fn process(
    state: &AppState,
    enrichment: RequestEnrichment,
    raw: &HeaderMap,
    body: Body,
    ai: bool,
) -> Result<BTreeMap<Uuid, Outcome>, Failure> {
    let headers = parse_headers(raw)?;
    let now = Utc::now();
    let bytes = decode(raw, body, ai, state.signing_secret.as_deref()).await?;
    let envelope: Envelope =
        serde_json::from_slice(&bytes).map_err(|_| (BAD_REQUEST, "request_parsing_error"))?;
    envelope
        .created_at
        .parse::<DateTime<Utc>>()
        .map_err(|_| (BAD_REQUEST, "invalid_batch"))?;
    if envelope.batch.is_empty() {
        return Err((BAD_REQUEST, "empty_batch"));
    }
    // Validate all UUIDs before mutating the project or sending a row.
    let events: Vec<_> = envelope
        .batch
        .into_iter()
        .map(|event| {
            if event.uuid.is_empty() {
                return Err((BAD_REQUEST, "missing_event_uuid"));
            }
            let id =
                Uuid::parse_str(&event.uuid).map_err(|_| (BAD_REQUEST, "invalid_event_uuid"))?;
            Ok((id, event))
        })
        .collect::<Result<_, _>>()?;
    let project_matches = state
        .decide_api_token
        .as_deref()
        .is_none_or(|key| key == headers.token);
    let mut results = BTreeMap::<Uuid, Outcome>::new();
    let public_key = headers.token.to_owned();
    let mut valid = Vec::new();
    let mut ids = Vec::new();
    for (id, event) in events {
        if let Some(existing) = results.get_mut(&id) {
            existing.duplicates_dropped += 1;
            continue;
        }
        let result = if !project_matches {
            outcome("ok", None)
        } else {
            match event.normalize(
                id,
                &headers,
                now,
                ai,
                envelope.historical_migration.as_bool() == Some(true),
            ) {
                Err(tag) => outcome("drop", Some(tag)),
                Ok((event, placeholder)) => {
                    let identity_only = matches!(
                        event["event"].as_str(),
                        Some(
                            "$identify" | "$groupidentify" | "$create_alias" | "$merge_dangerously"
                        )
                    );
                    if identity_only && event["properties"]["$process_person_profile"] == false {
                        outcome("ok", None)
                    } else if let Ok(item) = crate::convert_batch_item(event, Some(&public_key)) {
                        ids.push(id);
                        valid.push(item);
                        if placeholder {
                            outcome("warning", Some("person_processing_disabled"))
                        } else {
                            outcome("ok", None)
                        }
                    } else {
                        outcome("drop", Some("malformed_event_properties"))
                    }
                }
            }
        };
        results.insert(id, result);
    }
    if !valid.is_empty() {
        if let Err(error) = persist_batch_items(state, enrichment.properties(), None, valid).await {
            tracing::warn!(%error, "capture v1 batch was not persisted");
            let (result, detail) = match error {
                AppError::InvalidPayload(_) => ("drop", "malformed_event_properties"),
                _ => ("retry", "not_persisted"),
            };
            for id in ids {
                if let Some(out) = results.get_mut(&id) {
                    out.result = result;
                    out.details = Some(detail);
                }
            }
        }
    }
    Ok(results)
}

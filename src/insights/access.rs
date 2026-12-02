use axum::{
    extract::{Path, RawQuery, State},
    http::{header, HeaderMap, HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use chrono::{DateTime, Datelike, Duration, Months, NaiveDate, Utc};
use serde::Deserialize;
use serde_json::json;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

use super::{error, parse_id, Operation, Output};
use crate::{product_analytics::ProductAnalyticsQuery, AppState};

pub(crate) fn management() -> Router<AppState> {
    Router::new().route(
        "/analytics/api/insights/:id/access",
        get(status).post(issue).delete(revoke),
    )
}

pub(crate) fn results() -> Router<AppState> {
    Router::new().route("/api/insights/:id/results", get(results_handler))
}

fn unavailable() -> Response {
    error(
        StatusCode::SERVICE_UNAVAILABLE,
        "Insight access is unavailable.",
    )
}

fn missing() -> Response {
    error(StatusCode::NOT_FOUND, "Insight not found.")
}

#[cfg_attr(target_arch = "wasm32", worker::send)]
async fn status(State(state): State<AppState>, Path(id): Path<String>) -> Response {
    let Some(id) = parse_id(&id) else {
        return missing();
    };
    let Some(project) = state.reviewer.project() else {
        return unavailable();
    };
    match state
        .insights
        .execute(project, Operation::ReadAccess(id.clone()))
        .await
    {
        Ok(Output::Access { digest: Some(_) }) => Json(json!({"enabled": true})).into_response(),
        Ok(Output::Access { digest: None }) => {
            match state.insights.execute(project, Operation::Open(id)).await {
                Ok(Output::One(_)) => Json(json!({"enabled": false})).into_response(),
                Ok(Output::Missing) => missing(),
                _ => unavailable(),
            }
        }
        _ => unavailable(),
    }
}

#[cfg_attr(target_arch = "wasm32", worker::send)]
async fn issue(State(state): State<AppState>, Path(id): Path<String>) -> Response {
    let Some(id) = parse_id(&id) else {
        return missing();
    };
    let Some(project) = state.reviewer.project() else {
        return unavailable();
    };
    let mut bytes = [0; 32];
    if getrandom::getrandom(&mut bytes).is_err() {
        return unavailable();
    }
    let token = format!("hfi_{}", hex::encode(bytes));
    let digest = hex::encode(Sha256::digest(token.as_bytes()));
    let op = Operation::SetAccess {
        id: id.clone(),
        digest: Some(digest),
    };
    match state.insights.execute(project, op).await {
        Ok(Output::Access { .. }) => (
            StatusCode::CREATED,
            Json(json!({
                "token": token, "endpoint": format!("/api/insights/{id}/results")
            })),
        )
            .into_response(),
        Ok(Output::Missing) => missing(),
        _ => unavailable(),
    }
}

#[cfg_attr(target_arch = "wasm32", worker::send)]
async fn revoke(State(state): State<AppState>, Path(id): Path<String>) -> Response {
    let Some(id) = parse_id(&id) else {
        return missing();
    };
    let Some(project) = state.reviewer.project() else {
        return unavailable();
    };
    match state
        .insights
        .execute(project, Operation::SetAccess { id, digest: None })
        .await
    {
        Ok(Output::Access { .. }) => Json(json!({"enabled": false})).into_response(),
        Ok(Output::Missing) => missing(),
        _ => unavailable(),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Dates {
    pub(super) date_from: Option<String>,
    pub(super) date_to: Option<String>,
}

fn instant(value: &str) -> Result<DateTime<Utc>, &'static str> {
    if let Ok(date) = NaiveDate::parse_from_str(value, "%Y-%m-%d") {
        return Ok(date.and_hms_opt(0, 0, 0).unwrap().and_utc());
    }
    DateTime::parse_from_rfc3339(value)
        .map(|date| date.to_utc())
        .map_err(|_| "Use YYYY-MM-DD or RFC 3339 dates.")
}

// Match the UTC hour, day, Monday-based week and calendar month in series_points.
fn bucket_number(time: DateTime<Utc>, grain: &str) -> i64 {
    let day = i64::from(time.num_days_from_ce());
    match grain.trim() {
        "hour" => time.timestamp().div_euclid(3600),
        "week" => (day - 1).div_euclid(7),
        "month" => i64::from(time.year()) * 12 + i64::from(time.month0()),
        _ => day,
    }
}

pub(super) fn chart_query(
    saved: &std::collections::BTreeMap<String, String>,
    project: &str,
    dates: Dates,
) -> Result<ProductAnalyticsQuery, &'static str> {
    let query = serde_urlencoded::to_string(saved).map_err(|_| "Invalid insight query.")?;
    let mut query: ProductAnalyticsQuery =
        serde_urlencoded::from_str(&query).map_err(|_| "Invalid insight query.")?;
    let preset = saved
        .get("date_preset")
        .map(String::as_str)
        .or_else(|| (query.date_from.is_none() && query.date_to.is_none()).then_some("30d"));
    if let Some(preset) = preset {
        let now = Utc::now();
        let from = match preset {
            "max" => None,
            "today" => Some(now.date_naive().and_hms_opt(0, 0, 0).unwrap().and_utc()),
            "24h" => Some(now - Duration::days(1)),
            "72h" => Some(now - Duration::days(3)),
            "7d" => Some(now - Duration::days(7)),
            "14d" => Some(now - Duration::days(14)),
            "30d" => Some(now - Duration::days(30)),
            "quarter" => Some(now - Duration::days(90)),
            "year" => now.checked_sub_months(Months::new(12)),
            "2y" => now.checked_sub_months(Months::new(24)),
            "5y" => now.checked_sub_months(Months::new(60)),
            value if value.starts_with("utc_days_") => {
                let days: i64 = value["utc_days_".len()..]
                    .parse()
                    .ok()
                    .filter(|days| (0..=366).contains(days))
                    .ok_or("Unsupported saved calendar range.")?;
                Some(
                    now.date_naive().and_hms_opt(0, 0, 0).unwrap().and_utc() - Duration::days(days),
                )
            }
            _ => return Err("Unsupported saved date preset."),
        };
        query.date_from = from.map(|date| date.to_rfc3339());
        let end = if preset.starts_with("utc_days_") {
            now.date_naive()
                .succ_opt()
                .unwrap()
                .and_hms_opt(0, 0, 0)
                .unwrap()
                .and_utc()
        } else {
            now
        };
        query.date_to = from.map(|_| end.to_rfc3339());
    }
    let from = dates
        .date_from
        .or(query.date_from)
        .as_deref()
        .map(instant)
        .transpose()?;
    let to = dates
        .date_to
        .or(query.date_to)
        .as_deref()
        .map(instant)
        .transpose()?;
    if let (Some(start), Some(end)) = (from, to) {
        if start >= end {
            return Err("date_from must be before date_to.");
        }
        const MAX_BUCKETS: i64 = 100_000;
        let grain = query.granularity.as_deref().unwrap_or("day");
        let last_included = end - Duration::nanoseconds(1);
        if bucket_number(last_included, grain) - bucket_number(start, grain) >= MAX_BUCKETS {
            return Err("The date range exceeds 100,000 buckets at the saved granularity.");
        }
    }
    query.date_from = from.map(|date| date.to_rfc3339());
    query.date_to = to.map(|date| date.to_rfc3339());
    query.panel = Some("saved_result".into());
    query.api_key = Some(project.to_owned());
    Ok(query)
}

#[cfg_attr(target_arch = "wasm32", worker::send)]
async fn results_handler(
    State(state): State<AppState>,
    id: Option<Path<String>>,
    headers: HeaderMap,
    RawQuery(raw_query): RawQuery,
) -> Response {
    let mut response = run(state, id, headers, raw_query.as_deref()).await;
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("private, no-store"),
    );
    response
}

async fn run(
    state: AppState,
    id: Option<Path<String>>,
    headers: HeaderMap,
    raw_query: Option<&str>,
) -> Response {
    let unauthorized = || {
        error(
            StatusCode::UNAUTHORIZED,
            "A valid insight bearer token is required.",
        )
    };
    let Some(token) = headers
        .get(header::AUTHORIZATION)
        .and_then(|h| h.to_str().ok())
        .and_then(|v| v.split_once(' '))
        .filter(|(scheme, token)| scheme.eq_ignore_ascii_case("Bearer") && token.len() == 68)
        .map(|(_, token)| token)
    else {
        return unauthorized();
    };
    let Some(id) = id.and_then(|Path(value)| parse_id(&value)) else {
        return unauthorized();
    };
    let Some(project) = state.reviewer.project() else {
        return unauthorized();
    };
    let expected = match state
        .insights
        .execute(project, Operation::ReadAccess(id.clone()))
        .await
    {
        Ok(Output::Access {
            digest: Some(digest),
        }) => digest,
        Ok(_) => return unauthorized(),
        Err(_) => return unavailable(),
    };
    let supplied = hex::encode(Sha256::digest(token.as_bytes()));
    if !bool::from(expected.as_bytes().ct_eq(supplied.as_bytes())) {
        return unauthorized();
    }
    let dates: Dates = match serde_urlencoded::from_str(raw_query.unwrap_or_default()) {
        Ok(dates) => dates,
        Err(_) => return error(
            StatusCode::BAD_REQUEST,
            "Supply date_from and date_to at most once each. Only date overrides are supported.",
        ),
    };
    let record = match state.insights.execute(project, Operation::Open(id)).await {
        Ok(Output::One(record)) => record,
        _ => return unavailable(),
    };
    if record.query.contains_key("kind") {
        return super::behavioral::saved_result(&state, project, &record, dates).await;
    }
    let query = match chart_query(&record.query, project, dates) {
        Ok(query) => query,
        Err(message) => return error(StatusCode::BAD_REQUEST, message),
    };
    let period = json!({"date_from": query.date_from, "date_to": query.date_to});
    let Some(client) = state.analytics else {
        return unavailable();
    };
    match client.query(query).await {
        Ok(chart) => {
            let rows: Vec<_> = chart
                .series
                .into_iter()
                .map(|point| {
                    let mut row = json!({"bucket": point.bucket, "value": point.focused_value});
                    if let Some(value) = point.previous_value {
                        row["previous_value"] = json!(value);
                    }
                    row
                })
                .collect();
            Json(
                json!({"id": record.id, "name": record.name, "focus": chart.focus, "period": period,
                    "rows": rows, "breakdowns": chart.breakdowns, "freshness": {
                        "queried_at": Utc::now(), "latest_matching_at": chart.latest_matching_at
                    }
                }),
            )
            .into_response()
        }
        Err(err) => {
            tracing::error!(error = %err, "callable insight query failed");
            error(StatusCode::BAD_GATEWAY, "The insight query failed.")
        }
    }
}

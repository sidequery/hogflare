use std::collections::{HashMap, HashSet};
use std::io::Read;
use std::time::Duration;

use base64::{engine::general_purpose::STANDARD as BASE64_STANDARD, Engine};
use chrono::{DateTime, Utc};
use flate2::{
    read::{GzDecoder, GzEncoder},
    Compression,
};
use http::StatusCode;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use thiserror::Error;
use url::Url;

#[cfg(not(target_arch = "wasm32"))]
use reqwest::Client;

#[cfg(target_arch = "wasm32")]
use futures_util::StreamExt;

#[cfg(target_arch = "wasm32")]
use worker::{
    wasm_bindgen::JsValue, wasm_bindgen_futures::spawn_local, AbortController, Delay, Fetch,
    Headers, Method, Request, RequestInit,
};

const DEFAULT_REPLAY_TABLE: &str = "default.hogflare_events";
const DEFAULT_REPLAY_QUERY_LIMIT: usize = 5_000;
const REPLAY_SQL_TIMEOUT: Duration = Duration::from_secs(20);
const SNAPSHOT_EVENT: &str = "$snapshot";
const SNAPSHOT_ITEMS_EVENT: &str = "$snapshot_items";
const MAX_WAREHOUSE_PAGES: usize = 16;
const MAX_WAREHOUSE_BYTES: usize = 8 * 1024 * 1024;
const MAX_FUNNEL_SESSIONS: usize = 100;
const MAX_FUNNEL_OCCURRENCES: usize = 4_000;

#[derive(Debug, Clone)]
pub struct ReplayConfig {
    pub account_id: String,
    pub bucket_name: String,
    pub auth_token: String,
    pub events_table: String,
    pub query_limit: usize,
    pub endpoint: Url,
}

impl ReplayConfig {
    pub fn new(
        account_id: String,
        bucket_name: String,
        auth_token: String,
        events_table: Option<String>,
        query_limit: Option<usize>,
        endpoint: Option<Url>,
    ) -> Result<Self, ReplayConfigError> {
        let events_table = events_table.unwrap_or_else(|| DEFAULT_REPLAY_TABLE.to_string());
        validate_sql_identifier(&events_table)?;

        let endpoint = match endpoint {
            Some(endpoint) => endpoint,
            None => Url::parse(&format!(
                "https://api.sql.cloudflarestorage.com/api/v1/accounts/{}/r2-sql/query/{}",
                account_id, bucket_name
            ))
            .map_err(|err| ReplayConfigError::InvalidEndpoint {
                value: "<generated-r2-sql-endpoint>".to_string(),
                message: err.to_string(),
            })?,
        };

        Ok(Self {
            account_id,
            bucket_name,
            auth_token,
            events_table,
            query_limit: query_limit.unwrap_or(DEFAULT_REPLAY_QUERY_LIMIT),
            endpoint,
        })
    }
}

#[derive(Debug, Error)]
pub enum ReplayConfigError {
    #[error("invalid replay events table `{value}`")]
    InvalidEventsTable { value: String },
    #[error("invalid replay endpoint `{value}`: {message}")]
    InvalidEndpoint { value: String, message: String },
    #[error("invalid replay query limit `{value}`: {message}")]
    InvalidQueryLimit { value: String, message: String },
}

#[derive(Clone)]
pub struct ReplayClient {
    config: ReplayConfig,
    #[cfg(not(target_arch = "wasm32"))]
    client: Client,
}

impl ReplayClient {
    pub fn new(config: ReplayConfig) -> Result<Self, ReplayError> {
        #[cfg(not(target_arch = "wasm32"))]
        let client = Client::builder()
            .timeout(REPLAY_SQL_TIMEOUT)
            .build()
            .map_err(ReplayError::ClientBuild)?;

        Ok(Self {
            config,
            #[cfg(not(target_arch = "wasm32"))]
            client,
        })
    }

    pub async fn list_sessions(
        &self,
        query: ReplaySessionsQuery,
    ) -> Result<ReplaySessionsResponse, ReplayError> {
        let rows = self.query_snapshot_rows(&query).await?;
        let mut response = build_sessions_response(rows, usize::MAX);
        response.scan_limited = response.sessions.len() > query.limit_or_default();
        apply_session_summary_filters(&mut response.sessions, &query);

        response.sessions.truncate(query.limit_or_default());
        Ok(response)
    }

    pub async fn get_session(
        &self,
        session_id: &str,
        query: ReplaySessionEventsQuery,
    ) -> Result<ReplaySessionEventsResponse, ReplayError> {
        let rows = self
            .query_snapshot_rows(&ReplaySessionsQuery {
                api_key: query.api_key.clone(),
                session_id: Some(session_id.to_string()),
                limit: query.limit,
                ..Default::default()
            })
            .await?;
        if let Some(first) = rows.first() {
            if rows.iter().any(|row| row.api_key != first.api_key) {
                return Err(ReplayError::ProjectRequired);
            }
        }
        // A recording can span a distinct ID change during identification. Once the
        // session matches, retrieve all of its chunks and occurrences in the project.
        if let Some(actor) = query.distinct_id.as_deref().filter(|id| !id.is_empty()) {
            if !rows.iter().any(|row| row.distinct_id == actor) {
                return Err(ReplayError::SessionNotFound(session_id.to_string()));
            }
        }
        let mut response = build_session_events_response(session_id, rows, query.at_ms)?;
        let event_query = ReplayEventsQuery {
            api_key: response.session.api_key.clone(),
            session_id: Some(session_id.to_string()),
            ..Default::default()
        };
        let events = self.read_event_rows(&event_query, true).await?;
        let duration = response.session.duration_ms;
        let offset = |time: DateTime<Utc>| {
            response
                .replay_start_ms
                .map(|start| {
                    time.timestamp_millis()
                        .saturating_sub(start)
                        .clamp(0, duration)
                })
                .unwrap_or(0)
        };
        response.replay_anchor_ms = Some(match query.event_at {
            Some(time) => offset(time),
            None => query.at_ms.unwrap_or(0).clamp(0, duration),
        });
        response.product_events = events
            .into_iter()
            .filter(|row| row.api_key == response.session.api_key)
            .map(|row| {
                let mut event = ReplayEventSummary::from(row);
                event.replay_anchor_ms = offset(event.occurred_at);
                event
            })
            .collect();
        response.product_events.sort_by(|a, b| {
            a.occurred_at
                .cmp(&b.occurred_at)
                .then_with(|| a.uuid.cmp(&b.uuid))
        });
        Ok(response)
    }

    pub async fn search_events(
        &self,
        query: ReplayEventsQuery,
    ) -> Result<ReplayEventsResponse, ReplayError> {
        let rows = self.query_event_rows(&query).await?;
        Ok(build_events_response(rows, query.limit_or_default()))
    }

    pub async fn event_catalog(
        &self,
        query: ReplayCatalogQuery,
    ) -> Result<ReplayCatalogResponse, ReplayError> {
        let mut filters = vec![format!(
            "event not in ('{SNAPSHOT_EVENT}', '{SNAPSHOT_ITEMS_EVENT}')"
        )];
        push_text_filter(&mut filters, "api_key", query.api_key.as_deref());
        if let Some(search) = query.search.as_deref().filter(|search| !search.is_empty()) {
            filters.push(format!(
                "contains(lower(event), lower({}))",
                sql_string_literal(search)
            ));
        }
        let limit = query.limit.unwrap_or(50).clamp(1, 500);
        let sql = format!("select event as name, count(*) as occurrences from {} where {} group by event order by occurrences desc, event asc limit {limit}", self.config.events_table, filters.join(" and "));
        let (payload, _) = self.query_sql(&sql).await?;
        let rows = rows_from_r2_sql_response(payload)?;
        let events = rows
            .into_iter()
            .map(|row| {
                let name = row["name"]
                    .as_str()
                    .ok_or_else(|| ReplayError::InvalidRow("missing event name in catalog".into()))?
                    .to_string();
                let count = warehouse_count(&row["occurrences"])?;
                Ok(CatalogEvent { name, count })
            })
            .collect::<Result<_, ReplayError>>()?;
        Ok(ReplayCatalogResponse { events })
    }

    pub async fn search_funnel(
        &self,
        query: ReplayFunnelQuery,
    ) -> Result<ReplayFunnelResponse, ReplayError> {
        let steps = query.steps_vec();
        let Some(first_step) = steps.first() else {
            return Ok(build_funnel_response(Vec::new(), steps, 0));
        };
        let offset = query.session_offset.unwrap_or(0);
        let as_of = query.session_as_of.unwrap_or_else(Utc::now);
        let session_expr = json_string_at_paths("product.properties", SESSION_PATHS);
        let mut scan = event_query(&self.config.events_table, &query.to_events_query());
        let names = steps
            .iter()
            .map(|step| sql_string_literal(step))
            .collect::<Vec<_>>()
            .join(", ");
        scan.filters.push(format!("event in ({names})"));
        scan.filters.push(format!(
            "created_at <= {}",
            sql_string_literal(&as_of.to_rfc3339())
        ));
        scan.filters.push(format!("{session_expr} is not null"));
        let candidates_sql = format!(
            "select api_key, {session_expr} as session_key, count(*) as occurrences \
             from {} as product where {} group by api_key, {session_expr} \
             having sum(case when event = {} then 1 else 0 end) > 0 \
             order by max({OCCURRENCE}) desc, api_key, session_key limit {} offset {offset}",
            self.config.events_table,
            scan.filters.join(" and "),
            sql_string_literal(first_step),
            MAX_FUNNEL_SESSIONS + 1
        );
        let (payload, _) = self.query_sql(&candidates_sql).await?;
        let candidates = rows_from_r2_sql_response(payload)?;
        let mut projects: std::collections::BTreeMap<Option<String>, Vec<String>> =
            Default::default();
        let page_size = self.config.query_limit.clamp(1, 500);
        let occurrence_budget = MAX_FUNNEL_OCCURRENCES.min(page_size * (MAX_WAREHOUSE_PAGES - 1));
        let mut examined = 0;
        let mut occurrences = 0u64;
        for candidate in candidates.iter().take(MAX_FUNNEL_SESSIONS) {
            let count = warehouse_count(&candidate["occurrences"])?;
            if occurrences.saturating_add(count) > occurrence_budget as u64 {
                if examined == 0 {
                    return Err(ReplayError::QueryTooLarge(
                        "a single funnel session exceeds the occurrence budget",
                    ));
                }
                break;
            }
            let key = candidate["session_key"]
                .as_str()
                .ok_or_else(|| ReplayError::InvalidRow("missing funnel session key".into()))?;
            let project = candidate["api_key"].as_str().map(str::to_owned);
            projects
                .entry(project)
                .or_default()
                .push(sql_string_literal(key));
            examined += 1;
            occurrences += count;
        }
        let next_offset = (examined < candidates.len()).then_some(offset.saturating_add(examined));
        let mut rows = Vec::new();
        if !projects.is_empty() {
            let scopes = projects
                .into_iter()
                .map(|(project, keys)| {
                    let project = project
                        .map(|p| format!("api_key = {}", sql_string_literal(&p)))
                        .unwrap_or_else(|| "api_key is null".into());
                    format!("({project} and {session_expr} in ({}))", keys.join(", "))
                })
                .collect::<Vec<_>>();
            scan.filters.push(format!("({})", scopes.join(" or ")));
            // Funnel classification only needs each matching occurrence and
            // its URL. Keep large arbitrary property payloads in storage.
            scan.select_from = event_projection(&self.config.events_table, true);
            rows = self
                .read_pages(&scan, page_size, true)
                .await?
                .into_iter()
                .map(ReplayEventRow::try_from)
                .collect::<Result<Vec<_>, _>>()?;
            if rows.len() > occurrence_budget {
                return Err(ReplayError::QueryTooLarge(
                    "the funnel grew past the occurrence budget during the read",
                ));
            }
        }
        let mut response = build_funnel_response(rows, steps, usize::MAX);
        response.population = FunnelPopulation {
            examined_sessions: response.sessions.len(),
            complete: offset == 0 && next_offset.is_none(),
            next_offset,
            as_of: Some(as_of),
        };
        response.sessions.retain(|session| {
            if query
                .status
                .as_ref()
                .is_some_and(|status| status != &session.status)
            {
                return false;
            }
            query.step.is_none_or(|step| {
                step > 0
                    && match query.cohort.as_deref() {
                        Some("reached") => step <= session.completed_steps,
                        Some("dropped") => {
                            session.completed_steps < session.step_count
                                && step == session.completed_steps + 1
                        }
                        _ if session.status == "converted" => step <= session.completed_steps,
                        _ => step == session.completed_steps + 1,
                    }
            })
        });
        response.sessions.truncate(query.limit_or_default());
        Ok(response)
    }

    pub async fn search_friction(
        &self,
        query: ReplayFrictionQuery,
    ) -> Result<ReplayFrictionResponse, ReplayError> {
        let sessions_query = query.to_sessions_query();
        let mut rows = self.query_snapshot_rows(&sessions_query).await?;
        retain_snapshot_rows_for_session(&mut rows, sessions_query.session_id.as_deref());

        let mut session_response = build_sessions_response(rows.clone(), self.config.query_limit);
        apply_session_summary_filters(&mut session_response.sessions, &sessions_query);
        let allowed_sessions = session_response
            .sessions
            .into_iter()
            .map(|session| session.session_id)
            .collect::<HashSet<_>>();
        rows.retain(|row| allowed_sessions.contains(&session_id_for_row(row)));

        Ok(build_friction_response(
            rows,
            query.signal.as_deref(),
            query.limit_or_default(),
        ))
    }

    pub async fn person_journey(
        &self,
        query: ReplayPersonQuery,
    ) -> Result<ReplayPersonJourneyResponse, ReplayError> {
        let sessions_query = query.to_sessions_query();
        let events_query = query.to_events_query();
        let mut snapshot_rows = self.query_snapshot_rows(&sessions_query).await?;
        retain_snapshot_rows_for_session(&mut snapshot_rows, sessions_query.session_id.as_deref());

        let mut sessions = build_sessions_response(snapshot_rows, self.config.query_limit).sessions;
        apply_session_summary_filters(&mut sessions, &sessions_query);
        sessions.truncate(query.limit_or_default());

        let events = build_events_response(
            self.query_event_rows(&events_query).await?,
            query.limit_or_default(),
        )
        .events;

        Ok(build_person_journey_response(
            query.distinct_id.clone().filter(|value| !value.is_empty()),
            sessions,
            events,
            query.limit_or_default(),
        ))
    }

    async fn query_snapshot_rows(
        &self,
        query: &ReplaySessionsQuery,
    ) -> Result<Vec<ReplaySnapshotRow>, ReplayError> {
        let exact = query.session_id.as_deref().is_some_and(|id| !id.is_empty());
        let sql = if exact {
            snapshot_query(&self.config.events_table, query)
        } else {
            recent_sessions_query(&self.config.events_table, query)
        };
        let rows = self
            .read_pages(&sql, query.limit_or_default(), true)
            .await?;
        let mut rows = rows
            .into_iter()
            .map(ReplaySnapshotRow::try_from)
            .collect::<Result<Vec<_>, _>>()?;

        rows.retain(|row| {
            row.event
                .as_deref()
                .map(is_replay_snapshot_event)
                .unwrap_or(true)
        });
        if let Some(api_key) = query.api_key.as_ref().filter(|value| !value.is_empty()) {
            rows.retain(|row| row.api_key.as_deref() == Some(api_key.as_str()));
        }
        if let Some(distinct_id) = query.distinct_id.as_ref().filter(|value| !value.is_empty()) {
            let actor_sessions: HashSet<_> = rows
                .iter()
                .filter(|row| row.distinct_id == *distinct_id)
                .map(|row| (row.api_key.clone(), session_id_for_row(row)))
                .collect();
            rows.retain(|row| {
                actor_sessions.contains(&(row.api_key.clone(), session_id_for_row(row)))
            });
        }
        retain_snapshot_rows_for_session(&mut rows, query.session_id.as_deref());

        Ok(rows)
    }

    async fn query_event_rows(
        &self,
        query: &ReplayEventsQuery,
    ) -> Result<Vec<ReplayEventRow>, ReplayError> {
        self.read_event_rows(query, false).await
    }

    async fn read_event_rows(
        &self,
        query: &ReplayEventsQuery,
        all_pages: bool,
    ) -> Result<Vec<ReplayEventRow>, ReplayError> {
        let sql = event_query(&self.config.events_table, query);
        let rows = self
            .read_pages(&sql, query.limit_or_default(), all_pages)
            .await?;
        let mut rows = rows
            .into_iter()
            .map(ReplayEventRow::try_from)
            .collect::<Result<Vec<_>, _>>()?;

        rows.retain(|row| !is_replay_snapshot_event(&row.event));
        if let Some(event_name) = query.event_name.as_ref().filter(|value| !value.is_empty()) {
            rows.retain(|row| row.event == *event_name);
        }
        if let Some(api_key) = query.api_key.as_ref().filter(|value| !value.is_empty()) {
            rows.retain(|row| row.api_key.as_deref() == Some(api_key.as_str()));
        }
        if let Some(distinct_id) = query.distinct_id.as_ref().filter(|value| !value.is_empty()) {
            rows.retain(|row| row.distinct_id == *distinct_id);
        }
        if let Some(session_id) = query.session_id.as_ref().filter(|value| !value.is_empty()) {
            rows.retain(|row| {
                session_id_from_value(&row.properties).as_deref() == Some(session_id)
            });
        }
        if let Some(url) = query.url.as_ref().filter(|value| !value.is_empty()) {
            rows.retain(|row| {
                event_url_from_properties(&row.properties)
                    .map(|candidate| contains_case_insensitive(&candidate, url))
                    .unwrap_or(false)
            });
        }

        Ok(rows)
    }

    async fn read_pages(
        &self,
        query: &RowQuery,
        limit: usize,
        all_pages: bool,
    ) -> Result<Vec<Value>, ReplayError> {
        let page_size = limit.min(self.config.query_limit).max(1);
        let mut rows = Vec::new();
        let mut cursor = None;
        let mut bytes = 0;
        for _ in 0..MAX_WAREHOUSE_PAGES {
            let sql = query.page(page_size, cursor.as_ref());
            let (payload, page_bytes) = self.query_sql(&sql).await?;
            bytes += page_bytes;
            if bytes > MAX_WAREHOUSE_BYTES {
                return Err(ReplayError::QueryTooLarge(
                    "the complete result exceeds the 8 MiB read budget",
                ));
            }
            let page = rows_from_r2_sql_response(payload)?;
            if !all_pages || page.len() < page_size {
                rows.extend(page);
                return Ok(rows);
            }
            let last = page
                .last()
                .and_then(Value::as_object)
                .ok_or(ReplayError::MissingRows)?;
            let time = string_field(last, query.time_field)
                .or_else(|| string_field(last, "created_at"))
                .ok_or_else(|| ReplayError::InvalidRow("missing pagination timestamp".into()))?;
            let uuid = string_field(last, "uuid")
                .ok_or_else(|| ReplayError::InvalidRow("missing pagination uuid".into()))?;
            let next = (parse_datetime(&time)?, uuid);
            if cursor.as_ref().is_some_and(|current| &next >= current) {
                return Err(ReplayError::InvalidRow(
                    "warehouse pagination did not advance".into(),
                ));
            }
            cursor = Some(next);
            rows.extend(page);
        }
        Err(ReplayError::QueryTooLarge(
            "the complete result exceeds the warehouse page budget",
        ))
    }

    async fn query_sql(&self, sql: &str) -> Result<(Value, usize), ReplayError> {
        #[cfg(not(target_arch = "wasm32"))]
        {
            let mut response = self
                .client
                .post(self.config.endpoint.clone())
                .bearer_auth(&self.config.auth_token)
                .json(&json!({ "query": sql }))
                .send()
                .await
                .map_err(ReplayError::Transport)?;

            let status = StatusCode::from_u16(response.status().as_u16())
                .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
            let mut body = Vec::new();
            while let Some(chunk) = response.chunk().await.map_err(ReplayError::Transport)? {
                extend_warehouse_body(&mut body, &chunk)?;
            }
            parse_warehouse_body(status, body)
        }

        #[cfg(target_arch = "wasm32")]
        {
            let headers = Headers::new();
            headers
                .set("content-type", "application/json")
                .map_err(ReplayError::RequestBuild)?;
            headers
                .set(
                    "authorization",
                    &format!("Bearer {}", self.config.auth_token),
                )
                .map_err(ReplayError::RequestBuild)?;

            let body =
                serde_json::to_string(&json!({ "query": sql })).map_err(ReplayError::Serialize)?;
            let mut init = RequestInit::new();
            init.with_method(Method::Post);
            init.with_headers(headers);
            init.with_body(Some(JsValue::from_str(&body)));

            let request = Request::new_with_init(self.config.endpoint.as_str(), &init)
                .map_err(ReplayError::RequestBuild)?;
            let controller = AbortController::default();
            let signal = controller.signal();
            spawn_local(async move {
                Delay::from(REPLAY_SQL_TIMEOUT).await;
                controller.abort();
            });

            let mut response = Fetch::Request(request)
                .send_with_signal(&signal)
                .await
                .map_err(ReplayError::Transport)?;

            let status = StatusCode::from_u16(response.status_code())
                .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
            let mut body = Vec::new();
            let mut stream = response.stream().map_err(ReplayError::Transport)?;
            while let Some(chunk) = stream.next().await {
                extend_warehouse_body(&mut body, &chunk.map_err(ReplayError::Transport)?)?;
            }
            parse_warehouse_body(status, body)
        }
    }
}

fn extend_warehouse_body(body: &mut Vec<u8>, chunk: &[u8]) -> Result<(), ReplayError> {
    if body.len().saturating_add(chunk.len()) > MAX_WAREHOUSE_BYTES {
        return Err(ReplayError::QueryTooLarge(
            "a warehouse page exceeds the 8 MiB read budget",
        ));
    }
    body.extend_from_slice(chunk);
    Ok(())
}

fn parse_warehouse_body(status: StatusCode, body: Vec<u8>) -> Result<(Value, usize), ReplayError> {
    if !status.is_success() {
        return Err(ReplayError::UnexpectedResponse {
            status,
            body: String::from_utf8_lossy(&body).into_owned(),
        });
    }
    Ok((
        serde_json::from_slice(&body).map_err(ReplayError::InvalidResponse)?,
        body.len(),
    ))
}

#[derive(Debug, Error)]
pub enum ReplayError {
    #[error("session replay is not configured")]
    NotConfigured,
    #[error("failed to create replay HTTP client: {0}")]
    #[cfg(not(target_arch = "wasm32"))]
    ClientBuild(#[source] reqwest::Error),
    #[error("failed to query replay rows: {0}")]
    #[cfg(not(target_arch = "wasm32"))]
    Transport(#[source] reqwest::Error),
    #[error("failed to query replay rows: {0}")]
    #[cfg(target_arch = "wasm32")]
    Transport(#[source] worker::Error),
    #[error("failed to build replay request: {0}")]
    #[cfg(target_arch = "wasm32")]
    RequestBuild(#[source] worker::Error),
    #[error("failed to serialize replay request: {0}")]
    #[cfg(target_arch = "wasm32")]
    Serialize(#[source] serde_json::Error),
    #[error("replay query responded with {status}: {body}")]
    UnexpectedResponse { status: StatusCode, body: String },
    #[error("invalid replay query response: {0}")]
    InvalidResponse(#[source] serde_json::Error),
    #[error("replay query response did not include rows")]
    MissingRows,
    #[error("invalid replay row: {0}")]
    InvalidRow(String),
    #[error("session `{0}` was not found")]
    SessionNotFound(String),
    #[error("this session ID exists in multiple projects; select a project")]
    ProjectRequired,
    #[error("{0}. No partial result was returned; narrow the selection, or query this data in the warehouse.")]
    QueryTooLarge(&'static str),
}

#[derive(Debug, Default, Deserialize)]
pub struct ReplaySessionsQuery {
    #[serde(default)]
    pub api_key: Option<String>,
    #[serde(default)]
    pub distinct_id: Option<String>,
    #[serde(default)]
    pub session_id: Option<String>,
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub event_name: Option<String>,
    #[serde(default)]
    pub date_from: Option<String>,
    #[serde(default)]
    pub date_to: Option<String>,
    #[serde(default)]
    pub min_duration_secs: Option<i64>,
    #[serde(default)]
    pub max_duration_secs: Option<i64>,
    #[serde(default)]
    pub min_events: Option<usize>,
    #[serde(default)]
    pub max_events: Option<usize>,
    #[serde(default)]
    pub limit: Option<usize>,
}

impl ReplaySessionsQuery {
    fn limit_or_default(&self) -> usize {
        self.limit
            .unwrap_or(250)
            .clamp(1, DEFAULT_REPLAY_QUERY_LIMIT)
    }
}

#[derive(Debug, Deserialize)]
pub struct ReplaySessionEventsQuery {
    #[serde(default)]
    pub api_key: Option<String>,
    #[serde(default)]
    pub distinct_id: Option<String>,
    #[serde(default)]
    pub at_ms: Option<i64>,
    pub event_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub limit: Option<usize>,
}

#[derive(Debug, Default, Deserialize)]
pub struct ReplayEventsQuery {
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
}

impl ReplayEventsQuery {
    fn limit_or_default(&self) -> usize {
        self.limit
            .unwrap_or(100)
            .clamp(1, DEFAULT_REPLAY_QUERY_LIMIT)
    }
}

#[derive(Debug, Deserialize)]
pub struct ReplayFunnelQuery {
    #[serde(default)]
    pub api_key: Option<String>,
    #[serde(default)]
    pub distinct_id: Option<String>,
    #[serde(default)]
    pub session_id: Option<String>,
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub steps: Option<String>,
    pub status: Option<String>,
    pub cohort: Option<String>,
    pub session_offset: Option<usize>,
    pub session_as_of: Option<DateTime<Utc>>,
    pub step: Option<usize>,
    #[serde(default)]
    pub date_from: Option<String>,
    #[serde(default)]
    pub date_to: Option<String>,
    #[serde(default)]
    pub limit: Option<usize>,
}

impl ReplayFunnelQuery {
    fn limit_or_default(&self) -> usize {
        self.limit
            .unwrap_or(100)
            .clamp(1, DEFAULT_REPLAY_QUERY_LIMIT)
    }

    fn steps_vec(&self) -> Vec<String> {
        split_steps(self.steps.as_deref())
    }

    fn to_events_query(&self) -> ReplayEventsQuery {
        ReplayEventsQuery {
            api_key: self.api_key.clone(),
            distinct_id: self.distinct_id.clone(),
            session_id: self.session_id.clone(),
            event_name: None,
            url: self.url.clone(),
            date_from: self.date_from.clone(),
            date_to: self.date_to.clone(),
            limit: Some(self.limit_or_default()),
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct ReplayFrictionQuery {
    #[serde(default)]
    pub api_key: Option<String>,
    #[serde(default)]
    pub distinct_id: Option<String>,
    #[serde(default)]
    pub session_id: Option<String>,
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub signal: Option<String>,
    #[serde(default)]
    pub date_from: Option<String>,
    #[serde(default)]
    pub date_to: Option<String>,
    #[serde(default)]
    pub min_duration_secs: Option<i64>,
    #[serde(default)]
    pub max_duration_secs: Option<i64>,
    #[serde(default)]
    pub min_events: Option<usize>,
    #[serde(default)]
    pub max_events: Option<usize>,
    #[serde(default)]
    pub limit: Option<usize>,
}

impl ReplayFrictionQuery {
    fn limit_or_default(&self) -> usize {
        self.limit
            .unwrap_or(100)
            .clamp(1, DEFAULT_REPLAY_QUERY_LIMIT)
    }

    fn to_sessions_query(&self) -> ReplaySessionsQuery {
        ReplaySessionsQuery {
            api_key: self.api_key.clone(),
            distinct_id: self.distinct_id.clone(),
            session_id: self.session_id.clone(),
            url: self.url.clone(),
            event_name: None,
            date_from: self.date_from.clone(),
            date_to: self.date_to.clone(),
            min_duration_secs: self.min_duration_secs,
            max_duration_secs: self.max_duration_secs,
            min_events: self.min_events,
            max_events: self.max_events,
            limit: Some(self.limit_or_default()),
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct ReplayPersonQuery {
    #[serde(default)]
    pub api_key: Option<String>,
    #[serde(default)]
    pub distinct_id: Option<String>,
    #[serde(default)]
    pub session_id: Option<String>,
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub event_name: Option<String>,
    #[serde(default)]
    pub date_from: Option<String>,
    #[serde(default)]
    pub date_to: Option<String>,
    #[serde(default)]
    pub limit: Option<usize>,
}

impl ReplayPersonQuery {
    fn limit_or_default(&self) -> usize {
        self.limit
            .unwrap_or(100)
            .clamp(1, DEFAULT_REPLAY_QUERY_LIMIT)
    }

    fn to_sessions_query(&self) -> ReplaySessionsQuery {
        ReplaySessionsQuery {
            api_key: self.api_key.clone(),
            distinct_id: self.distinct_id.clone(),
            session_id: self.session_id.clone(),
            url: self.url.clone(),
            event_name: self.event_name.clone(),
            date_from: self.date_from.clone(),
            date_to: self.date_to.clone(),
            min_duration_secs: None,
            max_duration_secs: None,
            min_events: None,
            max_events: None,
            limit: Some(self.limit_or_default()),
        }
    }

    fn to_events_query(&self) -> ReplayEventsQuery {
        ReplayEventsQuery {
            api_key: self.api_key.clone(),
            distinct_id: self.distinct_id.clone(),
            session_id: self.session_id.clone(),
            event_name: self.event_name.clone(),
            url: self.url.clone(),
            date_from: self.date_from.clone(),
            date_to: self.date_to.clone(),
            limit: Some(self.limit_or_default()),
        }
    }
}

#[derive(Debug, Serialize, Clone, PartialEq)]
pub struct ReplaySessionSummary {
    pub session_id: String,
    pub distinct_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub api_key: Option<String>,
    pub first_seen: DateTime<Utc>,
    pub last_seen: DateTime<Utc>,
    pub duration_ms: i64,
    pub replay_start_ms: Option<i64>,
    pub chunk_count: usize,
    pub event_count: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub first_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_url: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct ReplaySessionsResponse {
    pub sessions: Vec<ReplaySessionSummary>,
    pub scan_limited: bool,
}

#[derive(Debug, Serialize)]
pub struct ReplaySessionEventsResponse {
    pub session: ReplaySessionSummary,
    pub events: Vec<Value>,
    pub activity: Vec<ReplayActivityItem>,
    pub product_events: Vec<ReplayEventSummary>,
    pub availability: &'static str,
    pub chunks: Vec<ReplayChunkSummary>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub replay_start_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub replay_end_ms: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub replay_anchor_ms: Option<i64>,
}

#[derive(Debug, Serialize, Clone, PartialEq)]
pub struct ReplayChunkSummary {
    pub uuid: String,
    pub created_at: DateTime<Utc>,
    pub event_count: usize,
    pub source_shape: String,
}

#[derive(Debug, Serialize, Clone, PartialEq)]
pub struct ReplayActivityItem {
    pub id: String,
    pub timestamp: i64,
    pub offset_ms: i64,
    pub kind: String,
    pub label: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    pub replay_anchor_ms: i64,
}

#[derive(Debug, Serialize)]
pub struct ReplayEventsResponse {
    pub events: Vec<ReplayEventSummary>,
}

#[derive(Debug, Deserialize)]
pub struct ReplayCatalogQuery {
    pub api_key: Option<String>,
    pub search: Option<String>,
    pub limit: Option<usize>,
}

#[derive(Debug, Serialize)]
pub struct CatalogEvent {
    pub name: String,
    pub count: u64,
}

#[derive(Debug, Serialize)]
pub struct ReplayCatalogResponse {
    pub events: Vec<CatalogEvent>,
}

#[derive(Debug, Serialize)]
pub struct ReplayFunnelResponse {
    pub steps: Vec<String>,
    pub step_counts: Vec<FunnelStepCount>,
    pub population: FunnelPopulation,
    pub sessions: Vec<ReplayFunnelSession>,
}

#[derive(Debug, Serialize)]
pub struct FunnelPopulation {
    pub examined_sessions: usize,
    pub complete: bool,
    pub next_offset: Option<usize>,
    pub as_of: Option<DateTime<Utc>>,
}

fn warehouse_count(value: &Value) -> Result<u64, ReplayError> {
    value
        .as_u64()
        .or_else(|| value.as_str()?.parse().ok())
        .ok_or_else(|| ReplayError::InvalidRow("invalid warehouse count".into()))
}

#[derive(Debug, Serialize)]
pub struct FunnelStepCount {
    pub step: usize,
    pub event: String,
    pub reached: usize,
    pub dropped: usize,
}

#[derive(Debug, Serialize, Clone, PartialEq)]
pub struct ReplayFunnelSession {
    pub distinct_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub api_key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    pub recording_available: bool,
    pub status: String,
    pub completed_steps: usize,
    pub step_count: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub current_step: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub drop_off_step: Option<String>,
    pub first_seen: DateTime<Utc>,
    pub last_seen: DateTime<Utc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    pub replay_anchor_ms: i64,
    pub steps: Vec<ReplayFunnelStepEvent>,
}

#[derive(Debug, Serialize, Clone, PartialEq)]
pub struct ReplayFunnelStepEvent {
    pub step_index: usize,
    pub event: String,
    pub created_at: DateTime<Utc>,
    pub occurred_at: DateTime<Utc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct ReplayFrictionResponse {
    pub sessions: Vec<ReplayFrictionSession>,
}

#[derive(Debug, Serialize, Clone, PartialEq)]
pub struct ReplayFrictionSession {
    pub session: ReplaySessionSummary,
    pub score: usize,
    pub signals: Vec<ReplayFrictionSignal>,
}

#[derive(Debug, Serialize, Clone, PartialEq)]
pub struct ReplayFrictionSignal {
    pub kind: String,
    pub label: String,
    pub detail: String,
    pub severity: String,
    pub count: usize,
    pub timestamp: i64,
    pub replay_anchor_ms: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct ReplayPersonJourneyResponse {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub distinct_id: Option<String>,
    pub sessions: Vec<ReplaySessionSummary>,
    pub events: Vec<ReplayEventSummary>,
    pub timeline: Vec<ReplayPersonTimelineItem>,
}

#[derive(Debug, Serialize, Clone, PartialEq)]
pub struct ReplayPersonTimelineItem {
    pub kind: String,
    pub title: String,
    pub timestamp: DateTime<Utc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    pub recording_available: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    pub replay_anchor_ms: i64,
    pub detail: String,
}

#[derive(Debug, Serialize, Clone, PartialEq)]
pub struct ReplayEventSummary {
    pub uuid: String,
    pub event: String,
    pub distinct_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub api_key: Option<String>,
    pub created_at: DateTime<Utc>,
    pub occurred_at: DateTime<Utc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    pub recording_available: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    pub replay_anchor_ms: i64,
    pub properties: Vec<ReplayEventProperty>,
}

#[derive(Debug, Serialize, Clone, PartialEq)]
pub struct ReplayEventProperty {
    pub key: String,
    pub value: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ReplaySnapshotRow {
    pub uuid: String,
    pub event: Option<String>,
    pub distinct_id: String,
    pub created_at: DateTime<Utc>,
    pub api_key: Option<String>,
    pub properties: Value,
}

impl TryFrom<Value> for ReplaySnapshotRow {
    type Error = ReplayError;

    fn try_from(value: Value) -> Result<Self, Self::Error> {
        let object = value
            .as_object()
            .ok_or_else(|| ReplayError::InvalidRow("expected row object".to_string()))?;

        let uuid = string_field(object, "uuid")
            .ok_or_else(|| ReplayError::InvalidRow("missing uuid".to_string()))?;
        let event = string_field(object, "event");
        let distinct_id = string_field(object, "distinct_id")
            .ok_or_else(|| ReplayError::InvalidRow("missing distinct_id".to_string()))?;
        let created_at_raw = string_field(object, "created_at")
            .ok_or_else(|| ReplayError::InvalidRow("missing created_at".to_string()))?;
        let created_at = parse_datetime(&created_at_raw)?;
        let api_key = string_field(object, "api_key");
        let properties = object
            .get("properties")
            .map(parse_jsonish_value)
            .transpose()?
            .unwrap_or(Value::Null);

        Ok(Self {
            uuid,
            event,
            distinct_id,
            created_at,
            api_key,
            properties,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ReplayEventRow {
    pub uuid: String,
    pub event: String,
    pub distinct_id: String,
    pub created_at: DateTime<Utc>,
    pub occurred_at: DateTime<Utc>,
    pub recording_available: bool,
    pub api_key: Option<String>,
    pub properties: Value,
}

impl TryFrom<Value> for ReplayEventRow {
    type Error = ReplayError;

    fn try_from(value: Value) -> Result<Self, Self::Error> {
        let object = value
            .as_object()
            .ok_or_else(|| ReplayError::InvalidRow("expected row object".to_string()))?;

        let uuid = string_field(object, "uuid")
            .ok_or_else(|| ReplayError::InvalidRow("missing uuid".to_string()))?;
        let event = string_field(object, "event")
            .ok_or_else(|| ReplayError::InvalidRow("missing event".to_string()))?;
        let distinct_id = string_field(object, "distinct_id")
            .ok_or_else(|| ReplayError::InvalidRow("missing distinct_id".to_string()))?;
        let created_at_raw = string_field(object, "created_at")
            .ok_or_else(|| ReplayError::InvalidRow("missing created_at".to_string()))?;
        let created_at = parse_datetime(&created_at_raw)?;
        let occurred_at = string_field(object, "occurred_at")
            .or_else(|| string_field(object, "timestamp"))
            .map(|value| parse_datetime(&value))
            .transpose()?
            .unwrap_or(created_at);
        let recording_available = object
            .get("recording_available")
            .and_then(|value| value.as_bool().or_else(|| value.as_u64().map(|n| n != 0)))
            .unwrap_or(false);
        let api_key = string_field(object, "api_key");
        let properties = match object.get("properties") {
            Some(properties) => parse_jsonish_value(properties)?,
            None => {
                json!({"$session_id": object.get("session_key"), "$current_url": object.get("matched_url")})
            }
        };

        Ok(Self {
            uuid,
            event,
            distinct_id,
            created_at,
            occurred_at,
            recording_available,
            api_key,
            properties,
        })
    }
}

#[derive(Debug)]
struct ExtractedReplayEvents {
    events: Vec<Value>,
    source_shape: String,
    expanded_bytes: usize,
}

// The warehouse returns rows in descending time order. A UUID tie-breaker
// keeps page boundaries stable when a whole batch shares one timestamp.
struct RowQuery {
    select_from: String,
    filters: Vec<String>,
    time_expr: &'static str,
    time_field: &'static str,
}

impl RowQuery {
    fn page(&self, limit: usize, before: Option<&(DateTime<Utc>, String)>) -> String {
        let mut filters = self.filters.clone();
        if let Some((time, uuid)) = before {
            let time_literal = sql_string_literal(&time.to_rfc3339());
            let uuid_literal = sql_string_literal(uuid);
            let field = self.time_expr;
            filters.push(format!("({field} < {time_literal} or ({field} = {time_literal} and uuid < {uuid_literal}))"));
        }
        format!(
            "{} where {} order by {} desc, uuid desc limit {limit}",
            self.select_from,
            filters.join(" and "),
            self.time_expr
        )
    }
}

// R2/Basin SQL stores pipeline JSON as a JSON column. Use the documented
// typed JSON accessors so a session predicate also works on pre-index data.
const SESSION_PATHS: &[&str] = &[
    "/session_id",
    "/sessionId",
    "/$session_id",
    "/recording_id",
    "/session_recording_id",
    "/data/session_id",
    "/data/sessionId",
    "/data/$session_id",
    "/data/metadata/session_id",
    "/data/metadata/sessionId",
    "/data/metadata/$session_id",
];
const EVENT_URL_PATHS: &[&str] = &[
    "/$current_url",
    "/current_url",
    "/url",
    "/href",
    "/page_url",
    "/properties/$current_url",
    "/properties/current_url",
    "/properties/url",
    "/properties/href",
];
const OCCURRENCE: &str = "coalesce(timestamp, created_at)";

fn json_string_at_paths(column: &str, paths: &[&str]) -> String {
    let fields = paths
        .iter()
        .map(|pointer| {
            let mut keys = pointer.trim_start_matches('/').split('/').peekable();
            let mut json = column.to_string();
            while let Some(key) = keys.next() {
                let function = if keys.peek().is_some() {
                    "json_get_json"
                } else {
                    "json_get_str"
                };
                json = format!("{function}({json}, {})", sql_string_literal(key));
            }
            format!("nullif({json}, '')")
        })
        .collect::<Vec<_>>()
        .join(", ");
    format!("coalesce({fields})")
}

fn push_text_filter(clauses: &mut Vec<String>, column: &str, value: Option<&str>) {
    if let Some(value) = value.filter(|value| !value.is_empty()) {
        clauses.push(format!("{column} = {}", sql_string_literal(value)));
    }
}

fn snapshot_query(table: &str, query: &ReplaySessionsQuery) -> RowQuery {
    let mut filters = vec![format!(
        "event in ('{SNAPSHOT_EVENT}', '{SNAPSHOT_ITEMS_EVENT}')"
    )];
    push_text_filter(&mut filters, "api_key", query.api_key.as_deref());
    push_text_filter(&mut filters, "distinct_id", query.distinct_id.as_deref());
    push_date_clauses(
        &mut filters,
        OCCURRENCE,
        query.date_from.as_deref(),
        query.date_to.as_deref(),
    );
    let session_expr = format!(
        "coalesce({}, recording.distinct_id)",
        json_string_at_paths("recording.properties", SESSION_PATHS)
    );
    push_text_filter(&mut filters, &session_expr, query.session_id.as_deref());
    if let Some(name) = query.event_name.as_deref().filter(|name| !name.is_empty()) {
        let mut event_filters = vec![
            format!("candidate.event = {}", sql_string_literal(name)),
            "candidate.api_key is not distinct from recording.api_key".into(),
            format!(
                "{} = {session_expr}",
                json_string_at_paths("candidate.properties", SESSION_PATHS)
            ),
        ];
        push_date_clauses(
            &mut event_filters,
            "coalesce(candidate.timestamp, candidate.created_at)",
            query.date_from.as_deref(),
            query.date_to.as_deref(),
        );
        filters.push(format!(
            "exists (select 1 from {table} as candidate where {})",
            event_filters.join(" and ")
        ));
    }
    RowQuery {
        select_from: format!("select uuid, event, distinct_id, created_at, properties, api_key from {table} as recording"),
        filters,
        time_expr: "created_at",
        time_field: "created_at",
    }
}

// Limit the number of session keys before loading their chunks. A single
// long recording must not displace the rest of the queue, nor can a date or
// identity transition discard the start of a recording selected for review.
fn recent_sessions_query(table: &str, query: &ReplaySessionsQuery) -> RowQuery {
    let candidates = snapshot_query(table, query);
    let candidate_id = format!(
        "coalesce({}, recording.distinct_id)",
        json_string_at_paths("recording.properties", SESSION_PATHS)
    );
    let limit = query.limit_or_default() + 1;
    let recent = format!(
        "select api_key as project, {candidate_id} as session_key from {table} as recording where {} group by api_key, {candidate_id} order by max(created_at) desc, project, session_key limit {limit}",
        candidates.filters.join(" and ")
    );
    let mut sql = snapshot_query(
        table,
        &ReplaySessionsQuery {
            api_key: query.api_key.clone(),
            ..Default::default()
        },
    );
    sql.filters.push(format!(
        "exists (select 1 from ({recent}) as recent where recent.project is not distinct from recording.api_key and recent.session_key = {candidate_id})"
    ));
    sql
}

fn event_query(table: &str, query: &ReplayEventsQuery) -> RowQuery {
    let mut filters = vec![format!(
        "event not in ('{SNAPSHOT_EVENT}', '{SNAPSHOT_ITEMS_EVENT}')"
    )];
    push_text_filter(&mut filters, "api_key", query.api_key.as_deref());
    push_text_filter(&mut filters, "distinct_id", query.distinct_id.as_deref());
    push_text_filter(&mut filters, "event", query.event_name.as_deref());
    if query.session_id.is_some() {
        push_text_filter(
            &mut filters,
            &json_string_at_paths("properties", SESSION_PATHS),
            query.session_id.as_deref(),
        );
    }
    if let Some(url) = query.url.as_deref().filter(|url| !url.is_empty()) {
        let url_expr = json_string_at_paths("properties", EVENT_URL_PATHS);
        filters.push(format!(
            "contains(lower({url_expr}), lower({}))",
            sql_string_literal(url)
        ));
    }
    push_date_clauses(
        &mut filters,
        OCCURRENCE,
        query.date_from.as_deref(),
        query.date_to.as_deref(),
    );
    RowQuery {
        select_from: event_projection(table, false),
        filters,
        time_expr: OCCURRENCE,
        time_field: "occurred_at",
    }
}

fn event_projection(table: &str, compact: bool) -> String {
    let product_session = json_string_at_paths("product.properties", SESSION_PATHS);
    let recording_session = json_string_at_paths("recording.properties", SESSION_PATHS);
    let has_recording = format!("exists (select 1 from {table} as recording where recording.event in ('{SNAPSHOT_EVENT}', '{SNAPSHOT_ITEMS_EVENT}') and recording.api_key is not distinct from product.api_key and coalesce({recording_session}, recording.distinct_id) = {product_session})");
    let properties = if compact {
        format!(
            "{product_session} as session_key, {} as matched_url",
            json_string_at_paths("product.properties", EVENT_URL_PATHS)
        )
    } else {
        "properties".into()
    };
    format!("select uuid, event, distinct_id, created_at, {OCCURRENCE} as occurred_at, {properties}, api_key, {has_recording} as recording_available from {table} as product")
}

pub fn build_snapshot_rows_sql(table: &str, query: &ReplaySessionsQuery, limit: usize) -> String {
    snapshot_query(table, query).page(limit, None)
}

pub fn build_event_rows_sql(table: &str, query: &ReplayEventsQuery, limit: usize) -> String {
    event_query(table, query).page(limit, None)
}

pub fn build_sessions_response(
    rows: Vec<ReplaySnapshotRow>,
    limit: usize,
) -> ReplaySessionsResponse {
    let mut sessions: HashMap<(Option<String>, String), SessionAccumulator> = HashMap::new();

    for row in rows {
        let session_id = session_id_for_row(&row);
        let extracted = extract_rrweb_events(&row.properties);
        let stats = extracted
            .as_ref()
            .map(|value| replay_event_stats(&value.events))
            .unwrap_or_default();

        let entry = sessions
            .entry((row.api_key.clone(), session_id.clone()))
            .or_insert_with(|| SessionAccumulator::new(session_id, &row));
        entry.add(row, stats);
    }

    let mut summaries: Vec<ReplaySessionSummary> = sessions
        .into_values()
        .map(SessionAccumulator::finish)
        .collect();
    summaries.sort_by(|a, b| {
        b.last_seen
            .cmp(&a.last_seen)
            .then_with(|| a.api_key.cmp(&b.api_key))
            .then_with(|| a.session_id.cmp(&b.session_id))
    });
    summaries.truncate(limit);

    ReplaySessionsResponse {
        sessions: summaries,
        scan_limited: false,
    }
}

pub fn build_session_events_response(
    session_id: &str,
    rows: Vec<ReplaySnapshotRow>,
    replay_anchor_ms: Option<i64>,
) -> Result<ReplaySessionEventsResponse, ReplayError> {
    let mut events = Vec::new();
    let mut chunks = Vec::new();
    let mut summary = None;
    let mut remaining_decoded = MAX_WAREHOUSE_BYTES;

    for row in rows {
        if session_id_for_row(&row) != session_id {
            continue;
        }
        let mut extracted =
            extract_rrweb_events(&row.properties).unwrap_or(ExtractedReplayEvents {
                events: Vec::new(),
                source_shape: "unrecognized".to_string(),
                expanded_bytes: 0,
            });
        remaining_decoded = remaining_decoded
            .checked_sub(extracted.expanded_bytes)
            .ok_or(ReplayError::QueryTooLarge(
                "the expanded recording exceeds the 8 MiB decode budget",
            ))?;
        for event in &mut extracted.events {
            decode_sdk_event(event, &mut remaining_decoded)?;
        }
        chunks.push(ReplayChunkSummary {
            uuid: row.uuid.clone(),
            created_at: row.created_at,
            event_count: extracted.events.len(),
            source_shape: extracted.source_shape,
        });
        let session =
            summary.get_or_insert_with(|| SessionAccumulator::new(session_id.to_string(), &row));
        session.add(row, replay_event_stats(&extracted.events));
        events.extend(extracted.events);
    }

    let session = summary
        .ok_or_else(|| ReplayError::SessionNotFound(session_id.to_string()))?
        .finish();

    events.sort_by_key(rrweb_timestamp);
    chunks.sort_by_key(|chunk| chunk.created_at);
    let activity = build_activity(&events);
    let replay_start_ms = events.iter().filter_map(rrweb_timestamp_opt).min();
    let replay_end_ms = events.iter().filter_map(rrweb_timestamp_opt).max();
    let replay_anchor_ms = replay_anchor_ms.or(Some(0));
    let availability = if events.is_empty() {
        "unavailable"
    } else if events
        .iter()
        .any(|event| event.get("type").and_then(Value::as_i64) == Some(2))
        && chunks
            .iter()
            .all(|chunk| chunk.source_shape != "unrecognized")
    {
        "playable"
    } else {
        "incomplete"
    };

    Ok(ReplaySessionEventsResponse {
        session,
        events,
        activity,
        product_events: Vec::new(),
        availability,
        chunks,
        replay_start_ms,
        replay_end_ms,
        replay_anchor_ms,
    })
}

// posthog-js uses Latin-1 strings to transport gzip bytes inside selected
// rrweb fields, independently of HTTP compression on the recording upload.
fn decode_sdk_event(event: &mut Value, remaining: &mut usize) -> Result<(), ReplayError> {
    if event.get("cv").and_then(Value::as_str) != Some("2024-10") {
        return Ok(());
    }
    fn decode_field(field: &mut Value, remaining: &mut usize) -> Result<(), ReplayError> {
        let Some(encoded) = field.as_str() else {
            return Ok(());
        };
        let bytes = encoded
            .chars()
            .map(|ch| u8::try_from(u32::from(ch)))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| {
                ReplayError::InvalidRow("invalid binary string in compressed rrweb field".into())
            })?;
        let mut decoded = Vec::new();
        GzDecoder::new(&bytes[..])
            .take(*remaining as u64 + 1)
            .read_to_end(&mut decoded)
            .map_err(|err| {
                ReplayError::InvalidRow(format!("invalid compressed rrweb field: {err}"))
            })?;
        if decoded.len() > *remaining {
            return Err(ReplayError::QueryTooLarge(
                "the expanded recording exceeds the 8 MiB decode budget",
            ));
        }
        *remaining -= decoded.len();
        *field = serde_json::from_slice(&decoded)
            .map_err(|err| ReplayError::InvalidRow(format!("invalid rrweb field JSON: {err}")))?;
        Ok(())
    }
    if let Some(data) = event.get_mut("data") {
        if data.is_string() {
            decode_field(data, remaining)?;
        } else {
            for name in ["adds", "attributes", "removes", "texts"] {
                if let Some(field) = data.get_mut(name) {
                    decode_field(field, remaining)?;
                }
            }
        }
    }
    if let Some(object) = event.as_object_mut() {
        object.remove("cv");
    }
    Ok(())
}

pub fn build_events_response(rows: Vec<ReplayEventRow>, limit: usize) -> ReplayEventsResponse {
    let mut events = rows
        .into_iter()
        .map(ReplayEventSummary::from)
        .collect::<Vec<_>>();
    events.sort_by(|a, b| {
        b.occurred_at
            .cmp(&a.occurred_at)
            .then_with(|| b.uuid.cmp(&a.uuid))
    });
    events.truncate(limit);
    ReplayEventsResponse { events }
}

pub fn build_funnel_response(
    rows: Vec<ReplayEventRow>,
    steps: Vec<String>,
    limit: usize,
) -> ReplayFunnelResponse {
    if steps.is_empty() {
        return ReplayFunnelResponse {
            steps,
            step_counts: Vec::new(),
            population: FunnelPopulation {
                examined_sessions: 0,
                complete: true,
                next_offset: None,
                as_of: None,
            },
            sessions: Vec::new(),
        };
    }

    let mut grouped: HashMap<(Option<String>, String), Vec<ReplayEventSummary>> = HashMap::new();
    for row in rows {
        let event = ReplayEventSummary::from(row);
        let Some(session_id) = &event.session_id else {
            continue;
        };
        let key = (event.api_key.clone(), session_id.clone());
        grouped.entry(key).or_default().push(event);
    }

    let mut sessions = grouped
        .into_values()
        .filter_map(|mut events| {
            events.sort_by(|a, b| {
                a.occurred_at
                    .cmp(&b.occurred_at)
                    .then_with(|| a.uuid.cmp(&b.uuid))
            });
            funnel_session_from_events(&events, &steps)
        })
        .collect::<Vec<_>>();
    sessions.sort_by(|a, b| {
        b.last_seen
            .cmp(&a.last_seen)
            .then_with(|| a.api_key.cmp(&b.api_key))
            .then_with(|| a.session_id.cmp(&b.session_id))
    });
    let step_counts = steps
        .iter()
        .enumerate()
        .map(|(index, event)| FunnelStepCount {
            step: index + 1,
            event: event.clone(),
            reached: sessions
                .iter()
                .filter(|session| session.completed_steps > index)
                .count(),
            dropped: sessions
                .iter()
                .filter(|session| session.completed_steps == index)
                .count(),
        })
        .collect();
    sessions.truncate(limit);

    ReplayFunnelResponse {
        steps,
        step_counts,
        population: FunnelPopulation {
            examined_sessions: sessions.len(),
            complete: true,
            next_offset: None,
            as_of: None,
        },
        sessions,
    }
}

pub fn build_friction_response(
    rows: Vec<ReplaySnapshotRow>,
    signal_filter: Option<&str>,
    limit: usize,
) -> ReplayFrictionResponse {
    let mut grouped: HashMap<(Option<String>, String), Vec<ReplaySnapshotRow>> = HashMap::new();
    for row in rows {
        grouped
            .entry((row.api_key.clone(), session_id_for_row(&row)))
            .or_default()
            .push(row);
    }

    let normalized_signal_filter = signal_filter
        .filter(|value| !value.is_empty())
        .map(|value| value.to_ascii_lowercase());
    let mut sessions = Vec::new();
    for ((_, session_id), rows) in grouped {
        let Ok(response) = build_session_events_response(&session_id, rows, None) else {
            continue;
        };
        let mut signals = detect_friction_signals(&response.events);
        if let Some(filter) = normalized_signal_filter.as_deref() {
            signals.retain(|signal| signal.kind == filter);
        }
        if signals.is_empty() {
            continue;
        }
        let score = signals.iter().map(friction_signal_weight).sum();
        sessions.push(ReplayFrictionSession {
            session: response.session,
            score,
            signals,
        });
    }

    sessions.sort_by(|a, b| {
        b.score
            .cmp(&a.score)
            .then_with(|| b.session.last_seen.cmp(&a.session.last_seen))
    });
    sessions.truncate(limit);
    ReplayFrictionResponse { sessions }
}

pub fn build_person_journey_response(
    distinct_id: Option<String>,
    sessions: Vec<ReplaySessionSummary>,
    events: Vec<ReplayEventSummary>,
    limit: usize,
) -> ReplayPersonJourneyResponse {
    let mut timeline = Vec::new();

    for session in &sessions {
        timeline.push(ReplayPersonTimelineItem {
            kind: "session".to_string(),
            title: "Replay session".to_string(),
            timestamp: session
                .replay_start_ms
                .and_then(DateTime::from_timestamp_millis)
                .unwrap_or(session.first_seen),
            session_id: Some(session.session_id.clone()),
            recording_available: true,
            url: session
                .first_url
                .clone()
                .or_else(|| session.last_url.clone()),
            replay_anchor_ms: 0,
            detail: format!(
                "{} rrweb events, {} chunks, {}ms",
                session.event_count, session.chunk_count, session.duration_ms
            ),
        });
    }

    for event in &events {
        timeline.push(ReplayPersonTimelineItem {
            kind: "event".to_string(),
            title: event.event.clone(),
            timestamp: event.occurred_at,
            session_id: event.session_id.clone(),
            recording_available: event.recording_available,
            url: event.url.clone(),
            replay_anchor_ms: event.replay_anchor_ms,
            detail: event_property_line(event),
        });
    }

    timeline.sort_by(|a, b| b.timestamp.cmp(&a.timestamp));
    timeline.truncate(limit);

    ReplayPersonJourneyResponse {
        distinct_id,
        sessions,
        events,
        timeline,
    }
}

pub fn rows_from_r2_sql_response(mut value: Value) -> Result<Vec<Value>, ReplayError> {
    if let Value::Array(rows) = value {
        return Ok(rows);
    }

    let candidates = [
        "/rows",
        "/data",
        "/result/rows",
        "/result/data",
        "/result/results",
        "/result/0/results",
        "/result/0/rows",
        "/result/0/data",
    ];

    for pointer in candidates {
        if let Some(Value::Array(rows)) = value.pointer_mut(pointer) {
            return Ok(std::mem::take(rows));
        }
    }

    Err(ReplayError::MissingRows)
}

impl From<ReplayEventRow> for ReplayEventSummary {
    fn from(row: ReplayEventRow) -> Self {
        let session_id = session_id_from_value(&row.properties);
        let url = event_url_from_properties(&row.properties);
        let properties = summarize_event_properties(&row.properties);

        Self {
            uuid: row.uuid,
            event: row.event,
            distinct_id: row.distinct_id,
            api_key: row.api_key,
            created_at: row.created_at,
            occurred_at: row.occurred_at,
            session_id,
            recording_available: row.recording_available,
            url,
            replay_anchor_ms: row.occurred_at.timestamp_millis(),
            properties,
        }
    }
}

fn funnel_session_from_events(
    events: &[ReplayEventSummary],
    steps: &[String],
) -> Option<ReplayFunnelSession> {
    let first = events.first()?;
    let last = events.last()?;
    let mut next_step = 0;
    let mut repeated_current_step = 0;
    let mut matched_steps = Vec::new();

    for event in events {
        if next_step < steps.len() && event.event == steps[next_step] {
            matched_steps.push(ReplayFunnelStepEvent {
                step_index: next_step + 1,
                event: event.event.clone(),
                created_at: event.created_at,
                occurred_at: event.occurred_at,
                session_id: event.session_id.clone(),
                url: event.url.clone(),
            });
            next_step += 1;
            continue;
        }

        if next_step > 0 && next_step < steps.len() && event.event == steps[next_step - 1] {
            repeated_current_step += 1;
        }
    }

    if next_step == 0 {
        return None;
    }

    let anchor = matched_steps
        .last()
        .map(|event| event.occurred_at.timestamp_millis())
        .unwrap_or_else(|| first.occurred_at.timestamp_millis());
    let status = if next_step == steps.len() {
        "converted"
    } else if repeated_current_step > 0 {
        "stuck"
    } else {
        "dropped"
    };

    Some(ReplayFunnelSession {
        distinct_id: first.distinct_id.clone(),
        api_key: first.api_key.clone(),
        session_id: first.session_id.clone(),
        recording_available: first.recording_available,
        status: status.to_string(),
        completed_steps: next_step,
        step_count: steps.len(),
        current_step: matched_steps.last().map(|event| event.event.clone()),
        drop_off_step: steps.get(next_step).cloned(),
        first_seen: first.occurred_at,
        last_seen: last.occurred_at,
        url: matched_steps
            .last()
            .and_then(|event| event.url.clone())
            .or_else(|| events.iter().find_map(|event| event.url.clone())),
        replay_anchor_ms: anchor,
        steps: matched_steps,
    })
}

fn detect_friction_signals(events: &[Value]) -> Vec<ReplayFrictionSignal> {
    let start = events
        .iter()
        .filter_map(rrweb_timestamp_opt)
        .min()
        .unwrap_or(0);
    let clicks = replay_clicks(events, start);
    let mut signals = Vec::new();

    if let Some(signal) = detect_rage_click(&clicks, start) {
        signals.push(signal);
    }
    if let Some(signal) = detect_dead_clicks(events, &clicks, start) {
        signals.push(signal);
    }
    if let Some(signal) = detect_repeated_navigation(events, start) {
        signals.push(signal);
    }
    if let Some(signal) = detect_long_idle(events, start) {
        signals.push(signal);
    }
    if let Some(signal) = detect_form_thrash(events, start) {
        signals.push(signal);
    }
    if let Some(signal) = detect_missed_cta(events, &clicks, start) {
        signals.push(signal);
    }

    signals.sort_by_key(|signal| signal.timestamp);
    signals
}

#[derive(Debug, Clone)]
struct ReplayClick {
    timestamp: i64,
    x: Option<i64>,
    y: Option<i64>,
    url: Option<String>,
}

#[derive(Debug, Clone)]
struct ReplayScroll {
    timestamp: i64,
    y: i64,
    url: Option<String>,
}

fn replay_clicks(events: &[Value], start: i64) -> Vec<ReplayClick> {
    events
        .iter()
        .filter(|event| rrweb_source(event) == Some(2))
        .filter(|event| {
            matches!(
                event.pointer("/data/type").and_then(Value::as_i64),
                Some(2 | 4)
            )
        })
        .filter_map(|event| {
            let timestamp = rrweb_timestamp_opt(event)?;
            Some(ReplayClick {
                timestamp,
                x: event.pointer("/data/x").and_then(Value::as_i64),
                y: event.pointer("/data/y").and_then(Value::as_i64),
                url: url_from_rrweb_event(event).or_else(|| current_url_at(events, timestamp)),
            })
        })
        .filter(|click| click.timestamp >= start)
        .collect()
}

fn detect_rage_click(clicks: &[ReplayClick], start: i64) -> Option<ReplayFrictionSignal> {
    for (index, first) in clicks.iter().enumerate() {
        let cluster = clicks
            .iter()
            .skip(index)
            .take_while(|click| click.timestamp.saturating_sub(first.timestamp) <= 2_000)
            .filter(|click| clicks_are_near(first, click, 25))
            .count();
        if cluster >= 3 {
            return Some(friction_signal(
                "rage_click",
                "Rage clicks",
                format!("{cluster} clicks inside 2s near the same point"),
                "high",
                cluster,
                first.timestamp,
                start,
                first.url.clone(),
            ));
        }
    }
    None
}

fn detect_dead_clicks(
    events: &[Value],
    clicks: &[ReplayClick],
    start: i64,
) -> Option<ReplayFrictionSignal> {
    let dead = clicks
        .iter()
        .filter(|click| {
            !events.iter().any(|event| {
                let timestamp = rrweb_timestamp(event);
                timestamp > click.timestamp
                    && timestamp.saturating_sub(click.timestamp) <= 1_500
                    && is_click_follow_up(event)
            })
        })
        .collect::<Vec<_>>();
    let first = dead.first()?;

    Some(friction_signal(
        "dead_click",
        "Dead clicks",
        format!(
            "{} {} had no DOM, navigation, or input follow-up",
            dead.len(),
            if dead.len() == 1 { "click" } else { "clicks" }
        ),
        if dead.len() >= 3 { "high" } else { "medium" },
        dead.len(),
        first.timestamp,
        start,
        first.url.clone(),
    ))
}

fn detect_repeated_navigation(events: &[Value], start: i64) -> Option<ReplayFrictionSignal> {
    let navigations = events
        .iter()
        .filter(|event| event.get("type").and_then(Value::as_i64) == Some(4))
        .filter_map(|event| {
            let timestamp = rrweb_timestamp_opt(event)?;
            let url = url_from_rrweb_event(event)?;
            Some((timestamp, url))
        })
        .collect::<Vec<_>>();

    let mut counts: HashMap<String, usize> = HashMap::new();
    for (_, url) in &navigations {
        *counts.entry(url.clone()).or_default() += 1;
    }
    if let Some((url, count)) = counts.into_iter().find(|(_, count)| *count >= 3) {
        let timestamp = navigations
            .iter()
            .find(|(_, candidate)| candidate == &url)
            .map(|(timestamp, _)| *timestamp)
            .unwrap_or(start);
        return Some(friction_signal(
            "repeated_navigation",
            "Repeated navigation",
            format!("{count} visits to the same URL"),
            "medium",
            count,
            timestamp,
            start,
            Some(url),
        ));
    }

    for window in navigations.windows(3) {
        if window[0].1 == window[2].1 && window[0].1 != window[1].1 {
            return Some(friction_signal(
                "repeated_navigation",
                "Back and forth navigation",
                "Returned to the same URL after one intervening page".to_string(),
                "medium",
                3,
                window[0].0,
                start,
                Some(window[0].1.clone()),
            ));
        }
    }

    None
}

fn detect_long_idle(events: &[Value], start: i64) -> Option<ReplayFrictionSignal> {
    let mut timestamps = events
        .iter()
        .filter_map(rrweb_timestamp_opt)
        .collect::<Vec<_>>();
    timestamps.sort_unstable();
    let (before, gap) = timestamps
        .windows(2)
        .map(|window| (window[0], window[1].saturating_sub(window[0])))
        .max_by_key(|(_, gap)| *gap)?;

    if gap < 30_000 {
        return None;
    }

    Some(friction_signal(
        "long_idle",
        "Long idle",
        format!("{}s gap before the next recorded action", gap / 1_000),
        "medium",
        1,
        before,
        start,
        current_url_at(events, before),
    ))
}

fn detect_form_thrash(events: &[Value], start: i64) -> Option<ReplayFrictionSignal> {
    let inputs = events
        .iter()
        .filter(|event| rrweb_source(event) == Some(5))
        .filter_map(rrweb_timestamp_opt)
        .collect::<Vec<_>>();

    for (index, first) in inputs.iter().enumerate() {
        let count = inputs
            .iter()
            .skip(index)
            .take_while(|timestamp| timestamp.saturating_sub(*first) <= 10_000)
            .count();
        if count >= 3 {
            return Some(friction_signal(
                "form_thrash",
                "Form thrash",
                format!("{count} input changes inside 10s"),
                "high",
                count,
                *first,
                start,
                current_url_at(events, *first),
            ));
        }
    }

    None
}

fn detect_missed_cta(
    events: &[Value],
    clicks: &[ReplayClick],
    start: i64,
) -> Option<ReplayFrictionSignal> {
    let deepest = events
        .iter()
        .filter(|event| rrweb_source(event) == Some(3))
        .filter_map(|event| {
            let timestamp = rrweb_timestamp_opt(event)?;
            let y = event.pointer("/data/y").and_then(Value::as_i64)?;
            Some(ReplayScroll {
                timestamp,
                y,
                url: current_url_at(events, timestamp),
            })
        })
        .max_by_key(|scroll| scroll.y)?;

    if deepest.y < 1_200
        || clicks
            .iter()
            .any(|click| click.timestamp > deepest.timestamp)
    {
        return None;
    }

    Some(friction_signal(
        "missed_cta",
        "Deep scroll without follow-up",
        format!("Scrolled to y={} with no later click", deepest.y),
        "low",
        1,
        deepest.timestamp,
        start,
        deepest.url,
    ))
}

fn friction_signal(
    kind: &str,
    label: &str,
    detail: String,
    severity: &str,
    count: usize,
    timestamp: i64,
    start: i64,
    url: Option<String>,
) -> ReplayFrictionSignal {
    ReplayFrictionSignal {
        kind: kind.to_string(),
        label: label.to_string(),
        detail,
        severity: severity.to_string(),
        count,
        timestamp,
        replay_anchor_ms: timestamp.saturating_sub(start),
        url,
    }
}

fn friction_signal_weight(signal: &ReplayFrictionSignal) -> usize {
    match signal.kind.as_str() {
        "rage_click" => 5,
        "form_thrash" => 4,
        "repeated_navigation" => 3,
        "dead_click" | "long_idle" => 2,
        "missed_cta" => 1,
        _ => 1,
    }
}

fn clicks_are_near(left: &ReplayClick, right: &ReplayClick, radius: i64) -> bool {
    match (left.x, left.y, right.x, right.y) {
        (Some(left_x), Some(left_y), Some(right_x), Some(right_y)) => {
            left_x.saturating_sub(right_x).abs() <= radius
                && left_y.saturating_sub(right_y).abs() <= radius
        }
        _ => true,
    }
}

fn is_click_follow_up(event: &Value) -> bool {
    match event.get("type").and_then(Value::as_i64) {
        Some(2 | 4) => true,
        Some(3) => matches!(rrweb_source(event), Some(0 | 5)),
        _ => false,
    }
}

fn rrweb_source(event: &Value) -> Option<i64> {
    if event.get("type").and_then(Value::as_i64) != Some(3) {
        return None;
    }
    event.pointer("/data/source").and_then(Value::as_i64)
}

fn current_url_at(events: &[Value], timestamp: i64) -> Option<String> {
    events
        .iter()
        .filter(|event| rrweb_timestamp(event) <= timestamp)
        .filter_map(url_from_rrweb_event)
        .last()
}

fn event_property_line(event: &ReplayEventSummary) -> String {
    if event.properties.is_empty() {
        return event
            .url
            .clone()
            .or_else(|| event.session_id.clone())
            .unwrap_or_else(|| event.distinct_id.clone());
    }

    event
        .properties
        .iter()
        .take(3)
        .map(|property| format!("{}={}", property.key, property.value))
        .collect::<Vec<_>>()
        .join(", ")
}

fn split_steps(value: Option<&str>) -> Vec<String> {
    let value = value.unwrap_or_default();
    if let Ok(names) = serde_json::from_str::<Vec<String>>(value) {
        return names
            .into_iter()
            .filter(|name| !name.trim().is_empty())
            .collect();
    }
    value
        .split(|character| matches!(character, ',' | '\n' | '>'))
        .map(str::trim)
        .filter(|step| !step.is_empty())
        .map(ToString::to_string)
        .collect()
}

fn retain_snapshot_rows_for_session(rows: &mut Vec<ReplaySnapshotRow>, session_id: Option<&str>) {
    if let Some(session_id) = session_id.filter(|value| !value.is_empty()) {
        rows.retain(|row| session_id_for_row(row) == session_id);
    }
}

fn apply_session_summary_filters(
    sessions: &mut Vec<ReplaySessionSummary>,
    query: &ReplaySessionsQuery,
) {
    if let Some(url) = query.url.as_ref().filter(|value| !value.is_empty()) {
        sessions.retain(|session| {
            session
                .first_url
                .as_ref()
                .or(session.last_url.as_ref())
                .map(|candidate| contains_case_insensitive(candidate, url))
                .unwrap_or(false)
        });
    }

    if let Some(min_duration_secs) = query.min_duration_secs {
        sessions.retain(|session| session.duration_ms >= min_duration_secs.saturating_mul(1_000));
    }
    if let Some(max_duration_secs) = query.max_duration_secs {
        sessions.retain(|session| session.duration_ms <= max_duration_secs.saturating_mul(1_000));
    }
    if let Some(min_events) = query.min_events {
        sessions.retain(|session| session.event_count >= min_events);
    }
    if let Some(max_events) = query.max_events {
        sessions.retain(|session| session.event_count <= max_events);
    }
}

pub(crate) async fn filter_recording_diagnostics(
    properties: &mut Value,
    policy: &mut crate::replay_controls::IngestPolicy<'_>,
) -> bool {
    if let Some(mut text) = properties.as_str().map(str::to_owned) {
        // Old capture rows can store JSON-encoded properties.
        let mut layers = 1;
        while let Ok(mut decoded) = serde_json::from_str::<Value>(&text) {
            if let Value::String(next) = decoded {
                text = next;
                layers += 1;
                continue;
            }
            let result = filter_recording_carriers(&mut decoded, policy).await;
            if result.changed && result.keep() {
                for _ in 0..layers {
                    decoded = Value::String(decoded.to_string());
                }
                *properties = decoded;
            }
            return result.keep();
        }
        return true;
    }
    filter_recording_carriers(properties, policy).await.keep()
}

#[derive(Default)]
struct RecordingFilter {
    recognized: bool,
    remaining: bool,
    changed: bool,
}

impl RecordingFilter {
    fn keep(&self) -> bool {
        !self.recognized || self.remaining
    }

    fn merge(&mut self, other: Self) {
        self.recognized |= other.recognized;
        self.remaining |= other.remaining;
        self.changed |= other.changed;
    }
}

async fn filter_recording_carriers(
    value: &mut Value,
    policy: &mut crate::replay_controls::IngestPolicy<'_>,
) -> RecordingFilter {
    let mut result = filter_json_carriers(value, policy).await;
    // Inspect every carrier before forwarding. A secondary carrier may be
    // hidden by the reader's normal first-match lookup.
    for &pointer in RRWEB_CHUNK_PATHS {
        let Some(container) = value.pointer_mut(pointer).and_then(Value::as_object_mut) else {
            continue;
        };
        let Some((mut decoded, _, gzip)) =
            container
                .get("chunk")
                .and_then(Value::as_str)
                .and_then(|chunk| {
                    decode_chunk_payload(
                        chunk,
                        container.get("compression").and_then(Value::as_str),
                    )
                })
        else {
            continue;
        };
        let chunk_result = filter_json_carriers(&mut decoded, policy).await;
        if chunk_result.changed {
            let plain = decoded.to_string();
            let mut compressed = Vec::new();
            let bytes = if gzip
                && GzEncoder::new(plain.as_bytes(), Compression::fast())
                    .read_to_end(&mut compressed)
                    .is_ok()
            {
                compressed.as_slice()
            } else {
                container.remove("compression");
                plain.as_bytes()
            };
            container.insert(
                "chunk".to_string(),
                Value::String(BASE64_STANDARD.encode(bytes)),
            );
        }
        result.merge(chunk_result);
    }
    result
}

async fn filter_json_carriers(
    value: &mut Value,
    policy: &mut crate::replay_controls::IngestPolicy<'_>,
) -> RecordingFilter {
    let mut result = RecordingFilter::default();
    for &pointer in RRWEB_ITEM_PATHS {
        let Some(candidate) = value.pointer_mut(pointer) else {
            continue;
        };
        let snapshot_field =
            pointer.ends_with("/$snapshot_items") || pointer.ends_with("/$snapshot_data");
        if let Some(items) = candidate.as_array_mut() {
            // Snapshot-specific fields are event arrays even when malformed.
            // Generic legacy fields can contain unrelated metadata.
            if snapshot_field || items.iter().any(is_rrweb_event) {
                result.recognized = true;
                result.changed |= policy.filter_items(items).await;
                result.remaining |= !items.is_empty();
            }
        } else if is_rrweb_event(candidate) || (snapshot_field && candidate.is_object()) {
            result.recognized = true;
            let mut items = vec![candidate.take()];
            let changed = policy.filter_items(&mut items).await;
            result.changed |= changed;
            result.remaining |= !items.is_empty();
            *candidate = if items.len() == 1 {
                items.pop().expect("the single remaining rrweb item")
            } else {
                Value::Array(items)
            };
        }
    }
    result
}

fn extract_rrweb_events(value: &Value) -> Option<ExtractedReplayEvents> {
    if let Value::String(raw) = value {
        return extract_rrweb_events(&serde_json::from_str(raw).ok()?);
    }
    if let Some(events) = rrweb_items(value) {
        return Some(ExtractedReplayEvents {
            events: events.to_vec(),
            source_shape: "json-events".to_string(),
            expanded_bytes: 0,
        });
    }

    RRWEB_CHUNK_PATHS.iter().find_map(|pointer| {
        let container = value.pointer(pointer)?;
        let chunk = container.get("chunk")?.as_str()?;
        let compression = container.get("compression").and_then(Value::as_str);
        let (decoded, expanded_bytes, _) = decode_chunk_payload(chunk, compression)?;
        Some(ExtractedReplayEvents {
            events: rrweb_items(&decoded)?.to_vec(),
            source_shape: "base64-chunk".to_string(),
            expanded_bytes,
        })
    })
}

// The last paths also cover legacy envelopes nested inside properties.data.
const RRWEB_CHUNK_PATHS: &[&str] = &["/data", "", "/data/data"];
const RRWEB_ITEM_PATHS: &[&str] = &[
    "",
    "/$snapshot_items",
    "/$snapshot_data",
    "/events",
    "/snapshots",
    "/batch",
    "/data",
    "/data/$snapshot_items",
    "/data/$snapshot_data",
    "/data/events",
    "/data/snapshots",
    "/data/batch",
    "/payload/events",
    "/data/payload/events",
    "/data/data",
    "/data/data/$snapshot_items",
    "/data/data/$snapshot_data",
    "/data/data/events",
    "/data/data/snapshots",
    "/data/data/batch",
];

fn rrweb_items(value: &Value) -> Option<&[Value]> {
    for &pointer in RRWEB_ITEM_PATHS {
        if let Some(candidate) = value.pointer(pointer) {
            if let Value::Array(items) = candidate {
                if !items.is_empty() && items.iter().all(is_rrweb_event) {
                    return Some(items);
                }
            } else if is_rrweb_event(candidate) {
                return Some(std::slice::from_ref(candidate));
            }
        }
    }
    None
}

pub(crate) fn is_replay_snapshot_event(event: &str) -> bool {
    matches!(event, SNAPSHOT_EVENT | SNAPSHOT_ITEMS_EVENT)
}

fn decode_chunk_payload(chunk: &str, compression: Option<&str>) -> Option<(Value, usize, bool)> {
    let bytes = BASE64_STANDARD
        .decode(chunk)
        .ok()
        .or_else(|| Some(chunk.as_bytes().to_vec()))?;
    let gzip = compression
        .map(|value| value.to_ascii_lowercase().contains("gzip"))
        .unwrap_or(false)
        || bytes.starts_with(&[0x1f, 0x8b]);
    let text = if gzip {
        let mut decoder = GzDecoder::new(bytes.as_slice()).take(MAX_WAREHOUSE_BYTES as u64 + 1);
        let mut decoded = String::new();
        decoder.read_to_string(&mut decoded).ok()?;
        if decoded.len() > MAX_WAREHOUSE_BYTES {
            return None;
        }
        decoded
    } else {
        String::from_utf8(bytes).ok()?
    };

    Some((serde_json::from_str(&text).ok()?, text.len(), gzip))
}

fn is_rrweb_event(value: &Value) -> bool {
    value
        .as_object()
        .map(|object| {
            object.get("type").and_then(Value::as_i64).is_some()
                && object.get("timestamp").and_then(Value::as_i64).is_some()
        })
        .unwrap_or(false)
}

fn session_id_for_row(row: &ReplaySnapshotRow) -> String {
    session_id_from_value(&row.properties).unwrap_or_else(|| row.distinct_id.clone())
}

fn session_id_from_value(value: &Value) -> Option<String> {
    if let Value::String(raw) = value {
        return session_id_from_value(&serde_json::from_str(raw).ok()?);
    }
    for pointer in SESSION_PATHS {
        if let Some(session_id) = value.pointer(pointer).and_then(Value::as_str) {
            if !session_id.is_empty() {
                return Some(session_id.to_string());
            }
        }
    }
    None
}

fn first_url_from_events(events: &[Value]) -> Option<String> {
    for event in events {
        if let Some(value) = url_from_rrweb_event(event) {
            return Some(value);
        }
    }
    None
}

fn last_url_from_events(events: &[Value]) -> Option<String> {
    events.iter().rev().find_map(url_from_rrweb_event)
}

fn url_from_rrweb_event(event: &Value) -> Option<String> {
    for pointer in [
        "/data/href",
        "/data/source",
        "/data/attributes/href",
        "/data/node/root/childNodes/0/attributes/href",
    ] {
        if let Some(value) = event.pointer(pointer).and_then(Value::as_str) {
            if value.starts_with("http://") || value.starts_with("https://") {
                return Some(value.to_string());
            }
        }
    }
    None
}

#[derive(Debug, Default)]
struct ReplayEventStats {
    event_count: usize,
    first_url: Option<String>,
    last_url: Option<String>,
    start_ms: Option<i64>,
    end_ms: Option<i64>,
}

fn replay_event_stats(events: &[Value]) -> ReplayEventStats {
    ReplayEventStats {
        event_count: events.len(),
        first_url: first_url_from_events(events),
        last_url: last_url_from_events(events),
        start_ms: events.iter().filter_map(rrweb_timestamp_opt).min(),
        end_ms: events.iter().filter_map(rrweb_timestamp_opt).max(),
    }
}

fn rrweb_timestamp(value: &Value) -> i64 {
    value.get("timestamp").and_then(Value::as_i64).unwrap_or(0)
}

fn rrweb_timestamp_opt(value: &Value) -> Option<i64> {
    value.get("timestamp").and_then(Value::as_i64)
}

fn build_activity(events: &[Value]) -> Vec<ReplayActivityItem> {
    let start = events
        .iter()
        .filter_map(rrweb_timestamp_opt)
        .min()
        .unwrap_or(0);
    events
        .iter()
        .enumerate()
        .filter_map(|(index, event)| activity_for_event(index, event, start))
        .collect()
}

fn activity_for_event(index: usize, event: &Value, start: i64) -> Option<ReplayActivityItem> {
    let event_type = event.get("type").and_then(Value::as_i64)?;
    let timestamp = rrweb_timestamp_opt(event)?;
    let url = url_from_rrweb_event(event);
    let (kind, label, detail) = match event_type {
        2 => ("snapshot", "DOM snapshot".to_string(), None),
        4 => (
            "navigation",
            "Page context".to_string(),
            url.clone().or_else(|| string_pointer(event, "/data/href")),
        ),
        5 if event.pointer("/data/tag").and_then(Value::as_str)
            == Some("hogflare/console-error") =>
        {
            (
                "console_error",
                "Console error".into(),
                string_pointer(event, "/data/payload/message"),
            )
        }
        5 if event.pointer("/data/tag").and_then(Value::as_str)
            == Some("hogflare/network-error") =>
        {
            let request = event.pointer("/data/payload")?;
            let method = request["method"].as_str()?;
            let path = request["path"].as_str()?;
            let status = match request["status"].as_u64()? {
                0 => "Network failure".to_owned(),
                code => format!("HTTP {code}"),
            };
            let detail = request["duration_ms"]
                .as_u64()
                .map_or_else(|| status.clone(), |ms| format!("{status} · {ms} ms"));
            ("failed_request", format!("{method} {path}"), Some(detail))
        }
        5 => (
            "custom",
            string_pointer(event, "/data/tag").unwrap_or_else(|| "Custom marker".to_string()),
            string_pointer(event, "/data/payload"),
        ),
        3 => incremental_activity(event)?,
        _ => return None,
    };

    Some(ReplayActivityItem {
        id: format!("rrweb-{index}"),
        timestamp,
        offset_ms: timestamp.saturating_sub(start),
        kind: kind.to_string(),
        label,
        detail,
        url,
        replay_anchor_ms: timestamp.saturating_sub(start),
    })
}

fn incremental_activity(event: &Value) -> Option<(&'static str, String, Option<String>)> {
    let source = event.pointer("/data/source").and_then(Value::as_i64)?;
    match source {
        0 => Some(("dom", "DOM changed".to_string(), None)),
        2 => Some(mouse_activity(event)),
        3 => Some((
            "scroll",
            "Scrolled".to_string(),
            xy_detail(event.pointer("/data/x"), event.pointer("/data/y")),
        )),
        4 => Some((
            "viewport",
            "Viewport resized".to_string(),
            size_detail(event.pointer("/data/width"), event.pointer("/data/height")),
        )),
        5 => Some(("input", "Input changed".to_string(), None)),
        7 => Some(("media", "Media interaction".to_string(), None)),
        11 => Some(("technical", "Browser log".to_string(), None)),
        _ => None,
    }
}

fn mouse_activity(event: &Value) -> (&'static str, String, Option<String>) {
    let label = match event.pointer("/data/type").and_then(Value::as_i64) {
        Some(0) => "Mouse up",
        Some(1) => "Mouse down",
        Some(2) => "Click",
        Some(3) => "Context menu",
        Some(4) => "Double click",
        Some(5) => "Focus",
        Some(6) => "Blur",
        Some(7) => "Touch start",
        Some(9) => "Touch end",
        _ => "Mouse interaction",
    };

    (
        "interaction",
        label.to_string(),
        xy_detail(event.pointer("/data/x"), event.pointer("/data/y")),
    )
}

fn xy_detail(x: Option<&Value>, y: Option<&Value>) -> Option<String> {
    Some(format!(
        "{}, {}",
        x.and_then(Value::as_i64)?,
        y.and_then(Value::as_i64)?
    ))
}

fn size_detail(width: Option<&Value>, height: Option<&Value>) -> Option<String> {
    Some(format!(
        "{} x {}",
        width.and_then(Value::as_i64)?,
        height.and_then(Value::as_i64)?
    ))
}

fn event_url_from_properties(properties: &Value) -> Option<String> {
    for pointer in EVENT_URL_PATHS {
        if let Some(value) = properties.pointer(pointer).and_then(Value::as_str) {
            if value.starts_with("http://")
                || value.starts_with("https://")
                || value.starts_with('/')
            {
                return Some(value.to_string());
            }
        }
    }
    None
}

fn summarize_event_properties(properties: &Value) -> Vec<ReplayEventProperty> {
    let Some(object) = properties.as_object() else {
        return Vec::new();
    };
    let preferred = [
        "$current_url",
        "current_url",
        "url",
        "path",
        "pathname",
        "$browser",
        "$device_type",
        "$os",
    ];
    let mut summary = Vec::new();
    let mut seen = HashSet::new();

    for key in preferred {
        if let Some(value) = object.get(key).and_then(display_property_value) {
            seen.insert(key.to_string());
            summary.push(ReplayEventProperty {
                key: key.to_string(),
                value,
            });
        }
    }

    for (key, value) in object {
        if summary.len() >= 6 {
            break;
        }
        if seen.contains(key) || key.starts_with('$') {
            continue;
        }
        if let Some(value) = display_property_value(value) {
            summary.push(ReplayEventProperty {
                key: key.clone(),
                value,
            });
        }
    }

    summary
}

fn display_property_value(value: &Value) -> Option<String> {
    match value {
        Value::String(value) if !value.is_empty() => Some(value.clone()),
        Value::Number(value) => Some(value.to_string()),
        Value::Bool(value) => Some(value.to_string()),
        _ => None,
    }
}

fn string_pointer(value: &Value, pointer: &str) -> Option<String> {
    value.pointer(pointer).and_then(|value| match value {
        Value::String(value) if !value.is_empty() => Some(value.clone()),
        Value::Number(value) => Some(value.to_string()),
        Value::Bool(value) => Some(value.to_string()),
        _ => None,
    })
}

fn parse_jsonish_value(value: &Value) -> Result<Value, ReplayError> {
    match value {
        Value::String(raw) => serde_json::from_str(raw)
            .map_err(|err| ReplayError::InvalidRow(format!("invalid JSON string: {err}"))),
        other => Ok(other.clone()),
    }
}

fn parse_datetime(value: &str) -> Result<DateTime<Utc>, ReplayError> {
    DateTime::parse_from_rfc3339(value)
        .map(|dt| dt.with_timezone(&Utc))
        .or_else(|_| {
            DateTime::parse_from_str(value, "%Y-%m-%d %H:%M:%S%.f %z")
                .map(|dt| dt.with_timezone(&Utc))
        })
        .map_err(|err| ReplayError::InvalidRow(format!("invalid created_at `{value}`: {err}")))
}

fn string_field(object: &Map<String, Value>, key: &str) -> Option<String> {
    object.get(key).and_then(|value| match value {
        Value::String(value) if !value.is_empty() => Some(value.clone()),
        Value::Number(value) => Some(value.to_string()),
        _ => None,
    })
}

fn sql_string_literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

fn push_date_clauses(
    clauses: &mut Vec<String>,
    field: &str,
    date_from: Option<&str>,
    date_to: Option<&str>,
) {
    if let Some(date_from) = date_from.filter(|value| !value.is_empty()) {
        clauses.push(format!("{field} >= {}", sql_string_literal(date_from)));
    }
    if let Some(date_to) = date_to.filter(|value| !value.is_empty()) {
        clauses.push(format!("{field} <= {}", sql_string_literal(date_to)));
    }
}

fn contains_case_insensitive(value: &str, needle: &str) -> bool {
    value
        .to_ascii_lowercase()
        .contains(&needle.to_ascii_lowercase())
}

fn validate_sql_identifier(value: &str) -> Result<(), ReplayConfigError> {
    if value
        .split('.')
        .all(|part| !part.is_empty() && part.chars().all(|c| c.is_ascii_alphanumeric() || c == '_'))
    {
        Ok(())
    } else {
        Err(ReplayConfigError::InvalidEventsTable {
            value: value.to_string(),
        })
    }
}

#[derive(Debug)]
struct SessionAccumulator {
    session_id: String,
    distinct_id: String,
    api_key: Option<String>,
    first_seen: DateTime<Utc>,
    last_seen: DateTime<Utc>,
    replay_start_ms: Option<i64>,
    replay_end_ms: Option<i64>,
    chunk_count: usize,
    event_count: usize,
    first_url: Option<String>,
    last_url: Option<String>,
}

impl SessionAccumulator {
    fn new(session_id: String, row: &ReplaySnapshotRow) -> Self {
        Self {
            session_id,
            distinct_id: row.distinct_id.clone(),
            api_key: row.api_key.clone(),
            first_seen: row.created_at,
            last_seen: row.created_at,
            replay_start_ms: None,
            replay_end_ms: None,
            chunk_count: 0,
            event_count: 0,
            first_url: None,
            last_url: None,
        }
    }

    fn add(&mut self, row: ReplaySnapshotRow, stats: ReplayEventStats) {
        self.first_seen = self.first_seen.min(row.created_at);
        self.last_seen = self.last_seen.max(row.created_at);
        self.chunk_count += 1;
        self.event_count += stats.event_count;
        if self.api_key.is_none() {
            self.api_key = row.api_key;
        }
        if stats.first_url.is_some()
            && (self.first_url.is_none() || stats.start_ms <= self.replay_start_ms)
        {
            self.first_url = stats.first_url;
        }
        if stats.last_url.is_some()
            && (self.last_url.is_none() || stats.end_ms >= self.replay_end_ms)
        {
            self.last_url = stats.last_url;
        }
        self.replay_start_ms = min_optional_i64(self.replay_start_ms, stats.start_ms);
        self.replay_end_ms = max_optional_i64(self.replay_end_ms, stats.end_ms);
    }

    fn finish(self) -> ReplaySessionSummary {
        let duration_ms = match (self.replay_start_ms, self.replay_end_ms) {
            (Some(start), Some(end)) => end.saturating_sub(start),
            _ => self
                .last_seen
                .signed_duration_since(self.first_seen)
                .num_milliseconds()
                .max(0),
        };
        ReplaySessionSummary {
            session_id: self.session_id,
            distinct_id: self.distinct_id,
            api_key: self.api_key,
            first_seen: self.first_seen,
            last_seen: self.last_seen,
            duration_ms,
            replay_start_ms: self.replay_start_ms,
            chunk_count: self.chunk_count,
            event_count: self.event_count,
            first_url: self.first_url,
            last_url: self.last_url,
        }
    }
}

fn min_optional_i64(left: Option<i64>, right: Option<i64>) -> Option<i64> {
    match (left, right) {
        (Some(left), Some(right)) => Some(left.min(right)),
        (Some(left), None) => Some(left),
        (None, Some(right)) => Some(right),
        (None, None) => None,
    }
}

fn max_optional_i64(left: Option<i64>, right: Option<i64>) -> Option<i64> {
    match (left, right) {
        (Some(left), Some(right)) => Some(left.max(right)),
        (Some(left), None) => Some(left),
        (None, Some(right)) => Some(right),
        (None, None) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn row(uuid: &str, session_id: &str, distinct_id: &str, timestamp: i64) -> ReplaySnapshotRow {
        ReplaySnapshotRow {
            uuid: uuid.to_string(),
            event: Some("$snapshot".to_string()),
            distinct_id: distinct_id.to_string(),
            created_at: Utc.timestamp_millis_opt(timestamp).unwrap(),
            api_key: Some("phc_test".to_string()),
            properties: json!({
                "session_id": session_id,
                "events": [
                    { "type": 4, "timestamp": timestamp, "data": { "href": "https://app.test/start" } }
                ]
            }),
        }
    }

    fn row_with_events(
        uuid: &str,
        session_id: &str,
        distinct_id: &str,
        events: Vec<Value>,
    ) -> ReplaySnapshotRow {
        ReplaySnapshotRow {
            uuid: uuid.to_string(),
            event: Some("$snapshot".to_string()),
            distinct_id: distinct_id.to_string(),
            created_at: Utc.timestamp_millis_opt(1_000).unwrap(),
            api_key: Some("phc_test".to_string()),
            properties: json!({
                "session_id": session_id,
                "events": events,
            }),
        }
    }

    fn snapshot_items_row(
        uuid: &str,
        session_id: &str,
        distinct_id: &str,
        events: Vec<Value>,
    ) -> ReplaySnapshotRow {
        ReplaySnapshotRow {
            uuid: uuid.to_string(),
            event: Some("$snapshot_items".to_string()),
            distinct_id: distinct_id.to_string(),
            created_at: Utc.timestamp_millis_opt(1_000).unwrap(),
            api_key: Some("phc_test".to_string()),
            properties: json!({
                "$session_id": session_id,
                "$snapshot_items": events,
            }),
        }
    }

    fn event_row(
        uuid: &str,
        event: &str,
        session_id: &str,
        distinct_id: &str,
        timestamp: i64,
    ) -> ReplayEventRow {
        ReplayEventRow {
            uuid: uuid.to_string(),
            event: event.to_string(),
            distinct_id: distinct_id.to_string(),
            created_at: Utc.timestamp_millis_opt(timestamp).unwrap(),
            occurred_at: Utc.timestamp_millis_opt(timestamp).unwrap(),
            recording_available: true,
            api_key: Some("phc_test".to_string()),
            properties: json!({
                "$session_id": session_id,
                "$current_url": "https://app.test/pricing",
            }),
        }
    }

    #[test]
    fn builds_filtered_snapshot_sql_with_escaped_literals() {
        let sql = build_snapshot_rows_sql(
            "default.hogflare_events",
            &ReplaySessionsQuery {
                api_key: Some("phc_o'hare".to_string()),
                distinct_id: Some("user-1".to_string()),
                session_id: None,
                url: None,
                event_name: None,
                date_from: None,
                date_to: None,
                min_duration_secs: None,
                max_duration_secs: None,
                min_events: None,
                max_events: None,
                limit: None,
            },
            100,
        );

        assert!(sql.contains("api_key = 'phc_o''hare' and distinct_id = 'user-1'"));
        assert!(sql.ends_with("order by created_at desc, uuid desc limit 100"));
    }

    #[test]
    fn builds_filtered_event_sql_with_date_range() {
        let sql = build_event_rows_sql(
            "default.hogflare_events",
            &ReplayEventsQuery {
                api_key: Some("phc_test".to_string()),
                distinct_id: Some("user-1".to_string()),
                session_id: None,
                event_name: Some("Checkout Started".to_string()),
                url: None,
                date_from: Some("2026-05-22T00:00:00Z".to_string()),
                date_to: Some("2026-05-23T00:00:00Z".to_string()),
                limit: None,
            },
            50,
        );

        assert!(sql.contains("event = 'Checkout Started'"));
        assert!(sql.contains("coalesce(timestamp, created_at) >= '2026-05-22T00:00:00Z'"));
        assert!(sql.ends_with("order by coalesce(timestamp, created_at) desc, uuid desc limit 50"));
    }

    #[test]
    fn extracts_sessions_from_rows() {
        let response = build_sessions_response(
            vec![
                row("chunk-2", "session-a", "user-a", 2_000),
                row("chunk-1", "session-a", "user-a", 1_000),
                row("chunk-3", "session-b", "user-b", 3_000),
            ],
            10,
        );

        assert_eq!(response.sessions.len(), 2);
        assert_eq!(response.sessions[0].session_id, "session-b");
        assert_eq!(response.sessions[1].session_id, "session-a");
        assert_eq!(response.sessions[1].chunk_count, 2);
        assert_eq!(response.sessions[1].event_count, 2);
        assert_eq!(
            response.sessions[1].first_url.as_deref(),
            Some("https://app.test/start")
        );
    }

    #[test]
    fn applies_session_summary_filters() {
        let mut response = build_sessions_response(
            vec![
                row("chunk-2", "session-a", "user-a", 2_000),
                row("chunk-1", "session-a", "user-a", 1_000),
                row("chunk-3", "session-b", "user-b", 3_000),
            ],
            10,
        );

        apply_session_summary_filters(
            &mut response.sessions,
            &ReplaySessionsQuery {
                api_key: None,
                distinct_id: None,
                session_id: None,
                url: Some("app.test/start".to_string()),
                event_name: None,
                date_from: None,
                date_to: None,
                min_duration_secs: Some(1),
                max_duration_secs: Some(1),
                min_events: Some(2),
                max_events: Some(2),
                limit: None,
            },
        );

        assert_eq!(response.sessions.len(), 1);
        assert_eq!(response.sessions[0].session_id, "session-a");
    }

    #[test]
    fn extracts_sorted_rrweb_events_from_session_chunks() {
        let response = build_session_events_response(
            "session-a",
            vec![
                row("chunk-2", "session-a", "user-a", 2_000),
                row("chunk-1", "session-a", "user-a", 1_000),
                row("chunk-other", "session-b", "user-b", 500),
            ],
            None,
        )
        .unwrap();

        assert_eq!(response.session.session_id, "session-a");
        assert_eq!(response.chunks.len(), 2);
        assert_eq!(response.events.len(), 2);
        assert_eq!(response.activity.len(), 2);
        assert_eq!(response.replay_start_ms, Some(1_000));
        assert_eq!(response.replay_end_ms, Some(2_000));
        assert_eq!(response.events[0]["timestamp"], 1_000);
        assert_eq!(response.events[1]["timestamp"], 2_000);
    }

    #[test]
    fn extracts_normalized_snapshot_items_rows() {
        let response = build_session_events_response(
            "session-normalized",
            vec![snapshot_items_row(
                "chunk-normalized",
                "session-normalized",
                "user-normalized",
                vec![json!({ "type": 4, "timestamp": 1_500, "data": { "href": "https://app.test/pricing" } })],
            )],
            None,
        )
        .unwrap();

        assert_eq!(response.session.session_id, "session-normalized");
        assert_eq!(response.availability, "incomplete");
        assert_eq!(response.session.event_count, 1);
        assert_eq!(response.events.len(), 1);
        assert_eq!(response.events[0]["timestamp"], 1_500);
        assert_eq!(
            response.session.first_url.as_deref(),
            Some("https://app.test/pricing")
        );
    }

    #[test]
    fn builds_event_response_without_raw_properties() {
        let response = build_events_response(
            vec![ReplayEventRow {
                uuid: "event-1".to_string(),
                event: "Checkout Started".to_string(),
                distinct_id: "user-a".to_string(),
                created_at: Utc.timestamp_millis_opt(2_000).unwrap(),
                occurred_at: Utc.timestamp_millis_opt(2_000).unwrap(),
                recording_available: true,
                api_key: Some("phc_test".to_string()),
                properties: json!({
                    "$session_id": "session-a",
                    "$current_url": "https://app.test/checkout",
                    "plan": "pro",
                    "nested": { "ignored": true }
                }),
            }],
            10,
        );

        assert_eq!(response.events.len(), 1);
        assert_eq!(response.events[0].session_id.as_deref(), Some("session-a"));
        assert_eq!(
            response.events[0].url.as_deref(),
            Some("https://app.test/checkout")
        );
        assert!(response.events[0]
            .properties
            .iter()
            .any(|property| property.key == "plan" && property.value == "pro"));
        assert!(!response.events[0]
            .properties
            .iter()
            .any(|property| property.key == "nested"));
    }

    #[test]
    fn classifies_funnel_sessions() {
        let response = build_funnel_response(
            vec![
                event_row("a1", "Viewed Pricing", "converted", "user-a", 1_000),
                event_row("a2", "Checkout Started", "converted", "user-a", 2_000),
                event_row("a3", "Paid", "converted", "user-a", 3_000),
                event_row("b1", "Viewed Pricing", "stuck", "user-b", 4_000),
                event_row("b2", "Viewed Pricing", "stuck", "user-b", 5_000),
                event_row("c1", "Viewed Pricing", "dropped", "user-c", 6_000),
                event_row("d1", "Signed Up", "ignored", "user-d", 7_000),
            ],
            vec![
                "Viewed Pricing".to_string(),
                "Checkout Started".to_string(),
                "Paid".to_string(),
            ],
            10,
        );

        assert_eq!(response.sessions.len(), 3);
        let converted = response
            .sessions
            .iter()
            .find(|session| session.session_id.as_deref() == Some("converted"))
            .unwrap();
        assert_eq!(converted.status, "converted");
        assert_eq!(converted.completed_steps, 3);
        assert_eq!(converted.drop_off_step, None);

        let stuck = response
            .sessions
            .iter()
            .find(|session| session.session_id.as_deref() == Some("stuck"))
            .unwrap();
        assert_eq!(stuck.status, "stuck");
        assert_eq!(stuck.completed_steps, 1);
        assert_eq!(stuck.drop_off_step.as_deref(), Some("Checkout Started"));

        let dropped = response
            .sessions
            .iter()
            .find(|session| session.session_id.as_deref() == Some("dropped"))
            .unwrap();
        assert_eq!(dropped.status, "dropped");
        assert_eq!(dropped.completed_steps, 1);
    }

    #[test]
    fn computes_friction_signals_from_rrweb_events() {
        let response = build_friction_response(
            vec![row_with_events(
                "chunk-friction",
                "session-friction",
                "user-friction",
                vec![
                    json!({ "type": 4, "timestamp": 1_000, "data": { "href": "https://app.test/pricing" } }),
                    json!({ "type": 3, "timestamp": 1_100, "data": { "source": 2, "type": 2, "x": 42, "y": 52 } }),
                    json!({ "type": 3, "timestamp": 1_700, "data": { "source": 2, "type": 2, "x": 44, "y": 50 } }),
                    json!({ "type": 3, "timestamp": 2_200, "data": { "source": 2, "type": 2, "x": 43, "y": 51 } }),
                    json!({ "type": 3, "timestamp": 3_000, "data": { "source": 5 } }),
                    json!({ "type": 3, "timestamp": 3_700, "data": { "source": 5 } }),
                    json!({ "type": 3, "timestamp": 4_200, "data": { "source": 5 } }),
                    json!({ "type": 3, "timestamp": 40_000, "data": { "source": 3, "x": 0, "y": 1_600 } }),
                    json!({ "type": 4, "timestamp": 45_000, "data": { "href": "https://app.test/help" } }),
                    json!({ "type": 4, "timestamp": 46_000, "data": { "href": "https://app.test/pricing" } }),
                    json!({ "type": 4, "timestamp": 47_000, "data": { "href": "https://app.test/help" } }),
                ],
            )],
            None,
            10,
        );

        assert_eq!(response.sessions.len(), 1);
        let kinds = response.sessions[0]
            .signals
            .iter()
            .map(|signal| signal.kind.as_str())
            .collect::<HashSet<_>>();
        assert!(kinds.contains("rage_click"));
        assert!(kinds.contains("form_thrash"));
        assert!(kinds.contains("long_idle"));
        assert!(kinds.contains("repeated_navigation"));
        assert!(kinds.contains("missed_cta"));
        assert!(response.sessions[0].score >= 10);
    }

    #[test]
    fn builds_person_journey_without_raw_event_properties() {
        let sessions =
            build_sessions_response(vec![row("chunk-1", "session-a", "user-a", 1_000)], 10)
                .sessions;
        let events = build_events_response(
            vec![ReplayEventRow {
                uuid: "event-1".to_string(),
                event: "Checkout Started".to_string(),
                distinct_id: "user-a".to_string(),
                created_at: Utc.timestamp_millis_opt(2_000).unwrap(),
                occurred_at: Utc.timestamp_millis_opt(2_000).unwrap(),
                recording_available: true,
                api_key: Some("phc_test".to_string()),
                properties: json!({
                    "$session_id": "session-a",
                    "$current_url": "https://app.test/checkout",
                    "plan": "pro",
                    "raw_object": { "hidden": true }
                }),
            }],
            10,
        )
        .events;

        let response =
            build_person_journey_response(Some("user-a".to_string()), sessions, events, 10);

        assert_eq!(response.distinct_id.as_deref(), Some("user-a"));
        assert_eq!(response.sessions.len(), 1);
        assert_eq!(response.events.len(), 1);
        assert_eq!(response.timeline.len(), 2);
        assert!(response
            .timeline
            .iter()
            .any(|item| item.kind == "event" && item.detail.contains("plan=pro")));
        assert!(!response
            .timeline
            .iter()
            .any(|item| item.detail.contains("raw_object")));
    }

    #[tokio::test]
    async fn strips_legacy_diagnostics_without_losing_session_lookup_metadata() {
        let chunk = BASE64_STANDARD.encode(br#"[{"type":4,"timestamp":1,"data":{}},{"type":6,"timestamp":2,"data":{"plugin":"rrweb/console@1","payload":{"level":"error","payload":["secret"]}}}]"#);
        let mut properties = json!({
            "data":{"chunk":chunk, "sessionId":"legacy", "metadata":{"distinct_id":"buyer"}}
        });
        let mut policy = crate::replay_controls::IngestPolicy::new(
            &crate::flag_control::FlagControl::Deployment,
        );
        assert!(policy.keep("$snapshot", Some(&mut properties)).await);
        assert_eq!(properties["data"]["sessionId"], "legacy");
        assert_eq!(properties["data"]["metadata"]["distinct_id"], "buyer");
        assert_eq!(
            extract_rrweb_events(&properties).unwrap().events,
            vec![json!({"type":4,"timestamp":1,"data":{}})]
        );
        assert!(properties.get("$snapshot_items").is_none());
    }

    #[test]
    fn extracts_events_from_base64_gzip_chunk() {
        let encoded = {
            use flate2::{write::GzEncoder, Compression};
            use std::io::Write;

            let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
            encoder
                .write_all(br#"[{"type":4,"timestamp":1000,"data":{}}]"#)
                .unwrap();
            BASE64_STANDARD.encode(encoder.finish().unwrap())
        };

        let extracted = extract_rrweb_events(&json!({
            "data": {
                "chunk": encoded,
                "compression": "gzip"
            }
        }))
        .unwrap();

        assert_eq!(extracted.source_shape, "base64-chunk");
        assert_eq!(extracted.events.len(), 1);
        assert_eq!(extracted.events[0]["type"], 4);
    }

    #[test]
    fn serves_decompressed_sdk_snapshot_and_mutations_to_rrweb() {
        use flate2::{write::GzEncoder, Compression};
        use std::io::Write;
        fn binary_string(value: Value) -> String {
            let mut gzip = GzEncoder::new(Vec::new(), Compression::default());
            gzip.write_all(value.to_string().as_bytes()).unwrap();
            gzip.finish().unwrap().into_iter().map(char::from).collect()
        }
        let dom = json!({"node":{"id":1,"type":0}});
        let mutation = json!([{"id":1,"value":"résumé"}]);
        let session = build_session_events_response("s", vec![snapshot_items_row("chunk", "s", "person", vec![
            json!({"type":2,"timestamp":1000,"cv":"2024-10","data":binary_string(dom.clone())}),
            json!({"type":3,"timestamp":1100,"cv":"2024-10","data":{"source":0,"texts":binary_string(mutation.clone()),"adds":binary_string(json!([]))}}),
        ])], None).unwrap();
        assert_eq!(session.events[0]["data"], dom);
        assert_eq!(session.events[1]["data"]["texts"], mutation);
        assert_eq!(session.events[1]["data"]["adds"], json!([]));
        assert!(session.events.iter().all(|event| event.get("cv").is_none()));
        assert_eq!(session.availability, "playable");
    }

    #[test]
    fn reads_rows_from_common_r2_sql_response_shapes() {
        let row = json!({
            "uuid": "row-1",
            "distinct_id": "user-1",
            "created_at": "2026-05-22T10:00:00Z",
            "properties": "{}"
        });

        assert_eq!(
            rows_from_r2_sql_response(json!({ "result": { "rows": [row.clone()] } })).unwrap(),
            vec![row.clone()]
        );
        assert_eq!(
            rows_from_r2_sql_response(json!({ "data": [row.clone()] })).unwrap(),
            vec![row]
        );
    }

    #[test]
    fn validates_table_identifier() {
        assert!(validate_sql_identifier("default.hogflare_events").is_ok());
        assert!(validate_sql_identifier("default.hogflare_events;drop").is_err());
    }
}

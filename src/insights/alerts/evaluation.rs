use chrono::{DateTime, Duration, Utc};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::product_analytics::{ProductAnalyticsClient, ProductAnalyticsQuery};

use super::{Observation, ObservationState, RuleSpec, SavedInsight, Window};

pub(super) fn maturity_lag(insight: &SavedInsight) -> Option<Duration> {
    match insight.query.get("kind").map(String::as_str) {
        None | Some("trend") => Some(Duration::zero()),
        Some("funnel") => funnel_definition(insight).ok().map(|(_, window)| window),
        _ => None,
    }
}

fn funnel_definition(insight: &SavedInsight) -> Result<(Value, Duration), ()> {
    let definition: Value =
        serde_json::from_str(insight.query.get("definition").ok_or(())?).map_err(|_| ())?;
    let window_hours = match definition.get("window_hours") {
        Some(value) => value
            .as_i64()
            .or_else(|| value.as_str()?.parse().ok())
            .ok_or(())?,
        None => 24,
    };
    if !definition.is_object() || !(1..=24 * 90).contains(&window_hours) {
        return Err(());
    }
    Ok((definition, Duration::hours(window_hours)))
}

#[derive(Clone, Copy)]
pub(super) enum Source {
    Fresh(DateTime<Utc>),
    Stale(Option<DateTime<Utc>>),
    Unavailable,
}

pub(super) async fn freshness(
    client: Option<&ProductAnalyticsClient>,
    project: &str,
    team_id: Option<i64>,
    now: DateTime<Utc>,
    max_age: Duration,
) -> Source {
    #[derive(Deserialize)]
    struct Reading {
        latest_ingested_at: Option<DateTime<Utc>>,
    }

    let Some(client) = client else {
        return Source::Unavailable;
    };
    let payload = json!({"operation":"insight_alert_source", "api_key":project, "team_id":team_id, "as_of":now});
    match execute(client, payload)
        .await
        .and_then(|value| serde_json::from_value::<Reading>(value).map_err(|_| ()))
    {
        Ok(Reading {
            latest_ingested_at: Some(latest),
        }) if latest <= now && now - latest <= max_age => Source::Fresh(latest),
        Ok(Reading { latest_ingested_at }) => Source::Stale(latest_ingested_at),
        Err(()) => Source::Unavailable,
    }
}

pub(super) async fn observe(
    client: Option<&ProductAnalyticsClient>,
    project: &str,
    team_id: Option<i64>,
    insight: &SavedInsight,
    spec: &RuleSpec,
    window: Window,
    source: Source,
    now: DateTime<Utc>,
) -> Observation {
    let mut observation = Observation {
        evaluated_at: now,
        window,
        latest_ingested_at: None,
        current: None,
        previous: None,
        value: None,
        state: ObservationState::SourceUnavailable,
    };
    let Some(maturity_lag) = maturity_lag(insight) else {
        return observation;
    };
    match source {
        Source::Fresh(latest) if latest >= window.end + maturity_lag => {
            observation.latest_ingested_at = Some(latest)
        }
        Source::Fresh(latest) => {
            observation.latest_ingested_at = Some(latest);
            observation.state = ObservationState::StaleSource;
            return observation;
        }
        Source::Stale(latest) => {
            observation.latest_ingested_at = latest;
            observation.state = ObservationState::StaleSource;
            return observation;
        }
        Source::Unavailable => return observation,
    }
    let Some(client) = client else {
        return observation;
    };
    let Ok(current) = measure(client, project, team_id, insight, window).await else {
        return observation;
    };
    observation.current = current;
    observation.state = ObservationState::ValueUnavailable;
    let Some(current) = current else {
        return observation;
    };
    let value = if spec.operator.compares_periods() {
        let Ok(previous) = measure(client, project, team_id, insight, window.previous()).await
        else {
            observation.state = ObservationState::SourceUnavailable;
            return observation;
        };
        observation.previous = previous;
        let Some(previous) = previous.filter(|value| *value > 0.0) else {
            return observation;
        };
        (current - previous) / previous * 100.0
    } else {
        current
    };
    if value.is_finite() {
        observation.value = Some(value);
        observation.state = if spec.operator.matches(value, spec.threshold) {
            ObservationState::Breached
        } else {
            ObservationState::Clear
        };
    }
    observation
}

async fn measure(
    client: &ProductAnalyticsClient,
    project: &str,
    team_id: Option<i64>,
    insight: &SavedInsight,
    window: Window,
) -> Result<Option<f64>, ()> {
    if insight
        .query
        .get("kind")
        .is_some_and(|kind| kind == "funnel")
    {
        #[derive(Deserialize)]
        struct FunnelReading {
            entered: u64,
            conversion_rate: Option<f64>,
        }

        let (mut definition, maturity_lag) = funnel_definition(insight)?;
        // Breakdown rows do not constrain the overall funnel conversion rate.
        definition
            .as_object_mut()
            .ok_or(())?
            .remove("breakdown_property");
        let payload = json!({"operation":"product_funnel", "panel":"summary", "api_key":project,
            "team_id":team_id, "definition":definition, "date_from":window.start, "date_to":window.end,
            "as_of":window.end + maturity_lag});
        let reading: FunnelReading =
            serde_json::from_value(execute(client, payload).await?).map_err(|_| ())?;
        if reading.entered == 0 {
            return Ok(None);
        }
        let fraction = reading
            .conversion_rate
            .filter(|value| (0.0..=1.0).contains(value))
            .ok_or(())?;
        return Ok(Some(fraction * 100.0));
    }
    #[derive(Deserialize)]
    struct Reading {
        value: Option<f64>,
    }

    // Retain the insight's filters and measure. Alert windows supply their own dates and
    // evaluate the whole period as a scalar, including for distinct people and averages.
    let saved = serde_urlencoded::to_string(&insight.query).map_err(|_| ())?;
    let mut query: ProductAnalyticsQuery = serde_urlencoded::from_str(&saved).map_err(|_| ())?;
    query.date_from = Some(window.start.to_rfc3339());
    query.date_to = Some(window.end.to_rfc3339());
    query.api_key = Some(project.to_owned());
    query.compare_previous = None;
    query.breakdown_property = None;
    let mut payload = serde_json::to_value(query).map_err(|_| ())?;
    payload["operation"] = json!("insight_alert_value");
    let reading: Reading =
        serde_json::from_value(execute(client, payload).await?).map_err(|_| ())?;
    Ok(reading.value.filter(|value| value.is_finite()))
}

async fn execute(client: &ProductAnalyticsClient, payload: Value) -> Result<Value, ()> {
    let request = client.execute(payload);
    let timeout = std::time::Duration::from_secs(45);
    #[cfg(not(target_arch = "wasm32"))]
    let result = tokio::time::timeout(timeout, request)
        .await
        .map_err(|_| ())?;
    #[cfg(target_arch = "wasm32")]
    let result = {
        use futures_util::{
            future::{select, Either},
            pin_mut,
        };
        let delay = worker::Delay::from(timeout);
        pin_mut!(request, delay);
        match select(request, delay).await {
            Either::Left((result, _)) => result,
            Either::Right(_) => return Err(()),
        }
    };
    result.map_err(|_| ())
}

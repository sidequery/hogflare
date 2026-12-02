use std::collections::{BTreeMap, VecDeque};

use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub(super) const POLL_INTERVAL: Duration = Duration::minutes(5);
const WORK_LEASE: Duration = Duration::minutes(4);
const MAX_PROJECT_RULES: usize = 50;
const MAX_INSIGHT_RULES: usize = 10;
const MAX_UNDELIVERED: usize = 16;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Operator {
    Above,
    Below,
    IncreasePercent,
    DecreasePercent,
}

impl Operator {
    pub(super) fn compares_periods(self) -> bool {
        matches!(self, Self::IncreasePercent | Self::DecreasePercent)
    }

    pub(super) fn matches(self, value: f64, threshold: f64) -> bool {
        match self {
            Self::Above => value > threshold,
            Self::Below => value < threshold,
            Self::IncreasePercent => value >= threshold,
            Self::DecreasePercent => value <= -threshold,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Period {
    Hour,
    Day,
}

impl Period {
    fn duration(self) -> Duration {
        match self {
            Self::Hour => Duration::hours(1),
            Self::Day => Duration::days(1),
        }
    }

    pub(super) fn window(self, now: DateTime<Utc>, settle: Duration) -> Window {
        let step = self.duration().num_seconds();
        let end = (now - settle).timestamp().div_euclid(step) * step;
        let end =
            DateTime::from_timestamp(end, 0).expect("an aligned alert window is representable");
        Window {
            start: end - self.duration(),
            end,
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub(super) struct Window {
    pub(super) start: DateTime<Utc>,
    pub(super) end: DateTime<Utc>,
}

impl Window {
    pub(super) fn previous(self) -> Self {
        Self {
            start: self.start - (self.end - self.start),
            end: self.start,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::insights) struct RuleSpec {
    pub(super) name: String,
    pub(super) period: Period,
    pub(super) operator: Operator,
    pub(super) threshold: f64,
    pub(super) enabled: bool,
}

impl RuleSpec {
    pub(super) fn validate(&mut self) -> Result<(), &'static str> {
        self.name = self.name.trim().to_owned();
        if self.name.is_empty() || self.name.chars().count() > 120 {
            return Err("Use an alert name between 1 and 120 characters.");
        }
        if !self.threshold.is_finite()
            || (self.operator.compares_periods() && self.threshold <= 0.0)
        {
            return Err("Use a finite threshold and a positive percentage for period changes.");
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(in crate::insights) struct Rule {
    pub(super) id: Uuid,
    pub(super) insight_id: String,
    pub(super) revision: u32,
    pub(super) spec: RuleSpec,
    pub(super) observation: Option<Observation>,
    pub(super) condition_met: Option<bool>,
    pub(super) last_delivered_at: Option<DateTime<Utc>>,
    pub(super) pending_deliveries: usize,
    pub(super) retry_at: Option<DateTime<Utc>>,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub(in crate::insights) struct Observation {
    pub(super) evaluated_at: DateTime<Utc>,
    pub(super) window: Window,
    pub(super) latest_ingested_at: Option<DateTime<Utc>>,
    pub(super) current: Option<f64>,
    pub(super) previous: Option<f64>,
    pub(super) value: Option<f64>,
    pub(super) state: ObservationState,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum ObservationState {
    Clear,
    Breached,
    StaleSource,
    SourceUnavailable,
    ValueUnavailable,
}

impl ObservationState {
    fn condition_met(self) -> Option<bool> {
        match self {
            Self::Clear => Some(false),
            Self::Breached => Some(true),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Transition {
    Breach,
    Recovery,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct Notification {
    pub(super) event_id: Uuid,
    schema_version: u8,
    event: Transition,
    alert_id: Uuid,
    rule_revision: u32,
    rule_name: String,
    insight_id: String,
    insight_name: String,
    insight_url: String,
    operator: Operator,
    threshold: f64,
    observation: Observation,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Delivery {
    notification: Notification,
    attempt: u8,
    due_at: DateTime<Utc>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) enum Work {
    Evaluate { spec: RuleSpec, window: Window },
    Deliver(Notification),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(in crate::insights) struct Claim {
    pub(super) token: Uuid,
    pub(super) alert_id: Uuid,
    pub(super) insight_id: String,
    pub(super) work: Work,
}

#[derive(Debug, Serialize, Deserialize)]
pub(in crate::insights) enum Completion {
    Evaluate {
        observation: Observation,
        insight_name: String,
        insight_url: String,
    },
    Deliver {
        sent: bool,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Lease {
    token: Uuid,
    expires_at: DateTime<Utc>,
}

#[derive(Debug, Serialize, Deserialize)]
struct Entry {
    rule: Rule,
    maturity_secs: i64,
    next_check: DateTime<Utc>,
    last_healthy_end: Option<DateTime<Utc>>,
    pending: VecDeque<Delivery>,
    evaluation: Option<Lease>,
    delivery: Option<Lease>,
}

impl Entry {
    fn status(&self) -> Rule {
        Rule {
            pending_deliveries: self.pending.len(),
            retry_at: self
                .pending
                .front()
                .filter(|entry| entry.attempt > 0)
                .map(|entry| entry.due_at),
            ..self.rule.clone()
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub(in crate::insights) enum Action {
    List {
        insight_id: String,
    },
    Write {
        insight_id: String,
        alert_id: Uuid,
        expected: Option<u32>,
        spec: RuleSpec,
        maturity_secs: i64,
        now: DateTime<Utc>,
    },
    Delete {
        insight_id: String,
        alert_id: Uuid,
        revision: u32,
    },
    Claim {
        now: DateTime<Utc>,
        settle_secs: i64,
    },
    Complete {
        claim: Claim,
        now: DateTime<Utc>,
        settle_secs: i64,
        result: Completion,
    },
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "result", content = "data")]
pub(in crate::insights) enum Reply {
    List(Vec<Rule>),
    Rule(Rule),
    Claim(Box<Claim>),
    Done,
    Missing,
    Conflict,
    Limit,
}

#[derive(Default, Serialize, Deserialize)]
pub(in crate::insights) struct Book(BTreeMap<Uuid, Entry>);

impl Book {
    pub(in crate::insights) fn apply(&mut self, action: Action) -> (Reply, bool) {
        let reply = match action {
            Action::List { insight_id } => {
                let rules = self
                    .0
                    .values()
                    .filter(|entry| entry.rule.insight_id == insight_id)
                    .map(Entry::status)
                    .collect();
                return (Reply::List(rules), false);
            }
            Action::Write {
                insight_id,
                alert_id,
                expected,
                spec,
                maturity_secs,
                now,
            } => {
                if let Some(entry) = self.0.get_mut(&alert_id) {
                    if entry.rule.insight_id != insight_id {
                        return (Reply::Missing, false);
                    }
                    if expected != Some(entry.rule.revision) {
                        return (Reply::Conflict, false);
                    }
                    let Some(next_revision) = entry.rule.revision.checked_add(1) else {
                        return (Reply::Conflict, false);
                    };
                    let old = &entry.rule.spec;
                    if old.period != spec.period
                        || old.operator != spec.operator
                        || old.threshold != spec.threshold
                    {
                        entry.rule.observation = None;
                        entry.rule.condition_met = None;
                        entry.last_healthy_end = None;
                        entry.next_check = now;
                    } else if !old.enabled && spec.enabled {
                        entry.next_check = now;
                    }
                    entry.rule.revision = next_revision;
                    entry.rule.spec = spec;
                    entry.maturity_secs = maturity_secs;
                    // A query acquired before this edit may still finish, but its result is fenced out.
                    entry.evaluation = None;
                    Reply::Rule(entry.status())
                } else {
                    if expected.is_some() {
                        return (Reply::Missing, false);
                    }
                    if self.0.len() >= MAX_PROJECT_RULES
                        || self
                            .0
                            .values()
                            .filter(|entry| entry.rule.insight_id == insight_id)
                            .count()
                            >= MAX_INSIGHT_RULES
                    {
                        return (Reply::Limit, false);
                    }
                    let rule = Rule {
                        id: alert_id,
                        insight_id,
                        revision: 1,
                        spec,
                        observation: None,
                        condition_met: None,
                        last_delivered_at: None,
                        pending_deliveries: 0,
                        retry_at: None,
                    };
                    self.0.insert(
                        alert_id,
                        Entry {
                            rule: rule.clone(),
                            maturity_secs,
                            next_check: now,
                            last_healthy_end: None,
                            pending: VecDeque::new(),
                            evaluation: None,
                            delivery: None,
                        },
                    );
                    Reply::Rule(rule)
                }
            }
            Action::Delete {
                insight_id,
                alert_id,
                revision,
            } => {
                let Some(entry) = self
                    .0
                    .get(&alert_id)
                    .filter(|entry| entry.rule.insight_id == insight_id)
                else {
                    return (Reply::Missing, false);
                };
                if entry.rule.revision != revision {
                    return (Reply::Conflict, false);
                }
                self.0.remove(&alert_id);
                Reply::Done
            }
            Action::Claim { now, settle_secs } => {
                return match self.claim(now, Duration::seconds(settle_secs)) {
                    Some(claim) => (Reply::Claim(Box::new(claim)), true),
                    None => (Reply::Done, false),
                };
            }
            Action::Complete {
                claim,
                now,
                settle_secs,
                result,
            } => {
                return (
                    Reply::Done,
                    self.complete(claim, now, Duration::seconds(settle_secs), result),
                );
            }
        };
        (reply, true)
    }

    fn claim(&mut self, now: DateTime<Utc>, settle: Duration) -> Option<Claim> {
        let free = |lease: Option<&Lease>| lease.is_none_or(|lease| lease.expires_at <= now);
        let (alert_id, deliver, _) = self
            .0
            .iter()
            .flat_map(|(id, entry)| {
                let evaluation = (entry.rule.spec.enabled
                    && entry.pending.len() < MAX_UNDELIVERED
                    && free(entry.evaluation.as_ref()))
                .then_some((*id, false, entry.next_check));
                let delivery = entry
                    .pending
                    .front()
                    .filter(|_| free(entry.delivery.as_ref()))
                    .map(|entry| (*id, true, entry.due_at));
                evaluation.into_iter().chain(delivery)
            })
            .filter(|(_, _, due)| *due <= now)
            .min_by_key(|(_, deliver, due)| (*due, !*deliver))?;
        let entry = self.0.get_mut(&alert_id)?;
        let token = Uuid::new_v4();
        let lease = Lease {
            token,
            expires_at: now + WORK_LEASE,
        };
        let work = if deliver {
            entry.delivery = Some(lease);
            Work::Deliver(entry.pending.front()?.notification.clone())
        } else {
            entry.evaluation = Some(lease);
            let spec = entry.rule.spec.clone();
            Work::Evaluate {
                window: spec
                    .period
                    .window(now, settle + Duration::seconds(entry.maturity_secs)),
                spec,
            }
        };
        Some(Claim {
            token,
            alert_id,
            insight_id: entry.rule.insight_id.clone(),
            work,
        })
    }

    fn complete(
        &mut self,
        claim: Claim,
        now: DateTime<Utc>,
        settle: Duration,
        result: Completion,
    ) -> bool {
        let Some(entry) = self.0.get_mut(&claim.alert_id) else {
            return false;
        };
        let matches = |lease: Option<&Lease>| lease.is_some_and(|lease| lease.token == claim.token);
        match result {
            Completion::Evaluate {
                observation,
                insight_name,
                insight_url,
            } if matches(entry.evaluation.as_ref()) => {
                entry.evaluation = None;
                entry.rule.observation = Some(observation);
                let Some(met) = observation.state.condition_met() else {
                    entry.next_check = now + POLL_INTERVAL;
                    return true;
                };
                let delay = entry.rule.spec.period.duration()
                    + settle
                    + Duration::seconds(entry.maturity_secs);
                if let Some(last_end) = entry
                    .last_healthy_end
                    .filter(|last| *last >= observation.window.end)
                {
                    entry.next_check = last_end + delay;
                    return true;
                }
                entry.last_healthy_end = Some(observation.window.end);
                entry.next_check = observation.window.end + delay;
                let previous = entry.rule.condition_met.replace(met);
                let event = match (previous, met) {
                    (None | Some(false), true) => Transition::Breach,
                    (Some(true), false) => Transition::Recovery,
                    _ => return true,
                };
                let key = format!(
                    "{}:{}",
                    entry.rule.revision,
                    observation.window.end.timestamp()
                );
                let notification = Notification {
                    event_id: Uuid::new_v5(&claim.alert_id, key.as_bytes()),
                    schema_version: 1,
                    event,
                    alert_id: claim.alert_id,
                    rule_revision: entry.rule.revision,
                    rule_name: entry.rule.spec.name.clone(),
                    insight_id: claim.insight_id,
                    insight_name,
                    insight_url,
                    operator: entry.rule.spec.operator,
                    threshold: entry.rule.spec.threshold,
                    observation,
                };
                entry.pending.push_back(Delivery {
                    notification,
                    attempt: 0,
                    due_at: now,
                });
            }
            Completion::Deliver { sent } if matches(entry.delivery.as_ref()) => {
                entry.delivery = None;
                if sent {
                    entry.pending.pop_front();
                    entry.rule.last_delivered_at = Some(now);
                } else if let Some(delivery) = entry.pending.front_mut() {
                    let seconds = (60 * 2_i64.pow(u32::from(delivery.attempt.min(6)))).min(3600);
                    delivery.attempt = delivery.attempt.saturating_add(1);
                    delivery.due_at = now + Duration::seconds(seconds);
                }
            }
            _ => return false,
        }
        true
    }
}

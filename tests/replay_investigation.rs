mod helpers;

use hogflare::replay::{
    ReplayCatalogQuery, ReplayClient, ReplayConfig, ReplayError, ReplayEventsQuery,
    ReplayFunnelQuery, ReplaySessionEventsQuery, ReplaySessionsQuery,
};
use serde_json::json;

#[tokio::test]
async fn older_recording_and_funnel_drilldowns_use_the_scoped_occurrences(
) -> Result<(), Box<dyn std::error::Error>> {
    // Both users have newer chunks than the target, including another
    // recording by A. Two target chunks have identical arrival times.
    let recording = |uuid: &str, session: &str, actor: &str, at: &str, items: serde_json::Value| {
        json!({ "uuid": uuid, "event": "$snapshot_items", "api_key":"project", "distinct_id":actor,
            "created_at":at, "properties":{"$session_id":session, "$snapshot_items":items} })
    };
    let product = |uuid: &str, event: &str, session: &str, at: &str, arrival: &str| {
        json!({ "uuid":uuid, "event":event, "api_key":"project", "distinct_id":"A",
            "timestamp":at, "created_at":arrival, "properties":{"$session_id":session} })
    };
    let arrival = "2026-11-10T10:00:00Z";
    let newer = "2026-11-11T10:00:00Z";
    let start = "2026-11-01T10:00:00Z"
        .parse::<chrono::DateTime<chrono::Utc>>()?
        .timestamp_millis();
    let start_item = json!([{ "type":2, "timestamp":start, "data":{} }]);
    let mut legacy = recording(
        "b",
        "old",
        "identified-A",
        arrival,
        json!([{ "type":3, "timestamp":start + 6000, "data":{"source":3,"y":500} }]),
    );
    legacy["event"] = json!("$snapshot");
    legacy["properties"] = json!({"data":{"metadata":{"sessionId":"old"}, "events":legacy["properties"]["$snapshot_items"]}});
    let mut other_project = recording("x", "old", "A", newer, start_item.clone());
    other_project["api_key"] = json!("other");
    let mut sessionless = product("i", "Refunded", "old", "2026-11-01T10:00:05Z", newer);
    sessionless["properties"] = json!({});
    let rows = json!([
        recording("a", "old", "A", arrival, start_item.clone()),
        legacy,
        recording("c", "new", "A", newer, start_item.clone()),
        recording("d", "other-user", "B", newer, start_item),
        other_project,
        sessionless,
        product("f", "Checkout", "old", "2026-11-01T10:00:01Z", newer),
        product("g", "Paid", "old", "2026-11-01T10:00:04Z", arrival),
        product(
            "h",
            "Checkout",
            "without-recording",
            "2026-11-01T10:00:02Z",
            newer
        ),
    ]);
    let (endpoint, _, stub) =
        helpers::spawn_replay_sql_stub(rows.as_array().unwrap().clone()).await?;
    let config = ReplayConfig::new(
        "a".into(),
        "b".into(),
        "test".into(),
        None,
        Some(2),
        Some(endpoint),
    )?;
    let replay = ReplayClient::new(config)?;
    let unscoped = replay
        .get_session("old", serde_urlencoded::from_str("limit=1")?)
        .await;
    assert!(matches!(unscoped, Err(ReplayError::ProjectRequired)));

    let session = replay
        .get_session(
            "old",
            ReplaySessionEventsQuery {
                api_key: Some("project".into()),
                distinct_id: Some("A".into()),
                at_ms: None,
                event_at: Some("2026-11-01T10:00:04Z".parse()?),
                limit: Some(1),
            },
        )
        .await?;
    assert_eq!(
        session
            .chunks
            .iter()
            .map(|c| c.uuid.as_str())
            .collect::<std::collections::HashSet<_>>(),
        ["a", "b"].into_iter().collect()
    );
    assert_eq!(session.availability, "playable");
    assert_eq!(session.replay_anchor_ms, Some(4000));
    assert_eq!(session.events.len(), 2);
    assert_eq!(
        session
            .product_events
            .iter()
            .map(|e| e.replay_anchor_ms)
            .collect::<Vec<_>>(),
        [1000, 4000]
    );

    let matches = replay
        .list_sessions(ReplaySessionsQuery {
            event_name: Some("Paid".into()),
            api_key: Some("project".into()),
            ..Default::default()
        })
        .await?;
    assert_eq!(matches.sessions.len(), 1);
    assert_eq!(matches.sessions[0].session_id, "old");
    assert_eq!(matches.sessions[0].chunk_count, 2);
    let no_match = replay
        .list_sessions(ReplaySessionsQuery {
            api_key: Some("project".into()),
            event_name: Some("Refunded".into()),
            ..Default::default()
        })
        .await?;
    assert!(no_match.sessions.is_empty());
    let queue = replay
        .list_sessions(ReplaySessionsQuery {
            api_key: Some("project".into()),
            distinct_id: Some("A".into()),
            limit: Some(2),
            ..Default::default()
        })
        .await?;
    assert_eq!(queue.sessions.len(), 2);
    assert_eq!(queue.sessions[0].session_id, "new");
    assert_eq!(
        (
            queue.sessions[1].session_id.as_str(),
            queue.sessions[1].chunk_count
        ),
        ("old", 2)
    );
    let events = replay
        .search_events(ReplayEventsQuery {
            event_name: Some("Checkout".into()),
            api_key: Some("project".into()),
            ..Default::default()
        })
        .await?;
    assert_eq!(events.events.len(), 2);
    for event in events.events {
        assert_eq!(
            event.recording_available,
            event.session_id.as_deref() == Some("old")
        );
    }

    let funnel = replay
        .search_funnel(serde_urlencoded::from_str::<ReplayFunnelQuery>(
            "api_key=project&steps=Checkout,Paid&cohort=dropped&step=2&limit=1",
        )?)
        .await?;
    assert_eq!(funnel.step_counts[0].reached, 2);
    assert_eq!(funnel.step_counts[1].reached, 1);
    assert_eq!(funnel.step_counts[1].dropped, 1);
    assert_eq!(funnel.sessions.len(), 1);
    assert_eq!(
        funnel.sessions[0].session_id.as_deref(),
        Some("without-recording")
    );
    let catalog = replay
        .event_catalog(ReplayCatalogQuery {
            api_key: Some("project".into()),
            search: Some("CHECK".into()),
            limit: Some(5),
        })
        .await?;
    assert_eq!(catalog.events.len(), 1);
    assert_eq!(
        (catalog.events[0].name.as_str(), catalog.events[0].count),
        ("Checkout", 2)
    );
    stub.abort();
    Ok(())
}

#[tokio::test]
async fn funnel_pagination_never_splits_a_session_or_labels_a_partial_period_complete(
) -> Result<(), Box<dyn std::error::Error>> {
    let mut rows = Vec::new();
    for id in 0..101 {
        for event in ["Open", "Buy"] {
            let second = if event == "Open" { "00" } else { "01" };
            rows.push(json!({
                "uuid":format!("{id:03}-{event}"), "event":event, "distinct_id":"user", "api_key":"p",
                "created_at":format!("2025-01-01T00:00:{second}Z"), "properties":{"$session_id":format!("session-{id:03}")}
            }));
        }
    }
    // A long, exact recording also needs an explicit overflow rather than
    // a plausible-looking prefix when a tiny configured page size runs out.
    for id in 0..17 {
        rows.push(json!({
            "uuid":format!("chunk-{id:03}"), "event":"$snapshot", "distinct_id":"user", "api_key":"p",
            "created_at":"2025-01-01T00:00:00Z", "properties":{"session_id":"long","events":[{"type":2,"timestamp":1000,"data":{}}]}
        }));
    }
    let (endpoint, _, stub) = helpers::spawn_replay_sql_stub(rows).await?;
    let config = ReplayConfig::new(
        "a".into(),
        "b".into(),
        "test".into(),
        None,
        None,
        Some(endpoint),
    )?;
    let replay = ReplayClient::new(config)?;
    let query = "api_key=p&steps=Open,Buy&limit=100";
    let first = replay
        .search_funnel(serde_urlencoded::from_str(query)?)
        .await?;
    assert_eq!(first.population.examined_sessions, 100);
    assert_eq!(first.population.next_offset, Some(100));
    assert!(!first.population.complete);
    assert_eq!(first.step_counts[1].reached, 100);
    let mut second_query: ReplayFunnelQuery = serde_urlencoded::from_str(query)?;
    second_query.session_offset = first.population.next_offset;
    second_query.session_as_of = first.population.as_of;
    let second = replay.search_funnel(second_query).await?;
    assert_eq!(second.population.examined_sessions, 1);
    assert!(second.population.next_offset.is_none());
    assert!(!second.population.complete);
    assert_eq!(second.step_counts[1].reached, 1);
    assert!(!first
        .sessions
        .iter()
        .any(|s| s.session_id == second.sessions[0].session_id));
    let detail = replay
        .get_session("long", serde_urlencoded::from_str("api_key=p&limit=1")?)
        .await;
    assert!(matches!(detail, Err(ReplayError::QueryTooLarge(_))));
    stub.abort();
    Ok(())
}

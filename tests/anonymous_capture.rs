#[path = "helpers/mod.rs"]
mod helpers;

use reqwest::Client;
use serde_json::{json, Value};

#[tokio::test]
async fn anonymous_events_do_not_create_or_modify_profiles(
) -> Result<(), Box<dyn std::error::Error>> {
    let (endpoint, mut rows, sink) = helpers::spawn_pipeline_stub().await?;
    let (addr, app) = helpers::spawn_app_with_options_and_debug(
        endpoint,
        None,
        None,
        None,
        None,
        Some("test-read".into()),
    )
    .await?;
    let http = Client::new();
    let base = format!("http://{addr}");
    let event = json!({"event":"visit","distinct_id":"guest","properties":{
        "$process_person_profile":false,"$set":{"plan":"unwanted"},
        "$groups":{"company":"acme"},"$group_set":{"company":{"tier":"gold"}}
    }});
    for (path, body) in [
        ("capture", event.clone()),
        ("e/", event.clone()),
        ("batch", json!({"batch":[event]})),
    ] {
        http.post(format!("{base}/{path}"))
            .json(&body)
            .send()
            .await?
            .error_for_status()?;
        let events = helpers::wait_for_events(&mut rows).await?;
        assert!(events[0]["person_id"].is_null());
        assert!(events[0]["group0"].is_null());
        assert_eq!(events[0]["extra"]["hogflare_person_identified"], false);
    }
    let snapshot: Value = http
        .get(format!("{base}/__debug/person/guest"))
        .header("x-hogflare-debug-token", "test-read")
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert!(snapshot["record"].is_null());
    http.post(format!("{base}/identify"))
        .json(&json!({
            "distinct_id":"member","$anon_distinct_id":"guest","properties":{"plan":"pro"}
        }))
        .send()
        .await?
        .error_for_status()?;
    let known = helpers::wait_for_events(&mut rows).await?;
    http.post(format!("{base}/capture"))
        .json(&event)
        .send()
        .await?
        .error_for_status()?;
    let after = helpers::wait_for_events(&mut rows).await?;
    assert!(known[0]["person_id"].is_string());
    assert_eq!(after[0]["person_id"], known[0]["person_id"]);
    assert_eq!(after[0]["extra"]["hogflare_person_identified"], true);
    assert!(after[0]["person_properties"].is_null());
    let snapshot: Value = http
        .get(format!("{base}/__debug/person/guest"))
        .header("x-hogflare-debug-token", "test-read")
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(snapshot["record"]["properties"]["plan"], "pro");
    helpers::cleanup(app, sink).await;
    Ok(())
}

use reqwest::{Client, StatusCode};
use serde_json::{json, Value};

pub async fn verify(
    client: &Client,
    base: &str,
    project: &str,
    reviewer_password: &str,
    operator_token: &str,
    debug_token: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    const PERSON: &str = "worker-lifecycle-person";
    const ALIAS: &str = "worker-lifecycle-guest";
    client
        .post(format!("{base}/identify"))
        .json(&json!({
            "api_key": project, "distinct_id": PERSON, "properties": {"plan":"fixture"}
        }))
        .send()
        .await?
        .error_for_status()?;
    client
        .post(format!("{base}/alias"))
        .json(&json!({
            "api_key": project, "distinct_id": PERSON, "alias": ALIAS
        }))
        .send()
        .await?
        .error_for_status()?;

    let snapshot: Value = client
        .get(format!("{base}/__debug/person/{PERSON}"))
        .basic_auth("reviewer", Some(reviewer_password))
        .header("x-hogflare-debug-token", debug_token)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let uuid = snapshot["record"]["uuid"]
        .as_str()
        .ok_or("missing person UUID")?;
    let request = |id, action, permitted_project, person_id| {
        client.post(format!("{base}/internal/lifecycle/identity"))
        .basic_auth("reviewer", Some(reviewer_password))
        .header("x-hogflare-lifecycle-token", operator_token)
        .json(&json!({"action":action, "project":permitted_project, "person_id":person_id, "distinct_id":id}))
    };
    let inspect: Value = request(ALIAS, "inspect", project, uuid)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    assert_eq!(inspect["canonical_id"], PERSON);
    assert_eq!(inspect["present"], true);
    assert_eq!(
        request(PERSON, "erase", "phc_other", uuid)
            .send()
            .await?
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        request(
            PERSON,
            "erase",
            project,
            "00000000-0000-4000-8000-000000000000"
        )
        .send()
        .await?
        .status(),
        StatusCode::CONFLICT
    );
    for id in [ALIAS, PERSON] {
        request(id, "erase", project, uuid)
            .send()
            .await?
            .error_for_status()?;
        let again: Value = request(id, "inspect", project, uuid)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        assert_eq!(again["present"], false);
        request(id, "erase", project, uuid)
            .send()
            .await?
            .error_for_status()?;
    }
    Ok(())
}

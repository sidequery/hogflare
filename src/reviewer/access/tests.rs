use super::*;
use crate::{
    feature_flags::FeatureFlagStore,
    groups::{GroupTypeMap, NoopGroupStore},
    persons::NoopPersonStore,
    pipeline::PipelineClient,
    reviewer::ReviewerAccess,
};
use reqwest::{Client, Method, StatusCode};
use serde_json::{json, Value};
use std::{
    io::Write,
    path::Path,
    process::{Command, Stdio},
    sync::Arc,
    time::Duration,
};

const DOMAIN: &str = "test-team.cloudflareaccess.com";
const AUD: &str = "hogflare-app";

fn configure() -> AccessPolicy {
    AccessPolicy::configure(|name| match name {
        "HOGFLARE_ACCESS_TEAM_DOMAIN" => Some(DOMAIN.into()),
        "HOGFLARE_ACCESS_AUD" => Some(AUD.into()),
        "HOGFLARE_ACCESS_PUBLISHERS" => Some("publisher@example.org".into()),
        "HOGFLARE_ACCESS_PUBLISHER_SERVICE_TOKENS" => Some("migration.access".into()),
        _ => None,
    })
    .unwrap()
    .unwrap()
}

#[test]
fn incomplete_or_invalid_access_configuration_fails_closed() {
    for domain in [
        DOMAIN,
        "invalid",
        "other.example.com",
        "https://team.cloudflareaccess.com",
    ] {
        assert!(AccessPolicy::configure(
            |name| (name == "HOGFLARE_ACCESS_TEAM_DOMAIN").then(|| domain.into())
        )
        .is_err());
    }
    assert!(AccessPolicy::configure(
        |name| (name == "HOGFLARE_ACCESS_PUBLISHERS").then(|| "user@example.com".into())
    )
    .is_err());
    assert!(AccessPolicy::configure(|name| match name {
        "HOGFLARE_ACCESS_AUD" => Some(AUD.into()),
        "HOGFLARE_ACCESS_TEAM_DOMAIN" => Some("team.cloudflareaccess.com/path".into()),
        _ => None,
    })
    .is_err());
}

fn signing_key(path: &Path) -> Key {
    let output = Command::new("openssl")
        .args([
            "genpkey",
            "-algorithm",
            "RSA",
            "-pkeyopt",
            "rsa_keygen_bits:2048",
            "-out",
        ])
        .arg(path)
        .output()
        .unwrap();
    assert!(output.status.success());
    let output = Command::new("openssl")
        .args(["rsa", "-noout", "-modulus", "-in"])
        .arg(path)
        .output()
        .unwrap();
    assert!(output.status.success());
    let modulus = std::str::from_utf8(&output.stdout)
        .unwrap()
        .trim()
        .strip_prefix("Modulus=")
        .unwrap();
    Key {
        kid: "test".into(),
        kty: "RSA".into(),
        alg: Some("RS256".into()),
        n: URL_SAFE_NO_PAD.encode(hex::decode(modulus).unwrap()),
        e: "AQAB".into(),
    }
}

fn sign(path: &Path, claims: &Value) -> String {
    let header = URL_SAFE_NO_PAD.encode(br#"{"alg":"RS256","kid":"test"}"#);
    let signed = format!(
        "{header}.{}",
        URL_SAFE_NO_PAD.encode(serde_json::to_vec(claims).unwrap())
    );
    let mut command = Command::new("openssl")
        .args(["dgst", "-sha256", "-sign"])
        .arg(path)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    command
        .stdin
        .take()
        .unwrap()
        .write_all(signed.as_bytes())
        .unwrap();
    let output = command.wait_with_output().unwrap();
    assert!(output.status.success());
    format!("{signed}.{}", URL_SAFE_NO_PAD.encode(output.stdout))
}

#[tokio::test]
async fn admin_router_enforces_access_and_roles() {
    let temp = tempfile::tempdir().unwrap();
    let keypath = temp.path().join("test-signing-key.pem");
    let key = signing_key(&keypath);
    let now = chrono::Utc::now().timestamp();
    let certs_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let issuer = format!("http://{}", certs_listener.local_addr().unwrap());
    let jwks = json!({"keys":[{"kty":key.kty,"kid":key.kid,"alg":key.alg,"n":key.n,"e":key.e}]});
    let certs = axum::Router::new().route(
        "/cdn-cgi/access/certs",
        axum::routing::get(|| async move { axum::Json(jwks) }),
    );
    let certs = certs.route(
        "/internal/query",
        axum::routing::post(|query: axum::Json<Value>| async { query }),
    );
    let certs_server =
        tokio::spawn(async move { axum::serve(certs_listener, certs).await.unwrap() });
    let mut policy = configure();
    assert_eq!(policy.issuer, "https://test-team.cloudflareaccess.com");
    policy.issuer = issuer.clone();
    let pipeline = PipelineClient::new(
        "http://127.0.0.1:1".parse().unwrap(),
        None,
        Duration::from_secs(1),
    )
    .unwrap();
    let mut state = crate::build_state(
        Arc::new(pipeline),
        None,
        None,
        None,
        None,
        Arc::new(NoopGroupStore),
        GroupTypeMap::default(),
        None,
        None,
        None,
        None,
        Arc::new(FeatureFlagStore::empty()),
        Arc::new(NoopPersonStore),
    );
    state.reviewer = ReviewerAccess::Cloudflare {
        project: "test".into(),
        policy,
    };
    state.insights = crate::insights::InsightStore::for_test(temp.path());
    state.analytics = Some(Arc::new(
        crate::product_analytics::ProductAnalyticsClient::new(
            crate::product_analytics::ProductAnalyticsConfig::Remote {
                endpoint: format!("{issuer}/internal/query").parse().unwrap(),
                token: "test-warehouse".into(),
            },
        ),
    ));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(crate::serve_with_state(listener, state));
    let client = Client::new();
    let request = |method, path: &str| client.request(method, format!("{origin}{path}"));
    let claims = json!({"type":"app","iss":issuer,"aud":[AUD],"iat":now,"exp":now+600,"sub":"viewer-id","email":"viewer@example.net"});
    let viewer = sign(&keypath, &claims);
    for path in [
        "/",
        "/analytics",
        "/analytics/retention",
        "/dashboards",
        "/experiments",
        "/feature-flags",
        "/errors",
        "/replay",
        "/ai-activity",
        "/admin/api/session",
        "/analytics/api/readiness",
        "/static/reviewer.css",
        "/static/replay/rrweb-player-1.0.0-alpha.4.js",
        "/__debug/person/id",
    ] {
        assert_eq!(
            request(Method::GET, path)
                .basic_auth("reviewer", Some("pass"))
                .header(
                    "cf-access-authenticated-user-email",
                    "publisher@example.org"
                )
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::UNAUTHORIZED,
            "{path}"
        );
    }
    assert_eq!(
        request(Method::GET, "/healthz")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        request(Method::GET, "/static/posthog-recorder.js")
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    for (name, value) in [
        ("type", json!("org")),
        ("iss", json!("https://wrong.cloudflareaccess.com")),
        ("aud", json!(["another-app"])),
        ("exp", json!(now - 1)),
        ("nbf", json!(now + 600)),
        ("iat", json!(now + 600)),
    ] {
        let mut bad = claims.clone();
        bad[name] = value;
        assert_eq!(
            request(Method::GET, "/admin/api/session")
                .header("cf-access-jwt-assertion", sign(&keypath, &bad))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::UNAUTHORIZED,
            "{name}"
        );
    }
    let other_key = temp.path().join("other-key.pem");
    signing_key(&other_key);
    assert_eq!(
        request(Method::GET, "/admin/api/session")
            .header("cf-access-jwt-assertion", sign(&other_key, &claims))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    let header = "cf-access-jwt-assertion";
    let page = request(Method::GET, "/")
        .header(header, &viewer)
        .send()
        .await
        .unwrap();
    assert_eq!(page.headers()["cache-control"], "private, no-store");
    assert!(page
        .text()
        .await
        .unwrap()
        .contains("data-admin-role=\"viewer\""));
    assert_eq!(
        request(Method::GET, "/admin/api/session")
            .header(header, &viewer)
            .send()
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap()["role"],
        "viewer"
    );
    assert_eq!(
        request(
            Method::GET,
            "/analytics/api/insights?api_key=another-project"
        )
        .header(header, &viewer)
        .send()
        .await
        .unwrap()
        .status(),
        StatusCode::FORBIDDEN
    );
    for (method, path) in [
        (Method::POST, "/analytics/api/insights"),
        (Method::POST, "/analytics/api/cohorts"),
        (Method::PUT, "/feature-flags/api/config"),
        (Method::POST, "/experiments/api/definitions"),
        (Method::POST, "/internal/import/identity"),
        (Method::PATCH, "/errors/api/issues/example/status"),
    ] {
        assert_eq!(
            request(method, path)
                .header(header, &viewer)
                .json(&json!({}))
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::FORBIDDEN,
            "{path}"
        );
    }
    assert_eq!(
        request(Method::POST, "/feature-flags/api/preview")
            .header(header, &viewer)
            .json(&json!({"context":{"distinct_id":"anon"}}))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    let mut publisher = claims.clone();
    publisher["email"] = json!("Publisher@example.org");
    let publisher = sign(&keypath, &publisher);
    let source = json!({
        "definition": {"steps": [{"event":"opened"},{"event":"paid"}]},
        "step": 2, "cohort": "dropped", "date_from": "2026-11-01",
        "date_to": "2026-11-20", "as_of": "2026-12-01T00:00:00Z"
    });
    let cohort_path = "/analytics/api/cohorts";
    let saved = request(Method::POST, cohort_path)
        .header(header, &publisher)
        .json(&json!({"name":"Dropped before payment","source":source}))
        .send()
        .await
        .unwrap();
    assert_eq!(saved.status(), StatusCode::CREATED);
    let saved = saved.json::<Value>().await.unwrap();
    let id = saved["cohort"]["id"].as_str().unwrap();
    let list = request(Method::GET, cohort_path)
        .header(header, &viewer)
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(list["cohorts"][0]["id"], id);
    let recordings = request(Method::GET, &format!("{cohort_path}/{id}/recordings"))
        .header(header, &viewer)
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(recordings["source"], source);
    let retention = request(Method::POST, "/analytics/api/behavioral-insights").header(header, &viewer)
        .json(&json!({"kind":"retention","definition":{"cohort_id":id},"date_from":"2026-11-01","date_to":"2026-12-01"}))
        .send().await.unwrap().json::<Value>().await.unwrap();
    assert_eq!(retention["cohort_source"], source);
    let draft = json!({"name":"Team dashboard","tiles":[]});
    let board = "/analytics/api/dashboards";
    assert_eq!(
        request(Method::POST, board)
            .header(header, &publisher)
            .header("origin", "https://elsewhere.example")
            .json(&draft)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        request(Method::POST, board)
            .header(header, &publisher)
            .json(&draft)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CREATED
    );
    let boards = request(Method::GET, board)
        .header(header, &viewer)
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(boards["dashboards"][0]["name"], "Team dashboard");
    let mut machine = claims;
    machine.as_object_mut().unwrap().remove("email");
    machine["common_name"] = json!("migration.access");
    machine["sub"] = json!("");
    assert_eq!(
        request(Method::GET, "/admin/api/session")
            .header(header, sign(&keypath, &machine))
            .send()
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap()["role"],
        "publisher"
    );
    server.abort();
    certs_server.abort();
}

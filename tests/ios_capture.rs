#![cfg(target_os = "macos")]

mod helpers;

use axum::{
    extract::Request,
    middleware::{from_fn, Next},
};
use hogflare::pipeline::PipelineClient;
use std::{env, error::Error, sync::Arc, time::Duration};
use tokio::{net::TcpListener, process::Command, sync::mpsc, time::timeout};

#[tokio::test]
#[ignore = "requires a booted iOS simulator and the compiled tests/ios_client package"]
async fn ios_sdk_flushes_a_capture_v1_event() -> Result<(), Box<dyn Error>> {
    let simulator = env::var("HOGFLARE_IOS_SIMULATOR")?;
    let executable = std::fs::canonicalize(env::var("HOGFLARE_IOS_CLIENT")?)?;
    let (sink, mut rows, pipeline) = helpers::spawn_pipeline_stub().await?;
    let client = PipelineClient::new(sink, None, Duration::from_secs(5))?;
    let (sender, mut responses) = mpsc::channel(1);
    let app =
        hogflare::build_router(Arc::new(client)).layer(from_fn(move |req: Request, next: Next| {
            let sender = sender.clone();
            async move {
                let v1 = req.uri().path().trim_end_matches('/') == "/i/v1/analytics/events";
                let response = next.run(req).await;
                if v1 {
                    let _ = sender.try_send(response.status());
                }
                response
            }
        }));
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let host = format!("http://{}", listener.local_addr()?);
    let server = tokio::spawn(async move { axum::serve(listener, app).await });
    let result = timeout(
        Duration::from_secs(40),
        Command::new("xcrun")
            .args(["simctl", "spawn", &simulator])
            .arg(executable)
            .arg(host)
            .kill_on_drop(true)
            .output(),
    )
    .await??;
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let status = responses.try_recv()?;
    assert!(status.is_success(), "iOS SDK received {status}");
    let captured = helpers::collect_events_until(&mut rows, 1, Duration::from_secs(3)).await?;
    assert!(
        captured.iter().any(|row| row["event"] == "ios_checkout"
            && row["api_key"] == "phc_ios_fixture"
            && row["distinct_id"] == "ios-sdk-user"
            && row["properties"]["seats"] == 3
            && row["properties"]["$lib_version"] == "4.2.1"
            && row["uuid"]
                .as_str()
                .is_some_and(|id| uuid::Uuid::parse_str(id).is_ok())),
        "{captured:?}"
    );
    server.abort();
    pipeline.abort();
    Ok(())
}

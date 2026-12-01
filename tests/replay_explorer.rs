mod helpers;

use hogflare::replay::ReplayConfig;
use std::process::Stdio;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;

#[tokio::test]
async fn checkout_investigation_opens_and_shares_the_same_moment(
) -> Result<(), Box<dyn std::error::Error>> {
    let root = env!("CARGO_MANIFEST_DIR");
    let mut warehouse = Command::new("bun")
        .arg("tests/js_client/replay_explorer_warehouse.mjs")
        .current_dir(root)
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let stdout = warehouse.stdout.take().ok_or("fixture stdout missing")?;
    let mut lines = BufReader::new(stdout).lines();
    let ready = tokio::time::timeout(Duration::from_secs(10), lines.next_line())
        .await??
        .ok_or("warehouse fixture exited")?;
    let port: u16 = ready
        .split_whitespace()
        .last()
        .ok_or("fixture port missing")?
        .parse()?;
    let url: url::Url = format!("http://127.0.0.1:{port}").parse()?;
    let replay = ReplayConfig::new(
        "demo-account".into(),
        "demo-bucket".into(),
        "demo-token".into(),
        None,
        None,
        Some(url.clone()),
    )?;
    let (addr, server) = helpers::spawn_app_with_replay(url, replay).await?;
    let output = Command::new("bun")
        .args([
            "--no-install",
            "verify_replay_explorer.js",
            &format!("http://{addr}"),
        ])
        .current_dir(std::path::Path::new(root).join("tests/js_client"))
        .output()
        .await?;
    server.abort();
    warehouse.kill().await?;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(())
}

use hogflare::importer::{run_import, ImportConfig, ImportError};

#[tokio::main]
async fn main() {
    dotenvy::from_filename(".env.local")
        .or_else(|_| dotenvy::dotenv())
        .ok();

    match run().await {
        Ok(()) => {}
        Err(ImportError::Usage(message)) => {
            println!("{message}");
        }
        Err(err) => {
            eprintln!("posthog import failed: {err}");
            std::process::exit(1);
        }
    }
}

async fn run() -> Result<(), ImportError> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    if args.iter().any(|arg| arg == "--saved-analytics") {
        let status = std::process::Command::new("python3")
            .args([
                "-I",
                "-c",
                include_str!("../../scripts/import_saved_analytics.py"),
            ])
            .args(
                args.iter()
                    .filter(|arg| arg.as_str() != "--saved-analytics"),
            )
            .status()
            .map_err(|e| {
                ImportError::InvalidConfig(format!("starting Python 3 for saved analytics: {e}"))
            })?;
        std::process::exit(status.code().unwrap_or(1));
    }
    let config = ImportConfig::from_env_and_args(args)?;
    let dry_run = config.dry_run;
    let summary = run_import(config).await?;

    let mode = if dry_run { "dry run" } else { "import" };
    println!(
        "PostHog {mode} complete: persons={}, person_snapshots={}, groups={}, events={}, skipped={}, pipeline_batches={}, live_identities_verified={}, flag_assignments_verified={}",
        summary.persons,
        summary.person_snapshots,
        summary.groups,
        summary.events,
        summary.skipped,
        summary.pipeline_batches,
        summary.live_verified,
        summary.flag_assignments_verified
    );

    Ok(())
}

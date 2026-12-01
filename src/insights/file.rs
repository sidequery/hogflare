use std::{
    fs,
    io::{self, Write},
    path::{Path, PathBuf},
};

use sha2::{Digest, Sha256};

use super::{Operation, Output, Page, SavedInsight};

#[derive(Clone)]
pub(crate) struct InsightStore(PathBuf);

impl Default for InsightStore {
    fn default() -> Self {
        let path = std::env::var_os("HOGFLARE_INSIGHTS_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from(".wrangler/state/insights"));
        Self(path)
    }
}

impl InsightStore {
    pub(super) async fn execute(&self, project: &str, operation: Operation) -> io::Result<Output> {
        let dir = self.0.join(hex::encode(Sha256::digest(project.as_bytes())));
        tokio::task::spawn_blocking(move || match operation {
            Operation::Save(record) => {
                fs::create_dir_all(&dir)?;
                let temp = dir.join(format!(".{}.tmp", record.id));
                let mut file = fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(&temp)?;
                let result = (|| {
                    file.write_all(&serde_json::to_vec(&record)?)?;
                    file.sync_all()?;
                    fs::rename(&temp, dir.join(&record.id))?;
                    fs::File::open(&dir)?.sync_all()?;
                    Ok(Output::One(record))
                })();
                if result.is_err() {
                    let _ = fs::remove_file(temp);
                }
                result
            }
            Operation::Open(id) => match read(&dir.join(id)) {
                Ok(record) => Ok(Output::One(record)),
                Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(Output::Missing),
                Err(err) => Err(err),
            },
            Operation::List { cursor, limit } => list(&dir, cursor.as_deref(), limit),
        })
        .await?
    }
}

fn read(path: &Path) -> io::Result<SavedInsight> {
    Ok(serde_json::from_slice(&fs::read(path)?)?)
}

fn list(dir: &Path, cursor: Option<&str>, limit: usize) -> io::Result<Output> {
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            return Ok(Output::Page(Page::from_rows(Vec::new(), limit)));
        }
        Err(err) => return Err(err),
    };
    let mut keys = Vec::new();
    for entry in entries {
        let entry = entry?;
        let Ok(key) = entry.file_name().into_string() else {
            continue;
        };
        if uuid::Uuid::parse_str(&key).is_ok() && cursor.is_none_or(|before| key.as_str() < before)
        {
            keys.push(key);
        }
    }
    keys.sort_unstable_by(|left, right| right.cmp(left));
    let rows = keys
        .iter()
        .take(limit + 1)
        .map(|key| read(&dir.join(key)))
        .collect::<io::Result<Vec<_>>>()?;
    Ok(Output::Page(Page::from_rows(rows, limit)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::insights::routes;
    use serde_json::{json, Value};
    use tokio::{net::TcpListener, task::JoinHandle};

    async fn serve(dir: &Path) -> (String, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!(
            "http://{}/analytics/api/insights",
            listener.local_addr().unwrap()
        );
        let app = routes().with_state(InsightStore(dir.into()));
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (base, server)
    }

    #[tokio::test]
    async fn insights_survive_restart_and_stay_with_their_project() {
        let dir = tempfile::tempdir().unwrap();
        let (base, server) = serve(dir.path()).await;
        let client = reqwest::Client::new();
        let query = json!({
            "event_name": "Checkout Started", "metric": "events.unique_users",
            "date_preset": "7d", "property_key": "plan", "property_value": "pro",
            "breakdown_property": "country", "compare_previous": "true",
            "semantic_filters": "{\"events.geo_country_code\":[\"DE\",\"FR\"]}"
        });
        let mut created = Vec::new();
        for name in ["Checkout", "Activation"] {
            let res = client
                .post(&base)
                .query(&[("api_key", "project-a")])
                .json(&json!({"name": name, "query": query}))
                .send()
                .await
                .unwrap();
            assert_eq!(res.status(), 201);
            let saved = res.json::<Value>().await.unwrap();
            assert_eq!(saved["query"], query);
            assert_eq!(
                saved["url"],
                format!("/analytics?insight={}", saved["id"].as_str().unwrap())
            );
            created.push(saved);
        }
        let rejected = client
            .post(&base)
            .query(&[("api_key", "project-a")])
            .json(&json!({"name":"Invalid scope","query":{"api_key":"project-b"}}))
            .send()
            .await
            .unwrap();
        assert_eq!(rejected.status(), 400);
        server.abort();
        let _ = server.await;

        let (base, server) = serve(dir.path()).await;
        let url = format!("{base}/{}", created[0]["id"].as_str().unwrap());
        let opened = client
            .get(&url)
            .query(&[("api_key", "project-a")])
            .send()
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap();
        assert_eq!(opened, created[0]);
        assert_eq!(
            client
                .get(&url)
                .query(&[("api_key", "project-b")])
                .send()
                .await
                .unwrap()
                .status(),
            404
        );
        let other = client
            .get(&base)
            .query(&[("api_key", "project-b")])
            .send()
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap();
        assert_eq!(other["insights"], json!([]));
        let page = client
            .get(&base)
            .query(&[("api_key", "project-a"), ("limit", "1")])
            .send()
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap();
        let next = client
            .get(&base)
            .query(&[
                ("api_key", "project-a"),
                ("limit", "1"),
                ("cursor", page["next_cursor"].as_str().unwrap()),
            ])
            .send()
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap();
        assert_eq!(page["insights"].as_array().unwrap().len(), 1);
        assert_eq!(next["insights"].as_array().unwrap().len(), 1);
        let first_id = page["insights"][0]["id"].as_str().unwrap();
        let second_id = next["insights"][0]["id"].as_str().unwrap();
        assert!(first_id > second_id);
        assert!(next["next_cursor"].is_null());
        server.abort();
        let _ = server.await;
    }
}

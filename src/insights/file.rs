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
    #[cfg(test)]
    pub(crate) fn for_test(path: &Path) -> Self {
        Self(path.to_owned())
    }

    pub(super) async fn execute(&self, project: &str, operation: Operation) -> io::Result<Output> {
        let dir = self.0.join(hex::encode(Sha256::digest(project.as_bytes())));
        tokio::task::spawn_blocking(move || match operation {
            Operation::Cohort(action) => cohort(&dir.join("cohorts"), action),
            Operation::Alert(action) => alert(&dir, action).map(Output::Alert),
            Operation::Dashboard(action) => {
                dashboard(&dir.join("dashboards"), action).map(Output::Dashboard)
            }
            Operation::Save(record) => {
                fs::create_dir_all(&dir)?;
                let temp = dir.join(format!(".{}.tmp", uuid::Uuid::new_v4()));
                let mut file = fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(&temp)?;
                let result = (|| {
                    file.write_all(&serde_json::to_vec(&record)?)?;
                    file.sync_all()?;
                    let dest = dir.join(super::insight_storage_key(&record.id));
                    match fs::hard_link(&temp, &dest) {
                        Ok(()) => {}
                        Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {
                            return read(&dest).map(Output::One);
                        }
                        Err(err) => return Err(err),
                    }
                    fs::File::open(&dir)?.sync_all()?;
                    Ok(Output::One(record))
                })();
                let _ = fs::remove_file(temp);
                result
            }
            Operation::Open(id) => match read(&dir.join(super::insight_storage_key(&id))) {
                Ok(record) => Ok(Output::One(record)),
                Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(Output::Missing),
                Err(err) => Err(err),
            },
            Operation::List { cursor, limit } => list(&dir, cursor.as_deref(), limit),
            Operation::ReadAccess(id) => {
                let digest = match fs::read_to_string(dir.join("access").join(id)) {
                    Ok(hash) => Some(hash),
                    Err(err) if err.kind() == io::ErrorKind::NotFound => None,
                    Err(err) => return Err(err),
                };
                Ok(Output::Access { digest })
            }
            Operation::SetAccess { id, digest } => {
                if !dir.join(super::insight_storage_key(&id)).try_exists()? {
                    return Ok(Output::Missing);
                }
                let access_dir = dir.join("access");
                fs::create_dir_all(&access_dir)?;
                let path = access_dir.join(id);
                match &digest {
                    Some(hash) => {
                        let temp = access_dir.join(format!(".{}.tmp", uuid::Uuid::new_v4()));
                        let mut file = fs::File::create_new(&temp)?;
                        let result = file
                            .write_all(hash.as_bytes())
                            .and_then(|()| file.sync_all())
                            .and_then(|()| fs::rename(&temp, path));
                        if result.is_err() {
                            let _ = fs::remove_file(temp);
                        }
                        result?;
                    }
                    None => match fs::remove_file(path) {
                        Err(e) if e.kind() == io::ErrorKind::NotFound => (),
                        result => result?,
                    },
                }
                fs::File::open(access_dir)?.sync_all()?;
                fs::File::open(dir)?.sync_all()?;
                Ok(Output::Access { digest })
            }
        })
        .await?
    }
}

fn cohort(dir: &Path, action: super::cohorts::Action) -> io::Result<Output> {
    use super::cohorts::{page, Action, Cohort, Reply};
    let read_record = |id: &str| -> io::Result<Cohort> {
        Ok(serde_json::from_reader(fs::File::open(dir.join(id))?)?)
    };
    let reply = match action {
        Action::Save(cohort) => {
            fs::create_dir_all(dir)?;
            let tmp = dir.join(format!(".{}.tmp", cohort.id));
            let mut file = fs::File::create_new(&tmp)?;
            let write = (|| -> io::Result<()> {
                serde_json::to_writer(&mut file, &cohort)?;
                file.sync_all()?;
                fs::rename(&tmp, dir.join(&cohort.id))?;
                fs::File::open(dir)?.sync_all()
            })();
            if write.is_err() {
                let _ = fs::remove_file(tmp);
            }
            write?;
            Reply::One { cohort }
        }
        Action::Get(id) => match read_record(&id) {
            Ok(cohort) => Reply::One { cohort },
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(Output::Missing),
            Err(err) => return Err(err),
        },
        Action::List { before, limit } => {
            let keys = page_keys(dir, before.as_deref(), limit)?;
            page(
                keys.iter()
                    .map(|key| read_record(key))
                    .collect::<io::Result<_>>()?,
                limit,
            )
        }
    };
    Ok(Output::Cohort(reply))
}

fn alert(dir: &Path, action: super::alerts::Action) -> io::Result<super::alerts::Reply> {
    use super::alerts::{Action, Book, Reply};

    if matches!(action, Action::Claim { .. }) && !dir.join("alerts.json").try_exists()? {
        return Ok(Reply::Done);
    }
    fs::create_dir_all(dir)?;
    let lock = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(dir.join(".alerts-lock"))?;
    lock.lock()?;
    let path = dir.join("alerts.json");
    let mut book = match fs::File::open(&path) {
        Ok(file) => serde_json::from_reader(file)?,
        Err(err) if err.kind() == io::ErrorKind::NotFound => Book::default(),
        Err(err) => return Err(err),
    };
    let (reply, changed) = book.apply(action);
    if changed {
        // The same interprocess lock protects the staging file and atomic replacement.
        let tmp = dir.join(".alerts-pending");
        let mut file = fs::File::create(&tmp)?;
        serde_json::to_writer(&mut file, &book)?;
        file.sync_all()?;
        fs::rename(tmp, path)?;
        fs::File::open(dir)?.sync_all()?;
    }
    Ok(reply)
}

fn dashboard(
    dir: &Path,
    action: super::dashboards::Action,
) -> io::Result<super::dashboards::ResultBody> {
    use super::dashboards::{page, Action, Dashboard, ResultBody};
    let read_board = |id: &str| -> io::Result<Dashboard> {
        Ok(serde_json::from_slice(&fs::read(dir.join(id))?)?)
    };
    match action {
        Action::Open(id) => match read_board(&id) {
            Ok(board) => Ok(ResultBody::Board(board)),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(ResultBody::Missing),
            Err(e) => Err(e),
        },
        Action::List { cursor, limit } => {
            let entries = match fs::read_dir(dir) {
                Ok(entries) => entries,
                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                    return Ok(page(Vec::new(), limit))
                }
                Err(e) => return Err(e),
            };
            // Time-ordered v7 IDs precede legacy v4 boards, whose creation time is unknown.
            let key = |id: uuid::Uuid| (id.get_version_num(), id);
            let before = cursor
                .and_then(|id| uuid::Uuid::parse_str(&id).ok())
                .map(key);
            let mut ids = Vec::new();
            for entry in entries {
                let id = entry?.file_name().to_string_lossy().into_owned();
                if let Ok(id) = uuid::Uuid::parse_str(&id) {
                    let ordered = key(id);
                    if before.is_none_or(|bound| ordered < bound) {
                        ids.push(ordered);
                    }
                }
            }
            ids.sort_unstable_by(|a, b| b.cmp(a));
            let boards = ids
                .iter()
                .take(limit + 1)
                .map(|(_, id)| read_board(&id.to_string()))
                .collect::<io::Result<_>>()?;
            Ok(page(boards, limit))
        }
        Action::Write(board) => {
            fs::create_dir_all(dir)?;
            let lock = fs::OpenOptions::new()
                .create(true)
                .truncate(false)
                .write(true)
                .open(dir.join(".lock"))?;
            lock.lock()?;
            match read_board(&board.id) {
                Ok(old) if old.revision.checked_add(1) == Some(board.revision) => {}
                Ok(_) => return Ok(ResultBody::Conflict),
                Err(e) if e.kind() == io::ErrorKind::NotFound && board.revision == 1 => {}
                Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(ResultBody::Missing),
                Err(e) => return Err(e),
            }
            // Under the directory lock a replacement also recovers an interrupted write.
            let tmp = dir.join(".pending");
            let mut file = fs::File::create(&tmp)?;
            serde_json::to_writer(&mut file, &board)?;
            file.sync_all()?;
            fs::rename(tmp, dir.join(&board.id))?;
            fs::File::open(dir)?.sync_all()?;
            Ok(ResultBody::Board(board))
        }
    }
}

fn read(path: &Path) -> io::Result<SavedInsight> {
    Ok(serde_json::from_slice(&fs::read(path)?)?)
}

fn list(dir: &Path, cursor: Option<&str>, limit: usize) -> io::Result<Output> {
    let keys = page_keys(dir, cursor, limit)?;
    let rows = keys
        .iter()
        .map(|key| read(&dir.join(key)))
        .collect::<io::Result<_>>()?;
    Ok(Output::Page(Page::from_rows(rows, limit)))
}

fn page_keys(dir: &Path, cursor: Option<&str>, limit: usize) -> io::Result<Vec<String>> {
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(err) if err.kind() == io::ErrorKind::NotFound => {
            return Ok(Vec::new());
        }
        Err(err) => return Err(err),
    };
    let mut keys = Vec::new();
    let cursor = cursor.map(super::insight_storage_key);
    for entry in entries {
        let entry = entry?;
        let Ok(key) = entry.file_name().into_string() else {
            continue;
        };
        if uuid::Uuid::parse_str(key.strip_prefix('!').unwrap_or(&key)).is_ok()
            && cursor.as_deref().is_none_or(|before| key.as_str() < before)
        {
            keys.push(key);
        }
    }
    keys.sort_unstable_by(|left, right| right.cmp(left));
    keys.truncate(limit + 1);
    Ok(keys)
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
    async fn dashboard_writes_reject_blank_scope_before_reading_tiles() {
        // A tile lookup through this root would fail because it is a file.
        let root = tempfile::NamedTempFile::new().unwrap();
        let (insights, server) = serve(root.path()).await;
        let boards = insights.replace("/api/insights", "/api/dashboards");
        let id = uuid::Uuid::new_v4().to_string();
        let client = reqwest::Client::new();
        for request in [
            client
                .post(&boards)
                .json(&json!({"name":"Create","tiles":[id]})),
            client
                .put(format!("{boards}/{id}"))
                .json(&json!({"name":"Edit","tiles":[id],"revision":1})),
        ] {
            let response = request.query(&[("api_key", " ")]).send().await.unwrap();
            assert_eq!(response.status(), 400);
            assert_eq!(
                response.json::<Value>().await.unwrap()["error"],
                "A project is required."
            );
        }
        server.abort();
    }

    #[tokio::test]
    async fn dashboard_pages_list_newest_first_then_legacy_boards() {
        let dir = tempfile::tempdir().unwrap();
        let project = "project-a";
        let board_dir = dir
            .path()
            .join(hex::encode(Sha256::digest(project)))
            .join("dashboards");
        fs::create_dir_all(&board_dir).unwrap();
        // An existing v4 board may sort above every v7 ID if compared as a string.
        let legacy = "ffffffff-ffff-4fff-8fff-ffffffffffff";
        fs::write(
            board_dir.join(legacy),
            json!({"id":legacy,"name":"Legacy","tiles":[],"revision":1}).to_string(),
        )
        .unwrap();
        let (insights, server) = serve(dir.path()).await;
        let base = insights.replace("/api/insights", "/api/dashboards");
        let client = reqwest::Client::new();
        for name in ["First", "Second"] {
            client
                .post(&base)
                .query(&[("api_key", project)])
                .json(&json!({"name":name,"tiles":[]}))
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap();
        }
        let mut cursor = None;
        for expected_name in ["Second", "First", "Legacy"] {
            let mut request = client
                .get(&base)
                .query(&[("api_key", project), ("limit", "1")]);
            if let Some(id) = &cursor {
                request = request.query(&[("cursor", id)]);
            }
            let result = request
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap()
                .json::<Value>()
                .await
                .unwrap();
            assert_eq!(result["dashboards"][0]["name"], expected_name);
            cursor = result["next_cursor"].as_str().map(str::to_owned);
            assert_eq!(cursor.is_none(), expected_name == "Legacy");
        }
        server.abort();
    }

    #[tokio::test]
    async fn dashboards_reopen_with_ordered_tiles_and_reject_stale_or_foreign_updates() {
        let dir = tempfile::tempdir().unwrap();
        let (insights, server) = serve(dir.path()).await;
        let base = insights.replace("/api/insights", "/api/dashboards");
        let client = reqwest::Client::new();
        let mut ids = Vec::new();
        for name in ["Visits", "Signup", "Retention"] {
            let record: Value = client
                .post(&insights)
                .query(&[("api_key", "a")])
                .json(&json!({"name":name,"query":{"event_name":name}}))
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap()
                .json()
                .await
                .unwrap();
            ids.push(record["id"].as_str().unwrap().to_owned());
        }
        let draft = json!({"name":"Weekly usage","tiles":ids});
        let created: Value = client
            .post(&base)
            .query(&[("api_key", "a")])
            .json(&draft)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(created["tiles"], json!(ids));
        assert_eq!(
            client
                .post(&base)
                .query(&[("api_key", "b")])
                .json(&draft)
                .send()
                .await
                .unwrap()
                .status(),
            400
        );
        let url = format!("{base}/{}", created["id"].as_str().unwrap());
        assert_eq!(
            client
                .get(&url)
                .query(&[("api_key", "b")])
                .send()
                .await
                .unwrap()
                .status(),
            404
        );
        ids.reverse();
        let update = || {
            client
                .put(&url)
                .query(&[("api_key", "a")])
                .json(&json!({"revision":1,"name":"Reordered","tiles":ids}))
                .send()
        };
        let (left, right) = tokio::join!(update(), update());
        let mut statuses = [
            left.unwrap().status().as_u16(),
            right.unwrap().status().as_u16(),
        ];
        statuses.sort_unstable();
        assert_eq!(statuses, [200, 409]);
        server.abort();
        let _ = server.await;
        let (insights, server) = serve(dir.path()).await;
        let page: Value = client
            .get(insights.replace("/api/insights", "/api/dashboards"))
            .query(&[("api_key", "a")])
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(page["dashboards"][0]["tiles"], json!(ids));
        assert_eq!(page["dashboards"][0]["revision"], 2);
        server.abort();
        let _ = server.await;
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

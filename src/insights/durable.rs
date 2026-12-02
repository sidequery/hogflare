use wasm_bindgen::JsValue;
use worker::{
    durable_object, wasm_bindgen, DurableObject, Env, ListOptions, Method, ObjectNamespace,
    Request, RequestInit, Response, State,
};

use super::{Operation, Output, Page};

#[derive(Clone, Default)]
pub(crate) struct InsightStore(Option<ObjectNamespace>);

impl InsightStore {
    pub(crate) fn from_env(env: &Env) -> Self {
        Self(env.durable_object("INSIGHTS").ok())
    }

    pub(super) async fn execute(
        &self,
        project: &str,
        operation: Operation,
    ) -> worker::Result<Output> {
        let namespace = self
            .0
            .as_ref()
            .ok_or_else(|| worker::Error::from("missing INSIGHTS binding"))?;
        let stub = namespace.id_from_name(project)?.get_stub()?;
        let mut init = RequestInit::new();
        init.with_method(Method::Post)
            .with_body(Some(JsValue::from_str(&serde_json::to_string(&operation)?)));
        let req = Request::new_with_init("https://insight.internal/operation", &init)?;
        let mut response = stub.fetch_with_request(req).await?;
        if response.status_code() != 200 {
            return Err(worker::Error::from("insight storage request failed"));
        }
        response.json().await
    }
}

#[durable_object]
pub struct InsightDurableObject {
    state: State,
}

impl DurableObject for InsightDurableObject {
    fn new(state: State, _env: Env) -> Self {
        Self { state }
    }

    async fn fetch(&self, mut req: Request) -> worker::Result<Response> {
        if req.method() != Method::Post || req.path() != "/operation" {
            return Response::error("not found", 404);
        }
        let storage = self.state.storage();
        let output = match req.json::<Operation>().await? {
            Operation::Cohort(action) => {
                use super::cohorts::{page, Action, Reply};
                match action {
                    Action::Save(cohort) => {
                        storage
                            .put(
                                &format!("z-cohort:{}", cohort.id),
                                serde_json::to_string(&cohort)?,
                            )
                            .await?;
                        Output::Cohort(Reply::One { cohort })
                    }
                    Action::Get(id) => {
                        match storage.get::<String>(&format!("z-cohort:{id}")).await? {
                            Some(value) => Output::Cohort(Reply::One {
                                cohort: serde_json::from_str(&value)?,
                            }),
                            None => Output::Missing,
                        }
                    }
                    Action::List { before, limit } => {
                        let end = format!("z-cohort:{}", before.as_deref().unwrap_or("g"));
                        let options = ListOptions::new()
                            .prefix("z-cohort:")
                            .end(&end)
                            .reverse(true)
                            .limit(limit + 1);
                        let map = storage.list_with_options(options).await?;
                        let mut rows = Vec::with_capacity(map.size() as usize);
                        for value in map.values() {
                            let record = value?
                                .as_string()
                                .ok_or_else(|| worker::Error::from("invalid cohort record"))?;
                            rows.push(serde_json::from_str(&record)?);
                        }
                        Output::Cohort(page(rows, limit))
                    }
                }
            }
            Operation::Alert(action) => Output::Alert(alert(&storage.sql(), action)?),
            Operation::Dashboard(action) => Output::Dashboard(dashboard(&storage.sql(), action)?),
            Operation::Save(record) => {
                let key = super::insight_storage_key(&record.id);
                if key.starts_with('!') {
                    // DO input gates serialize this lookup and its immediately-following write.
                    if let Some(saved) = storage.get::<String>(&key).await? {
                        return Response::from_json(&Output::One(serde_json::from_str(&saved)?));
                    }
                }
                storage.put(&key, serde_json::to_string(&record)?).await?;
                Output::One(record)
            }
            Operation::Open(id) => match storage
                .get::<String>(&super::insight_storage_key(&id))
                .await?
            {
                Some(value) => Output::One(serde_json::from_str(&value)?),
                None => Output::Missing,
            },
            Operation::ReadAccess(id) => Output::Access {
                digest: storage.get::<String>(&format!("z-access:{id}")).await?,
            },
            Operation::SetAccess { id, digest } => {
                if storage
                    .get::<String>(&super::insight_storage_key(&id))
                    .await?
                    .is_none()
                {
                    Output::Missing
                } else {
                    let key = format!("z-access:{id}");
                    match &digest {
                        Some(hash) => storage.put(&key, hash).await?,
                        None => {
                            storage.delete(&key).await?;
                        }
                    }
                    Output::Access { digest }
                }
            }
            Operation::List { cursor, limit } => {
                let mut options = ListOptions::new().reverse(true).end("g").limit(limit + 1);
                let cursor = cursor.as_deref().map(super::insight_storage_key);
                if let Some(before) = cursor.as_deref() {
                    options = options.end(before);
                }
                let map = storage.list_with_options(options).await?;
                let mut rows = Vec::with_capacity(map.size() as usize);
                for value in map.values() {
                    let value = value?
                        .as_string()
                        .ok_or_else(|| worker::Error::from("invalid insight record"))?;
                    rows.push(serde_json::from_str(&value)?);
                }
                Output::Page(Page::from_rows(rows, limit))
            }
        };
        Response::from_json(&output)
    }
}

fn alert(
    db: &worker::SqlStorage,
    action: super::alerts::Action,
) -> worker::Result<super::alerts::Reply> {
    use super::alerts::Book;

    #[derive(serde::Deserialize)]
    struct Row {
        record: String,
    }

    // This read/modify/write is synchronous inside the project Durable Object.
    db.exec(
        "create table if not exists insight_alerts (id integer primary key, record text not null)",
        None,
    )?;
    let mut book: Book = db
        .exec("select record from insight_alerts where id = 1", None)?
        .to_array::<Row>()?
        .into_iter()
        .next()
        .map(|row| serde_json::from_str(&row.record))
        .transpose()?
        .unwrap_or_default();
    let (reply, changed) = book.apply(action);
    if changed {
        db.exec(
            "insert or replace into insight_alerts (id, record) values (1, ?)",
            vec![serde_json::to_string(&book)?.into()],
        )?;
    }
    Ok(reply)
}

fn dashboard(
    db: &worker::SqlStorage,
    action: super::dashboards::Action,
) -> worker::Result<super::dashboards::ResultBody> {
    use super::dashboards::{page, Action, Dashboard, ResultBody};
    #[derive(serde::Deserialize)]
    struct Row {
        record: String,
    }
    db.exec("create table if not exists dashboards (id text primary key, revision integer not null, record text not null)", None)?;
    // Match the native (UUID version, ID) order. Old v4 IDs have no creation timestamp.
    db.exec(
        "create index if not exists dashboards_by_creation on dashboards (substr(id, 15, 1), id)",
        None,
    )?;
    let read = |id: String| -> worker::Result<Option<Dashboard>> {
        let rows = db
            .exec(
                "select record from dashboards where id = ?",
                vec![id.into()],
            )?
            .to_array::<Row>()?;
        Ok(rows
            .into_iter()
            .next()
            .map(|r| serde_json::from_str(&r.record))
            .transpose()?)
    };
    // Synchronous SQLite statements cannot interleave inside this project DO.
    Ok(match action {
        Action::List { cursor, limit } => {
            let rows = db
                .exec(
                    "select record from dashboards
                     where (substr(id, 15, 1), id) < (substr(?1, 15, 1), ?1)
                     order by substr(id, 15, 1) desc, id desc limit ?2",
                    vec![
                        cursor
                            .unwrap_or_else(|| uuid::Uuid::max().to_string())
                            .into(),
                        ((limit + 1) as i64).into(),
                    ],
                )?
                .to_array::<Row>()?;
            let boards = rows
                .into_iter()
                .map(|r| serde_json::from_str(&r.record))
                .collect::<serde_json::Result<_>>()?;
            page(boards, limit)
        }
        Action::Open(id) => read(id)?.map_or(ResultBody::Missing, ResultBody::Board),
        Action::Write(board) => {
            match read(board.id.clone())? {
                Some(old) if old.revision.checked_add(1) == Some(board.revision) => {}
                Some(_) => return Ok(ResultBody::Conflict),
                None if board.revision == 1 => {}
                None => return Ok(ResultBody::Missing),
            }
            db.exec(
                "insert or replace into dashboards (id, revision, record) values (?, ?, ?)",
                vec![
                    board.id.clone().into(),
                    i64::from(board.revision).into(),
                    serde_json::to_string(&board)?.into(),
                ],
            )?;
            ResultBody::Board(board)
        }
    })
}

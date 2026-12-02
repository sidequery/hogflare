use super::*;
use worker::{
    durable::{DurableObject, ObjectNamespace},
    durable_object, wasm_bindgen, Env, Method, Request, RequestInit, Response as WorkerResponse,
    SqlStorage, State as WorkerState,
};

#[durable_object]
pub struct FlagConfigDurableObject {
    state: WorkerState,
}

impl DurableObject for FlagConfigDurableObject {
    fn new(state: WorkerState, _env: Env) -> Self {
        Self { state }
    }

    async fn fetch(&self, mut request: Request) -> worker::Result<WorkerResponse> {
        if request.method() != Method::Post || request.path() != "/config" {
            return WorkerResponse::error("Not found", 404);
        }
        let operation: Operation = request.json().await?;
        let db = self.state.storage().sql();
        db.exec("create table if not exists revisions (revision integer primary key, record text not null)", None)?;
        // All storage operations below are synchronous. Revision checks and
        // inserts cannot interleave with another request to this project DO.
        match execute(&db, operation) {
            Ok(value) => WorkerResponse::from_json(&value),
            Err(err) => WorkerResponse::error(err.to_string(), err.status().as_u16()),
        }
    }
}

impl RevisionStore for SqlStorage {
    fn latest_version(&self) -> Result<u32, FlagControlError> {
        #[derive(Deserialize)]
        struct Head {
            revision: u32,
        }
        let head = self
            .exec(
                "select coalesce(max(revision),0) as revision from revisions",
                None,
            )
            .and_then(|cursor| cursor.one::<Head>())
            .map_err(storage_error)?;
        Ok(head.revision)
    }

    fn read(&self, revision: u32) -> Result<Option<Record>, FlagControlError> {
        load(
            self,
            "select record from revisions where revision = ?",
            revision,
        )
    }

    fn read_revision(&self, revision: u32) -> Result<Option<Revision>, FlagControlError> {
        load(
            self,
            "select json_extract(record, '$.revision') as record from revisions where revision = ?",
            revision,
        )
    }

    fn insert(&self, record: &Record) -> Result<(), FlagControlError> {
        self.exec(
            "insert into revisions (revision, record) values (?, ?)",
            vec![
                i64::from(record.revision.revision).into(),
                serde_json::to_string(record).map_err(storage_error)?.into(),
            ],
        )
        .map_err(storage_error)?;
        Ok(())
    }
}

fn load<T: DeserializeOwned>(
    store: &SqlStorage,
    sql: &str,
    revision: u32,
) -> Result<Option<T>, FlagControlError> {
    #[derive(Deserialize)]
    struct Row {
        record: String,
    }
    let rows = store
        .exec(sql, vec![i64::from(revision).into()])
        .and_then(|cursor| cursor.to_array::<Row>())
        .map_err(storage_error)?;
    rows.into_iter()
        .next()
        .map(|r| serde_json::from_str(&r.record).map_err(storage_error))
        .transpose()
}

pub(super) async fn run(
    ns: &ObjectNamespace,
    project: &str,
    op: Operation,
) -> Result<Value, FlagControlError> {
    let stub = ns
        .id_from_name(project)
        .and_then(|id| id.get_stub())
        .map_err(storage_error)?;
    let payload = serde_json::to_string(&op).map_err(storage_error)?;
    let mut init = RequestInit::new();
    init.with_method(Method::Post);
    init.with_body(Some(wasm_bindgen::JsValue::from_str(&payload)));
    let req =
        Request::new_with_init("https://flags.internal/config", &init).map_err(storage_error)?;
    let mut response = stub.fetch_with_request(req).await.map_err(storage_error)?;
    match response.status_code() {
        200 => response.json().await.map_err(storage_error),
        404 => Err(FlagControlError::NotFound),
        409 => Err(FlagControlError::Conflict),
        status => Err(storage_error(status)),
    }
}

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
            Operation::Save(record) => {
                storage
                    .put(&record.id, serde_json::to_string(&record)?)
                    .await?;
                Output::One(record)
            }
            Operation::Open(id) => match storage.get::<String>(&id).await? {
                Some(value) => Output::One(serde_json::from_str(&value)?),
                None => Output::Missing,
            },
            Operation::List { cursor, limit } => {
                let mut options = ListOptions::new().reverse(true).limit(limit + 1);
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

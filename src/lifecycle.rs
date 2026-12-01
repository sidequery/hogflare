//! The catalog driver runs off-Worker. These private operations handle its live identity portion.
use crate::AppState;
use axum::Router;

pub(crate) fn routes() -> Router<AppState> {
    #[cfg(target_arch = "wasm32")]
    return Router::new().route(
        "/internal/lifecycle/identity",
        axum::routing::post(live::handle),
    );
    #[cfg(not(target_arch = "wasm32"))]
    Router::new()
}

#[cfg(target_arch = "wasm32")]
pub(crate) use live::{erase_object, LiveStore};

#[cfg(target_arch = "wasm32")]
mod live {
    use crate::{persons::PersonRecord, AppState};
    use axum::{
        extract::State,
        http::{HeaderMap, StatusCode},
        Json,
    };
    use serde::{Deserialize, Serialize};
    use sha2::{Digest, Sha256};
    use subtle::ConstantTimeEq;
    use worker::wasm_bindgen::JsValue;
    use worker::{Env, Method, ObjectNamespace, Request, RequestInit, Response};

    pub(crate) struct LiveStore {
        namespace: ObjectNamespace,
        token: [u8; 32],
    }

    impl LiveStore {
        pub(crate) fn from_env(env: &Env) -> Option<Self> {
            let key = env
                .secret("HOGFLARE_LIFECYCLE_TOKEN")
                .ok()
                .map(|key| key.to_string())
                .or_else(|| {
                    env.var("HOGFLARE_LIFECYCLE_TOKEN")
                        .ok()
                        .map(|key| key.to_string())
                })?;
            if key.trim().is_empty()
                || env
                    .var("POSTHOG_API_KEY")
                    .ok()
                    .is_some_and(|project| project.to_string() == key)
            {
                return None;
            }
            Some(Self {
                namespace: env.durable_object("PERSONS").ok()?,
                token: Sha256::digest(key.as_bytes()).into(),
            })
        }

        async fn request(
            &self,
            id: &str,
            path: &str,
            body: Option<String>,
        ) -> worker::Result<Response> {
            let stub = self.namespace.id_from_name(id)?.get_stub()?;
            let mut init = RequestInit::new();
            if let Some(body) = body {
                init.with_method(Method::Post)
                    .with_body(Some(JsValue::from_str(&body)));
            }
            stub.fetch_with_request(Request::new_with_init(
                &format!("https://person.internal{path}"),
                &init,
            )?)
            .await
        }
    }

    #[derive(Debug, Deserialize)]
    #[serde(rename_all = "snake_case")]
    pub(crate) enum Action {
        Inspect,
        Erase,
    }

    #[derive(Debug, Deserialize)]
    pub(crate) struct Lookup {
        action: Action,
        project: String,
        person_id: String,
        distinct_id: String,
    }

    #[derive(Serialize, Deserialize, PartialEq)]
    struct ObjectProof {
        record: Option<String>,
        redirect: Option<String>,
    }

    impl ObjectProof {
        fn new(record: Option<PersonRecord>, redirect: Option<String>) -> serde_json::Result<Self> {
            let record = record
                .as_ref()
                .map(serde_json::to_vec)
                .transpose()?
                .map(|bytes| hex::encode(Sha256::digest(bytes)));
            Ok(Self { record, redirect })
        }
    }

    #[derive(Serialize)]
    pub(crate) struct ResultBody {
        present: bool,
        canonical_id: Option<String>,
        aliases: Vec<String>,
    }

    #[worker::send]
    pub(crate) async fn handle(
        State(state): State<AppState>,
        headers: HeaderMap,
        Json(body): Json<Lookup>,
    ) -> Result<Json<ResultBody>, StatusCode> {
        let store = state
            .lifecycle
            .as_ref()
            .ok_or(StatusCode::SERVICE_UNAVAILABLE)?;
        let token = headers
            .get("x-hogflare-lifecycle-token")
            .ok_or(StatusCode::UNAUTHORIZED)?;
        if !bool::from(store.token.ct_eq(&Sha256::digest(token.as_bytes())))
            || state.decide_api_token.as_deref() != Some(&body.project)
        {
            return Err(StatusCode::FORBIDDEN);
        }
        if body.person_id.trim().is_empty()
            || body.person_id.len() > 4096
            || body.distinct_id.is_empty()
        {
            return Err(StatusCode::BAD_REQUEST);
        }
        let unavailable = |_| StatusCode::BAD_GATEWAY;
        let mut raw = store
            .request(&body.distinct_id, "/record", None)
            .await
            .map_err(unavailable)?;
        if raw.status_code() != 200 {
            return Err(StatusCode::BAD_GATEWAY);
        }
        let record: Option<PersonRecord> = raw.json().await.map_err(unavailable)?;
        #[derive(Deserialize)]
        struct Redirect {
            redirect_to: Option<String>,
        }
        let mut resolve = store
            .request(&body.distinct_id, "/resolve", None)
            .await
            .map_err(unavailable)?;
        if resolve.status_code() != 200 {
            return Err(StatusCode::BAD_GATEWAY);
        }
        let redirect: Redirect = resolve.json().await.map_err(unavailable)?;
        let proof = ObjectProof::new(record, redirect.redirect_to)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        if proof.record.is_none() && proof.redirect.is_none() {
            return Ok(Json(ResultBody {
                present: false,
                canonical_id: None,
                aliases: vec![],
            }));
        }
        let snapshot = state
            .person_store
            .get_snapshot(&body.distinct_id)
            .await
            .map_err(|_| StatusCode::BAD_GATEWAY)?;
        let resolved = snapshot.record.ok_or(StatusCode::CONFLICT)?;
        if resolved.uuid != body.person_id || !resolved.distinct_ids.contains(&body.distinct_id) {
            return Err(StatusCode::CONFLICT);
        }
        if matches!(body.action, Action::Erase) {
            let payload =
                serde_json::to_string(&proof).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
            let response = store
                .request(&body.distinct_id, "/erase-if-matches", Some(payload))
                .await
                .map_err(unavailable)?;
            if response.status_code() != 200 {
                return Err(StatusCode::CONFLICT);
            }
        }
        Ok(Json(ResultBody {
            present: matches!(body.action, Action::Inspect),
            canonical_id: Some(snapshot.canonical_id),
            aliases: resolved.distinct_ids,
        }))
    }

    pub(crate) async fn erase_object(
        state: &worker::State,
        mut req: Request,
    ) -> worker::Result<Response> {
        let expected: ObjectProof = req.json().await?;
        state
            .storage()
            .transaction(move |txn| async move {
                let keys = txn.get_multiple(vec!["record", "redirect"]).await?;
                let record: Option<PersonRecord> = if keys.has(&JsValue::from_str("record")) {
                    Some(txn.get("record").await?)
                } else {
                    None
                };
                let redirect = if keys.has(&JsValue::from_str("redirect")) {
                    Some(txn.get("redirect").await?)
                } else {
                    None
                };
                let current = ObjectProof::new(record, redirect)
                    .map_err(|err| worker::Error::RustError(err.to_string()))?;
                if current != expected {
                    return Err(worker::Error::RustError(
                        "Identity changed during erasure".into(),
                    ));
                }
                txn.delete_multiple(vec!["record", "redirect"]).await?;
                Ok(())
            })
            .await?;
        Response::ok("erased")
    }
}

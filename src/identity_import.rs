use axum::{
    extract::State,
    http::{header::AUTHORIZATION, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use subtle::ConstantTimeEq;

use crate::{
    groups::GroupRecord,
    persons::{ImportedPerson, PersonError},
    AppState,
};

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum Identity {
    Person(ImportedPerson),
    Group(GroupRecord),
}

#[derive(Serialize, Deserialize)]
pub(crate) struct ImportRequest {
    pub api_key: String,
    pub verify_only: bool,
    pub identity: Identity,
}

#[cfg_attr(target_arch = "wasm32", worker::send)]
pub(crate) async fn apply(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<ImportRequest>,
) -> Response {
    let Some(token) = state.import_token.as_deref().filter(|v| !v.is_empty()) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let supplied = headers
        .get(AUTHORIZATION)
        .and_then(|header| header.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "));
    if !supplied.is_some_and(|value| bool::from(value.as_bytes().ct_eq(token.as_bytes()))) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    if request.api_key.is_empty() || state.decide_api_token.as_deref() != Some(&request.api_key) {
        return StatusCode::FORBIDDEN.into_response();
    }
    match reconcile(&state, request).await {
        Ok(()) => Json(json!({"verified": true})).into_response(),
        Err((code, message)) => (code, Json(json!({"error": message}))).into_response(),
    }
}

async fn reconcile(
    state: &AppState,
    input: ImportRequest,
) -> Result<(), (StatusCode, &'static str)> {
    let unavailable = (
        StatusCode::SERVICE_UNAVAILABLE,
        "live identity storage unavailable",
    );
    let conflict = (
        StatusCode::CONFLICT,
        "live identity or properties differ from import",
    );
    match input.identity {
        Identity::Person(person) => {
            person
                .validate()
                .map_err(|_| (StatusCode::BAD_REQUEST, "invalid person"))?;
            if !input.verify_only {
                state
                    .person_store
                    .hydrate_import(&person)
                    .await
                    .map_err(|err| match err {
                        PersonError::ImportConflict => conflict,
                        _ => unavailable,
                    })?;
            }
            for id in &person.distinct_ids {
                let snapshot = state
                    .person_store
                    .get_snapshot(id)
                    .await
                    .map_err(|_| unavailable)?;
                let record = snapshot.record.ok_or(conflict)?;
                if snapshot.canonical_id != person.canonical_id
                    || record.uuid != person.person_id
                    || !record.distinct_ids.contains(id)
                    || person.properties.iter().any(|(key, value)| {
                        record
                            .properties
                            .get(key)
                            .or_else(|| record.properties_set_once.get(key))
                            != Some(value)
                    })
                {
                    return Err(conflict);
                }
            }
        }
        Identity::Group(group) => {
            if group.group_type.is_empty() || group.group_key.is_empty() {
                return Err((StatusCode::BAD_REQUEST, "invalid group"));
            }
            if !input.verify_only {
                state
                    .group_store
                    .hydrate_import(&group)
                    .await
                    .map_err(|_| unavailable)?;
            }
            let snapshot = state
                .group_store
                .get_snapshot(&group.group_type, &group.group_key)
                .await
                .map_err(|_| unavailable)?;
            let record = snapshot.record.ok_or(conflict)?;
            if group
                .properties
                .iter()
                .any(|(key, value)| record.properties.get(key) != Some(value))
            {
                return Err(conflict);
            }
        }
    }
    Ok(())
}

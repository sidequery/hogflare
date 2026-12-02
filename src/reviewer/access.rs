use std::{collections::HashSet, sync::Mutex};

use axum::http::HeaderMap;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use serde::Deserialize;

use super::AdminRole;
use crate::config::ConfigError;

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests;

#[derive(Clone)]
pub struct AccessPolicy {
    issuer: String,
    audience: String,
    publishers: HashSet<String>,
    services: HashSet<String>,
}

impl AccessPolicy {
    pub(crate) fn configure(
        read: impl Fn(&str) -> Option<String>,
    ) -> Result<Option<Self>, ConfigError> {
        let domain = read("HOGFLARE_ACCESS_TEAM_DOMAIN");
        let audience = read("HOGFLARE_ACCESS_AUD");
        let publishers = read("HOGFLARE_ACCESS_PUBLISHERS");
        let services = read("HOGFLARE_ACCESS_PUBLISHER_SERVICE_TOKENS");
        if domain.is_none() && audience.is_none() && publishers.is_none() && services.is_none() {
            return Ok(None);
        }
        let domain = domain.ok_or(ConfigError::MissingVar("HOGFLARE_ACCESS_TEAM_DOMAIN"))?;
        let valid_team = domain
            .strip_suffix(".cloudflareaccess.com")
            .is_some_and(|label| {
                !label.is_empty()
                    && label.len() <= 63
                    && !label.starts_with('-')
                    && !label.ends_with('-')
                    && label
                        .bytes()
                        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'-')
            });
        if !valid_team {
            return Err(ConfigError::InvalidSetting(
                "HOGFLARE_ACCESS_TEAM_DOMAIN must be a team hostname under cloudflareaccess.com",
            ));
        }
        let audience = audience
            .filter(|v| !v.trim().is_empty())
            .ok_or(ConfigError::MissingVar("HOGFLARE_ACCESS_AUD"))?;
        let list = |raw: Option<String>| {
            raw.unwrap_or_default()
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .collect::<HashSet<_>>()
        };
        Ok(Some(Self {
            issuer: format!("https://{domain}"),
            audience,
            publishers: list(publishers)
                .into_iter()
                .map(|v| v.to_ascii_lowercase())
                .collect(),
            services: list(services),
        }))
    }

    pub(super) async fn authenticate(&self, headers: &HeaderMap) -> Result<AdminRole, AuthError> {
        let mut values = headers.get_all("cf-access-jwt-assertion").iter();
        let jwt = values
            .next()
            .and_then(|value| value.to_str().ok())
            .ok_or(AuthError::Invalid)?;
        if jwt.len() > 32768 || values.next().is_some() {
            return Err(AuthError::Invalid);
        }
        let (signed, signature) = jwt.rsplit_once('.').ok_or(AuthError::Invalid)?;
        let (header, payload) = signed.split_once('.').ok_or(AuthError::Invalid)?;
        let header: Header = decode_json(header)?;
        if header.alg != "RS256" || header.kid.is_empty() {
            return Err(AuthError::Invalid);
        }
        let claims: Claims = decode_json(payload)?;
        let now = chrono::Utc::now().timestamp();
        if claims.iss != self.issuer
            || claims.kind != "app"
            || !claims.aud.contains(&self.audience)
            || claims.exp <= now
            || claims.nbf.is_some_and(|v| v > now)
            || claims.iat > now
        {
            return Err(AuthError::Invalid);
        }
        let key = verification_key(&self.issuer, &header.kid, now).await?;
        verify_signature(&key, signed.as_bytes(), &decode(signature)?).await?;
        let publisher = match (claims.email, claims.common_name) {
            (Some(email), None) if !email.is_empty() && !claims.sub.is_empty() => {
                self.publishers.contains(&email.to_ascii_lowercase())
            }
            (None, Some(client)) if !client.is_empty() && claims.sub.is_empty() => {
                self.services.contains(&client)
            }
            _ => return Err(AuthError::Invalid),
        };
        Ok(if publisher {
            AdminRole::Publisher
        } else {
            AdminRole::Viewer
        })
    }
}

#[derive(Debug)]
pub(super) enum AuthError {
    Invalid,
    Unavailable,
}

#[derive(Deserialize)]
struct Header {
    alg: String,
    kid: String,
}
#[derive(Deserialize)]
struct Claims {
    iss: String,
    aud: Vec<String>,
    exp: i64,
    nbf: Option<i64>,
    iat: i64,
    sub: String,
    #[serde(rename = "type")]
    kind: String,
    email: Option<String>,
    common_name: Option<String>,
}

fn decode(value: &str) -> Result<Vec<u8>, AuthError> {
    URL_SAFE_NO_PAD
        .decode(value)
        .map_err(|_| AuthError::Invalid)
}

fn decode_json<T: serde::de::DeserializeOwned>(value: &str) -> Result<T, AuthError> {
    serde_json::from_slice(&decode(value)?).map_err(|_| AuthError::Invalid)
}

#[cfg(not(target_arch = "wasm32"))]
async fn verify_signature(key: &Key, message: &[u8], signature: &[u8]) -> Result<(), AuthError> {
    use ring::signature::{RsaPublicKeyComponents, RSA_PKCS1_2048_8192_SHA256};
    RsaPublicKeyComponents {
        n: decode(&key.n)?,
        e: decode(&key.e)?,
    }
    .verify(&RSA_PKCS1_2048_8192_SHA256, message, signature)
    .map_err(|_| AuthError::Invalid)
}

#[cfg(target_arch = "wasm32")]
async fn verify_signature(key: &Key, message: &[u8], signature: &[u8]) -> Result<(), AuthError> {
    use worker::{js_sys, wasm_bindgen::JsCast, wasm_bindgen_futures::JsFuture};

    const ALGORITHM: &str = "RSASSA-PKCS1-v1_5";
    let scope: web_sys::WorkerGlobalScope = js_sys::global().unchecked_into();
    let subtle = scope.crypto().map_err(|_| AuthError::Unavailable)?.subtle();
    let parameters = js_sys::Object::new();
    for (field, value) in [("name", ALGORITHM), ("hash", "SHA-256")] {
        js_sys::Reflect::set(&parameters, &field.into(), &value.into())
            .map_err(|_| AuthError::Unavailable)?;
    }
    let jwk = web_sys::JsonWebKey::new("RSA");
    jwk.set_alg("RS256");
    jwk.set_n(&key.n);
    jwk.set_e(&key.e);
    let usages = js_sys::Array::of1(&"verify".into());
    let import = subtle
        .import_key_with_object("jwk", &jwk, &parameters, false, &usages)
        .map_err(|_| AuthError::Invalid)?;
    let public_key = JsFuture::from(import)
        .await
        .map_err(|_| AuthError::Invalid)?
        .unchecked_into();
    let verify = subtle
        .verify_with_str_and_u8_array_and_u8_array(ALGORITHM, &public_key, signature, message)
        .map_err(|_| AuthError::Invalid)?;
    if JsFuture::from(verify)
        .await
        .map_err(|_| AuthError::Invalid)?
        .as_bool()
        == Some(true)
    {
        Ok(())
    } else {
        Err(AuthError::Invalid)
    }
}

#[derive(Clone, Deserialize)]
struct Key {
    kty: String,
    kid: String,
    n: String,
    e: String,
    alg: Option<String>,
}
#[derive(Deserialize)]
struct Jwks {
    keys: Vec<Key>,
}

struct CachedKeys {
    issuer: String,
    fetched: i64,
    keys: Vec<Key>,
}
static CACHE: Mutex<Option<CachedKeys>> = Mutex::new(None);

fn find_key(keys: &[Key], kid: &str) -> Option<Key> {
    keys.iter()
        .find(|k| k.kid == kid && k.kty == "RSA" && k.alg.as_deref().is_none_or(|a| a == "RS256"))
        .cloned()
}

async fn verification_key(issuer: &str, kid: &str, now: i64) -> Result<Key, AuthError> {
    if let Some(cache) = CACHE
        .lock()
        .map_err(|_| AuthError::Unavailable)?
        .as_ref()
        .filter(|c| c.issuer == issuer)
    {
        if now < cache.fetched + 3600 {
            if let Some(key) = find_key(&cache.keys, kid) {
                return Ok(key);
            }
            // Refresh early for a rotated key, but limit unknown-key refreshes.
            if now < cache.fetched + 60 {
                return Err(AuthError::Invalid);
            }
        }
    }
    let keys = fetch_keys(&format!("{issuer}/cdn-cgi/access/certs"))
        .await
        .map_err(|_| AuthError::Unavailable)?
        .keys;
    let key = find_key(&keys, kid);
    *CACHE.lock().map_err(|_| AuthError::Unavailable)? = Some(CachedKeys {
        issuer: issuer.into(),
        fetched: now,
        keys,
    });
    key.ok_or(AuthError::Invalid)
}

#[cfg(not(target_arch = "wasm32"))]
async fn fetch_keys(url: &str) -> Result<Jwks, reqwest::Error> {
    reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(5))
        .redirect(reqwest::redirect::Policy::none())
        .build()?
        .get(url)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await
}

#[cfg(target_arch = "wasm32")]
async fn fetch_keys(url: &str) -> worker::Result<Jwks> {
    let mut init = worker::RequestInit::new();
    init.with_redirect(worker::RequestRedirect::Manual);
    let request = worker::Request::new_with_init(url, &init)?;
    let mut response = worker::Fetch::Request(request).send().await?;
    if response.status_code() != 200 {
        return Err(worker::Error::from("Access signing keys unavailable"));
    }
    response.json().await
}

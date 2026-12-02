use std::time::Duration as StdDuration;

use chrono::{Duration, SecondsFormat};
use hmac::{Hmac, Mac};
use sha2::Sha256;
use url::{Host, Url};

use super::state::{Notification, Window};

const SEND_TIMEOUT: StdDuration = StdDuration::from_secs(15);
const WEBHOOK_URL: &str = "HOGFLARE_ALERT_WEBHOOK_URL";
const WEBHOOK_SECRET: &str = "HOGFLARE_ALERT_WEBHOOK_SECRET";
const PUBLIC_URL: &str = "HOGFLARE_ALERT_PUBLIC_URL";
const SOURCE_MAX_AGE: &str = "HOGFLARE_ALERT_SOURCE_MAX_AGE_MINUTES";
const SETTLE: &str = "HOGFLARE_ALERT_SETTLE_MINUTES";

#[derive(Clone)]
pub(crate) struct Settings {
    pub(super) webhook: Option<Webhook>,
    pub(super) source_max_age: Duration,
    pub(super) settle: Duration,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            webhook: None,
            source_max_age: Duration::minutes(60),
            settle: Duration::minutes(10),
        }
    }
}

impl Settings {
    pub(crate) fn configured(&self) -> bool {
        self.webhook.is_some()
    }

    pub(super) fn load(read: impl Fn(&str) -> Option<String>) -> Self {
        Self::parse(read).unwrap_or_else(|message| {
            tracing::warn!(setting = message, "insight alert configuration is invalid");
            Self::default()
        })
    }

    fn parse(read: impl Fn(&str) -> Option<String>) -> Result<Self, &'static str> {
        let defaults = Self::default();
        let minutes = |name, default: Duration, range: std::ops::RangeInclusive<i64>| {
            let value = match read(name) {
                Some(raw) => raw
                    .parse()
                    .ok()
                    .filter(|value| range.contains(value))
                    .ok_or(name)?,
                None => default.num_minutes(),
            };
            Ok::<_, &'static str>(Duration::minutes(value))
        };
        let source_max_age = minutes(SOURCE_MAX_AGE, defaults.source_max_age, 5..=10_080)?;
        let settle = minutes(SETTLE, defaults.settle, 0..=10_080)?;
        let webhook = match (read(WEBHOOK_URL), read(WEBHOOK_SECRET), read(PUBLIC_URL)) {
            (None, None, None) => None,
            (Some(url), Some(secret), Some(public_url)) => {
                Some(Webhook::new(&url, secret, &public_url)?)
            }
            _ => return Err("Configure the webhook URL, webhook secret and public URL together."),
        };
        Ok(Self {
            webhook,
            source_max_age,
            settle,
        })
    }
}

#[derive(Clone)]
pub(super) struct Webhook {
    url: Url,
    secret: String,
    public_url: Url,
    #[cfg(not(target_arch = "wasm32"))]
    client: reqwest::Client,
}

impl Webhook {
    fn new(raw_url: &str, secret: String, public_url: &str) -> Result<Self, &'static str> {
        let url = configured_url(raw_url).ok_or(WEBHOOK_URL)?;
        let public_url = configured_url(public_url)
            .filter(|value| value.path() == "/" && value.query().is_none())
            .ok_or(PUBLIC_URL)?;
        if secret.trim().len() < 32 {
            return Err(WEBHOOK_SECRET);
        }
        #[cfg(not(target_arch = "wasm32"))]
        let client = reqwest::Client::builder()
            .timeout(SEND_TIMEOUT)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|_| "Could not build the alert webhook client.")?;
        Ok(Self {
            url,
            secret,
            public_url,
            #[cfg(not(target_arch = "wasm32"))]
            client,
        })
    }

    pub(super) fn insight_url(&self, insight_id: &str, window: Window) -> String {
        let mut url = self.public_url.clone();
        url.set_path("/analytics");
        url.query_pairs_mut()
            .append_pair("insight", insight_id)
            .append_pair(
                "date_from",
                &window.start.to_rfc3339_opts(SecondsFormat::Secs, true),
            )
            .append_pair(
                "date_to",
                &window.end.to_rfc3339_opts(SecondsFormat::Secs, true),
            );
        url.into()
    }

    pub(super) async fn deliver(&self, notification: &Notification) -> bool {
        let Ok(body) = serde_json::to_string(notification) else {
            return false;
        };
        let mut mac = Hmac::<Sha256>::new_from_slice(self.secret.as_bytes())
            .expect("HMAC accepts any key length");
        mac.update(body.as_bytes());
        let signature = format!("v1={}", hex::encode(mac.finalize().into_bytes()));
        let id = notification.event_id.to_string();
        match self.send(body, signature, id).await {
            Ok(200..=299) => true,
            Ok(status) => {
                tracing::warn!(status, event_id = %notification.event_id, "insight alert webhook returned an unsuccessful status");
                false
            }
            Err(()) => {
                tracing::warn!(event_id = %notification.event_id, "insight alert webhook is unavailable");
                false
            }
        }
    }

    #[cfg(not(target_arch = "wasm32"))]
    async fn send(&self, body: String, signature: String, id: String) -> Result<u16, ()> {
        self.client
            .post(self.url.clone())
            .header("content-type", "application/json")
            .header("x-hogflare-signature", signature)
            .header("idempotency-key", id)
            .body(body)
            .send()
            .await
            .map(|response| response.status().as_u16())
            .map_err(|_| ())
    }

    #[cfg(target_arch = "wasm32")]
    async fn send(&self, body: String, signature: String, id: String) -> Result<u16, ()> {
        use futures_util::{
            future::{select, Either},
            pin_mut,
        };
        use worker::{
            wasm_bindgen::JsValue, AbortController, Delay, Fetch, Headers, Method, Request,
            RequestInit, RequestRedirect,
        };

        let headers = Headers::new();
        for (name, value) in [
            ("content-type", "application/json"),
            ("x-hogflare-signature", signature.as_str()),
            ("idempotency-key", id.as_str()),
        ] {
            headers.set(name, value).map_err(|_| ())?;
        }
        let mut init = RequestInit::new();
        init.with_method(Method::Post)
            .with_headers(headers)
            .with_redirect(RequestRedirect::Manual)
            .with_body(Some(JsValue::from_str(&body)));
        let request = Request::new_with_init(self.url.as_str(), &init).map_err(|_| ())?;
        let controller = AbortController::default();
        let signal = controller.signal();
        let fetch = Fetch::Request(request);
        let send = fetch.send_with_signal(&signal);
        let timeout = Delay::from(SEND_TIMEOUT);
        pin_mut!(send, timeout);
        match select(send, timeout).await {
            Either::Left((response, _)) => response
                .map(|response| response.status_code())
                .map_err(|_| ()),
            Either::Right(_) => {
                controller.abort();
                Err(())
            }
        }
    }
}

fn configured_url(raw: &str) -> Option<Url> {
    let url = Url::parse(raw).ok()?;
    let loopback = match url.host()? {
        Host::Domain(domain) => domain.eq_ignore_ascii_case("localhost"),
        Host::Ipv4(ip) => ip.is_loopback(),
        Host::Ipv6(ip) => ip.is_loopback(),
    };
    (url.username().is_empty()
        && url.password().is_none()
        && url.fragment().is_none()
        && (url.scheme() == "https" || (url.scheme() == "http" && loopback)))
        .then_some(url)
}

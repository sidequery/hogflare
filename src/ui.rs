use crate::reviewer::AdminRole;
use std::sync::OnceLock;

pub fn app_html() -> &'static str {
    app_html_for(AdminRole::Publisher)
}

pub(crate) fn app_html_for(role: AdminRole) -> &'static str {
    static VIEWER: OnceLock<String> = OnceLock::new();
    static PUBLISHER: OnceLock<String> = OnceLock::new();
    let page = match role {
        AdminRole::Viewer => &VIEWER,
        AdminRole::Publisher => &PUBLISHER,
    };
    page.get_or_init(|| reviewer_html(include_str!("app_ui.html"), role))
}

pub(crate) fn reviewer_html(template: &str, role: AdminRole) -> String {
    let page = template.replace(
        "<!-- reviewer-navigation -->",
        include_str!("reviewer_nav.html"),
    );
    if role == AdminRole::Viewer {
        page.replacen("<html ", "<html data-admin-role=\"viewer\" ", 1)
    } else {
        page
    }
}

pub async fn replay_asset(
    axum::extract::Path(asset): axum::extract::Path<String>,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    use http::{header, StatusCode};

    let (content_type, body) = match asset.as_str() {
        "rrweb-player-1.0.0-alpha.4.js" => (
            "application/javascript",
            include_str!("../assets/vendor/rrweb-player-1.0.0-alpha.4.js"),
        ),
        "rrweb-player-1.0.0-alpha.4.css" => (
            "text/css",
            include_str!("../assets/vendor/rrweb-player-1.0.0-alpha.4.css"),
        ),
        _ => return StatusCode::NOT_FOUND.into_response(),
    };
    (
        [
            (header::CONTENT_TYPE, content_type),
            (header::CACHE_CONTROL, "public, max-age=31536000, immutable"),
        ],
        body,
    )
        .into_response()
}

use std::sync::Arc;

use anyhow::{Result, ensure};
use axum::{
    Form, Router,
    body::Body,
    extract::{Path, Request, State},
    http::{HeaderMap, HeaderValue, Method, StatusCode, header},
    middleware::{self, Next},
    response::{Html, IntoResponse, Response},
    routing::{get, post},
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

use crate::{App, Folder, Grant, Peers, TELEGRAM_TIMEOUT, snapshot, store::now};

#[derive(Clone)]
struct AdminState {
    app: App,
    host: String,
    password_digest: [u8; 32],
}

pub(crate) fn router(app: App, host: String, password: String) -> Router {
    let password_digest: [u8; 32] = Sha256::digest(password.as_bytes()).into();
    let state = Arc::new(AdminState {
        app,
        host,
        password_digest,
    });
    Router::new()
        .route("/admin.css", get(stylesheet))
        .route("/", get(index))
        .route("/tokens", post(issue))
        .route("/tokens/{id}/revoke", post(revoke))
        .layer(middleware::from_fn_with_state(state.clone(), guard))
        .with_state(state)
}

fn one_header(headers: &HeaderMap, key: axum::http::HeaderName) -> Option<&str> {
    let values = headers.get_all(key);
    let mut values = values.iter();
    values
        .next()
        .filter(|_| values.next().is_none())?
        .to_str()
        .ok()
}

fn authorized(headers: &HeaderMap, state: &AdminState) -> bool {
    let Some(value) = one_header(headers, header::AUTHORIZATION) else {
        return false;
    };
    let Some(encoded) = value.strip_prefix("Basic ") else {
        return false;
    };
    let Ok(decoded) = STANDARD.decode(encoded) else {
        return false;
    };
    let Some(password) = decoded.strip_prefix(b"admin:") else {
        return false;
    };
    let expected = Sha256::digest(password);
    bool::from(expected.as_slice().ct_eq(&state.password_digest))
}

fn page(content: String) -> Response {
    let html = format!(
        "<!doctype html><html lang=\"en\"><head><meta charset=\"utf-8\"><meta name=\"viewport\" content=\"width=device-width,initial-scale=1\"><title>Telegram access</title><link rel=\"stylesheet\" href=\"/admin.css\"></head><body><main>{content}</main></body></html>"
    );
    Html(html).into_response()
}

async fn guard(State(state): State<Arc<AdminState>>, request: Request, next: Next) -> Response {
    let headers = request.headers();
    let mut response = if one_header(headers, header::HOST) != Some(state.host.as_str())
        || (request.method() == Method::POST
            && one_header(headers, header::ORIGIN)
                != Some(format!("https://{}", state.host).as_str()))
    {
        StatusCode::FORBIDDEN.into_response()
    } else if !authorized(headers, &state) {
        (
            StatusCode::UNAUTHORIZED,
            [(
                header::WWW_AUTHENTICATE,
                "Basic realm=\"Telegram admin\", charset=\"UTF-8\"",
            )],
            "Authentication required",
        )
            .into_response()
    } else {
        next.run(request).await
    };
    let h = response.headers_mut();
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    h.insert(header::CONTENT_SECURITY_POLICY, HeaderValue::from_static("default-src 'none'; style-src 'self'; form-action 'self'; base-uri 'none'; frame-ancestors 'none'"));
    h.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    h.insert(header::X_FRAME_OPTIONS, HeaderValue::from_static("DENY"));
    h.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("same-origin"),
    );
    response
}

async fn index(State(state): State<Arc<AdminState>>) -> Response {
    let grants = match state.app.store.list().await {
        Ok(grants) => grants,
        Err(_) => return error_page(StatusCode::SERVICE_UNAVAILABLE, "Could not load tokens."),
    };
    let mut body = String::from(
        "<h1>Telegram access</h1><section><h2>Issue token</h2><p>Select a folder and review its exact approved chat set.</p>",
    );
    match folder_previews(&state.app).await {
        Ok(folders) if folders.is_empty() => body.push_str("<p>No custom folders found.</p>"),
        Ok(folders) => folders.iter().for_each(|f| render_folder(&mut body, f)),
        Err(_) => body.push_str("<p>Telegram unavailable. You can still revoke tokens below.</p>"),
    }
    body.push_str("</section><section><h2>Tokens</h2><div class=\"tokens\">");
    let Ok(now) = now() else {
        return error_page(
            StatusCode::SERVICE_UNAVAILABLE,
            "Could not load token status.",
        );
    };
    if grants.is_empty() {
        body.push_str("<p>No tokens issued yet.</p>");
    }
    for grant in grants {
        render_grant(&mut body, grant, now);
    }
    body.push_str("</div></section>");
    page(body)
}

async fn folder_previews(app: &App) -> Result<Vec<Folder<String>>> {
    tokio::time::timeout(TELEGRAM_TIMEOUT, async {
        let folders = app.tg.folders().await?;
        let mut peers = Peers::new();
        for chats in folders.iter().filter_map(|folder| folder.chats.as_ref()) {
            for (key, peer) in chats {
                if let Some(previous) = peers.insert(key.clone(), peer.clone()) {
                    ensure!(previous == *peer, "conflicting Telegram folder peers");
                }
            }
        }
        let titles = app.tg.chat_titles(&peers).await?;
        Ok(folders
            .into_iter()
            .map(|folder| folder.with_titles(&titles))
            .collect())
    })
    .await?
}

fn render_folder(body: &mut String, folder: &Folder<String>) {
    let title = escape(&folder.title);
    match &folder.chats {
        None => body.push_str(&format!("<article><h3>{title}</h3><p class=\"muted\">Unsupported: use a custom folder with explicitly added chats and no automatic rules.</p></article>")),
        Some(chats) => {
            let digest = escape(&snapshot(folder));
            body.push_str(&format!("<article><h3>{title}</h3><form method=\"post\" action=\"/tokens\"><input type=\"hidden\" name=\"folder_id\" value=\"{}\"><input type=\"hidden\" name=\"snapshot\" value=\"{digest}\"><ul class=\"chats\">", folder.id));
            if chats.is_empty() { body.push_str("<li class=\"muted\">No chats in this folder</li>"); }
            for (key, title) in chats { body.push_str(&format!("<li>{} <small class=\"muted\">{}</small></li>", escape(title), escape(key))); }
            body.push_str("</ul><label class=\"permission\"><input type=\"checkbox\" name=\"can_send\" value=\"true\"> Allow sending messages</label><button type=\"submit\">Issue 30-day token</button></form></article>");
        }
    }
}

fn render_grant(body: &mut String, grant: Grant, now: i64) {
    let expired = grant.expires_at <= now;
    let state = if grant.revoked {
        "Revoked"
    } else if expired {
        "Expired"
    } else {
        "Active"
    };
    body.push_str(&format!(
        "<article><h3>Token {}</h3><p>Folder {} · {} · {} · expires {}</p>",
        grant.id,
        grant.folder_id,
        if grant.can_send {
            "read and send"
        } else {
            "read only"
        },
        state,
        grant.expires_at
    ));
    if !grant.revoked && !expired {
        body.push_str(&format!("<form method=\"post\" action=\"/tokens/{}/revoke\"><button class=\"danger\" type=\"submit\">Revoke</button></form>", grant.id));
    }
    body.push_str("</article>");
}

#[derive(Deserialize)]
struct IssueForm {
    folder_id: i32,
    snapshot: String,
    can_send: Option<String>,
}

async fn issue(State(state): State<Arc<AdminState>>, Form(form): Form<IssueForm>) -> Response {
    let folders = match folder_previews(&state.app).await {
        Ok(v) => v,
        Err(_) => {
            return error_page(
                StatusCode::SERVICE_UNAVAILABLE,
                "Folder list unavailable; no token issued.",
            );
        }
    };
    let Some(chats) = folders
        .iter()
        .find(|f| f.id == form.folder_id && snapshot(f) == form.snapshot)
        .and_then(|f| f.chats.as_ref())
    else {
        return error_page(
            StatusCode::CONFLICT,
            "Folder unavailable or changed. Reload and review its chats; no token issued.",
        );
    };
    match state
        .app
        .store
        .issue(
            form.folder_id,
            chats,
            form.can_send.as_deref() == Some("true"),
        )
        .await
    {
        Ok(token) => page(format!(
            "<h1>Token issued</h1><p>Copy this token now; it will not be shown again.</p><pre>{}</pre><p><a href=\"/\">Back to access management</a></p>",
            escape(&token)
        )),
        Err(_) => error_page(StatusCode::SERVICE_UNAVAILABLE, "Could not issue token."),
    }
}

async fn revoke(State(state): State<Arc<AdminState>>, Path(id): Path<i64>) -> Response {
    match state.app.store.revoke(id).await {
        Ok(()) => axum::response::Redirect::to("/").into_response(),
        Err(_) => error_page(StatusCode::SERVICE_UNAVAILABLE, "Could not revoke token."),
    }
}

fn error_page(status: StatusCode, message: &str) -> Response {
    (
        status,
        page(format!(
            "<h1>Not completed</h1><p>{}</p><p><a href=\"/\">Back</a></p>",
            escape(message)
        )),
    )
        .into_response()
}

fn escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#39;")
}

async fn stylesheet() -> Response<Body> {
    let mut response = Response::new(Body::from(include_str!("admin.css")));
    *response.status_mut() = StatusCode::OK;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/css; charset=utf-8"),
    );
    response
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn token_status_and_actions_match_expiration_and_revocation() {
        for (now, revoked, status, can_revoke) in [
            (9, false, "Active", true),
            (10, false, "Expired", false),
            (11, false, "Expired", false),
            (10, true, "Revoked", false),
        ] {
            let grant = Grant {
                id: 1,
                folder_id: 2,
                can_send: false,
                expires_at: 10,
                revoked,
                chats: vec![],
            };
            let mut body = String::new();
            render_grant(&mut body, grant, now);
            assert!(body.contains(&format!(" · {status} · ")));
            assert_eq!(body.contains("/tokens/1/revoke"), can_revoke);
        }
    }
}

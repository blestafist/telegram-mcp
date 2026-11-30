use std::sync::{
    Mutex,
    atomic::{AtomicUsize, Ordering},
};

use anyhow::{Result, ensure};
use async_trait::async_trait;
use axum::body::{Body, to_bytes};
use grammers_client::tl::{enums::InputPeer, types::InputPeerChat};
use serde_json::{Value, json};
use tower::ServiceExt;

use super::*;
use crate::{Folder, Store, Telegram};

#[derive(Default)]
struct Fake {
    folders: Mutex<Option<Vec<Folder>>>,
    unavailable_title: Mutex<Option<String>>,
    reads: AtomicUsize,
    sends: AtomicUsize,
}

#[async_trait]
impl Telegram for Fake {
    async fn folders(&self) -> Result<Vec<Folder>> {
        self.folders
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(|| anyhow::anyhow!("offline"))
    }

    async fn titles(&self, peers: BTreeMap<&str, &InputPeer>) -> Result<BTreeMap<String, String>> {
        ensure!(
            self.unavailable_title
                .lock()
                .unwrap()
                .as_ref()
                .is_none_or(|key| !peers.contains_key(key.as_str())),
            "peer metadata unavailable"
        );
        peers
            .into_iter()
            .map(|(key, peer)| {
                let InputPeer::Chat(group) = peer else {
                    anyhow::bail!("unexpected peer")
                };
                Ok((key.to_owned(), format!("Chat {}", group.chat_id)))
            })
            .collect()
    }
    async fn read(&self, _: InputPeer, _: Option<i32>, _: usize) -> Result<Page> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        Ok(Page {
            messages: Vec::new(),
            next_before_message_id: None,
        })
    }
    async fn send(&self, peer: InputPeer, text: String) -> Result<i32> {
        ensure!(matches!(peer, InputPeer::Chat(x) if x.chat_id == 1) && text == "hello");
        self.sends.fetch_add(1, Ordering::SeqCst);
        Ok(123)
    }
}

fn chat(id: i64) -> (String, Chat) {
    (
        format!("chat:{id}"),
        Chat {
            title: format!("Chat {id}"),
            peer: InputPeerChat { chat_id: id }.into(),
        },
    )
}

fn folder(chats: impl IntoIterator<Item = (String, Chat)>) -> Folder {
    Folder {
        id: 2,
        title: "IM".into(),
        chats: Some(chats.into_iter().collect()),
    }
}

async fn request(
    router: &Router,
    token: Option<&str>,
    origin: Option<&str>,
    method: &str,
    params: Value,
) -> (StatusCode, Value) {
    let mut req = Request::builder()
        .method("POST")
        .uri("/mcp")
        .header(header::HOST, "mcp.example.com")
        .header(header::ACCEPT, "application/json, text/event-stream")
        .header(header::CONTENT_TYPE, "application/json")
        .header("mcp-protocol-version", "2025-11-25");
    if let Some(token) = token {
        req = req.header(header::AUTHORIZATION, format!("Bearer {token}"));
    }
    if let Some(origin) = origin {
        req = req.header(header::ORIGIN, origin);
    }
    let res = router
        .clone()
        .oneshot(
            req.body(Body::from(
                json!({"jsonrpc":"2.0","id":1,"method":method,"params":params}).to_string(),
            ))
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.headers()[header::CACHE_CONTROL], "no-store");
    let status = res.status();
    let bytes = to_bytes(res.into_body(), 64 * 1024).await.unwrap();
    let body = serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into()));
    (status, body)
}

async fn call(router: &Router, token: &str, name: &str, arguments: Value) -> Value {
    let (status, body) = request(
        router,
        Some(token),
        None,
        "tools/call",
        json!({"name":name,"arguments":arguments}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    body
}

#[tokio::test]
async fn only_approved_current_chats_can_be_read_or_written() {
    let initial = folder([chat(1), chat(2)]);
    let fake = Arc::new(Fake {
        folders: Mutex::new(Some(vec![initial.clone()])),
        ..Fake::default()
    });
    let store = Arc::new(Store::open(std::path::Path::new(":memory:")).await.unwrap());
    let ro = store
        .issue(2, initial.chats.as_ref().unwrap(), false)
        .await
        .unwrap();
    let rw = store
        .issue(2, initial.chats.as_ref().unwrap(), true)
        .await
        .unwrap();
    let router = router(
        App {
            tg: fake.clone(),
            store: store.clone(),
        },
        "mcp.example.com".into(),
    );

    assert_eq!(
        request(&router, None, None, "tools/list", json!({}))
            .await
            .0,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        request(
            &router,
            Some(&rw),
            Some("https://other.example.com"),
            "tools/list",
            json!({})
        )
        .await
        .0,
        StatusCode::FORBIDDEN
    );
    let (_, tools) = request(&router, Some(&rw), None, "tools/list", json!({})).await;
    assert_eq!(tools["result"]["tools"].as_array().unwrap().len(), 3);

    let page = call(&router, &ro, "list_chats", json!({"limit":1})).await;
    assert_eq!(
        page["result"]["structuredContent"]["next_after_chat_key"],
        "chat:1"
    );
    let page = call(
        &router,
        &ro,
        "list_chats",
        json!({"after_chat_key":"chat:1"}),
    )
    .await;
    assert_eq!(
        page["result"]["structuredContent"]["chats"][0]["chat_key"],
        "chat:2"
    );
    assert!(page["result"]["structuredContent"]["next_after_chat_key"].is_null());

    *fake.folders.lock().unwrap() = Some(vec![folder([chat(1), chat(3)])]);
    for key in ["chat:2", "chat:3", "chat:100"] {
        assert!(
            call(&router, &rw, "read_messages", json!({"chat_key":key}))
                .await
                .to_string()
                .contains("chat_not_found")
        );
        assert!(
            call(
                &router,
                &rw,
                "send_message",
                json!({"chat_key":key,"text":"hello"})
            )
            .await
            .to_string()
            .contains("chat_not_found")
        );
    }
    assert!(
        call(
            &router,
            &ro,
            "send_message",
            json!({"chat_key":"chat:1","text":"hello"})
        )
        .await
        .to_string()
        .contains("send_not_allowed")
    );
    assert_eq!(fake.reads.load(Ordering::SeqCst), 0);
    assert_eq!(fake.sends.load(Ordering::SeqCst), 0);
    assert!(call(&router, &ro, "read_messages", json!({"chat_key":"chat:1"})).await["result"]["structuredContent"]["messages"].is_array());
    assert_eq!(
        call(
            &router,
            &rw,
            "send_message",
            json!({"chat_key":"chat:1","text":"hello"})
        )
        .await["result"]["structuredContent"]["message_id"],
        123
    );
    *fake.folders.lock().unwrap() = None;
    assert!(
        call(
            &router,
            &rw,
            "send_message",
            json!({"chat_key":"chat:1","text":"hello"})
        )
        .await
        .to_string()
        .contains("telegram_unavailable")
    );
    assert_eq!(fake.sends.load(Ordering::SeqCst), 1);
    store
        .revoke(store.authenticate(&rw).await.unwrap().unwrap().id)
        .await
        .unwrap();
    assert_eq!(
        request(&router, Some(&rw), None, "tools/list", json!({}))
            .await
            .0,
        StatusCode::UNAUTHORIZED
    );
}

#[tokio::test]
async fn mcp_resolves_metadata_only_for_approved_current_chats() {
    let approved = folder([chat(1)]);
    let current = folder([chat(1), chat(2)]);
    let unrelated = Folder {
        id: 3,
        ..folder([chat(3)])
    };
    let fake = Arc::new(Fake {
        folders: Mutex::new(Some(vec![current, unrelated])),
        ..Fake::default()
    });
    let store = Arc::new(Store::open(std::path::Path::new(":memory:")).await.unwrap());
    let token = store
        .issue(2, &approved.chats.unwrap(), true)
        .await
        .unwrap();
    let router = router(
        App {
            tg: fake.clone(),
            store,
        },
        "mcp.example.com".into(),
    );

    for key in ["chat:2", "chat:3"] {
        *fake.unavailable_title.lock().unwrap() = Some(key.into());
        let page = call(&router, &token, "list_chats", json!({})).await;
        assert_eq!(
            page["result"]["structuredContent"]["chats"],
            json!([{"chat_key":"chat:1","title":"Chat 1"}])
        );
        let result = call(&router, &token, "read_messages", json!({"chat_key":key})).await;
        assert!(result.to_string().contains("chat_not_found"));
    }
    assert_eq!(fake.reads.load(Ordering::SeqCst), 0);

    *fake.unavailable_title.lock().unwrap() = Some("chat:3".into());
    let result = call(
        &router,
        &token,
        "read_messages",
        json!({"chat_key":"chat:1"}),
    )
    .await;
    assert!(result["result"]["structuredContent"]["messages"].is_array());

    *fake.unavailable_title.lock().unwrap() = Some("chat:1".into());
    let result = call(
        &router,
        &token,
        "read_messages",
        json!({"chat_key":"chat:1"}),
    )
    .await;
    assert!(result.to_string().contains("telegram_unavailable"));
    assert_eq!(fake.reads.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn admin_requires_same_origin_and_current_preview() {
    use base64::{Engine as _, engine::general_purpose::STANDARD};
    let initial = folder([chat(1)]);
    let fake = Arc::new(Fake {
        folders: Mutex::new(Some(vec![initial.clone()])),
        ..Fake::default()
    });
    let store = Arc::new(Store::open(std::path::Path::new(":memory:")).await.unwrap());
    let router = crate::admin::router(
        App {
            tg: fake.clone(),
            store: store.clone(),
        },
        "admin.example.com".into(),
        "test-password".into(),
    );
    let post = |path: &str, origin: &str, body: String| {
        router.clone().oneshot(
            Request::builder()
                .method("POST")
                .uri(path)
                .header(header::HOST, "admin.example.com")
                .header(header::ORIGIN, origin)
                .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
                .header(
                    header::AUTHORIZATION,
                    format!("Basic {}", STANDARD.encode("admin:test-password")),
                )
                .body(Body::from(body))
                .unwrap(),
        )
    };
    let issue = format!("folder_id=2&snapshot={}", crate::snapshot(&initial));
    assert_eq!(
        post("/tokens", "https://elsewhere.example.com", issue.clone())
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    *fake.folders.lock().unwrap() = Some(vec![folder([chat(1), chat(2)])]);
    let stale = post("/tokens", "https://admin.example.com", issue)
        .await
        .unwrap();
    assert!(
        String::from_utf8_lossy(&to_bytes(stale.into_body(), 8192).await.unwrap())
            .contains("no token issued")
    );
    assert!(store.list().await.unwrap().is_empty());
    let current = format!(
        "folder_id=2&snapshot={}&can_send=true",
        crate::snapshot(&folder([chat(1), chat(2)]))
    );
    let res = post("/tokens", "https://admin.example.com", current)
        .await
        .unwrap();
    assert_eq!(res.headers()[header::CACHE_CONTROL], "no-store");
    assert_eq!(res.status(), StatusCode::OK);
    let body = to_bytes(res.into_body(), 8192).await.unwrap();
    let body = std::str::from_utf8(&body).unwrap();
    let token = body
        .split_once("<pre>")
        .unwrap()
        .1
        .split_once("</pre>")
        .unwrap()
        .0;
    let grant = store.authenticate(token).await.unwrap().unwrap();
    assert!(grant.can_send);
    *fake.folders.lock().unwrap() = None;
    assert_eq!(
        post(
            &format!("/tokens/{}/revoke", grant.id),
            "https://admin.example.com",
            String::new()
        )
        .await
        .unwrap()
        .status(),
        StatusCode::SEE_OTHER
    );
    assert!(store.authenticate(token).await.unwrap().is_none());
}

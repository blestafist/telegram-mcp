use std::{
    collections::BTreeMap,
    sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

use anyhow::{Result, ensure};
use async_trait::async_trait;
use axum::body::{Body, to_bytes};
use grammers_client::tl::{enums::InputPeer, types::InputPeerChat};
use serde_json::{Value, json};
use tokio::sync::broadcast;
use tower::ServiceExt;

use super::*;
use crate::{Event, Folder, Message, Store, Telegram};

struct Fake {
    folders: Mutex<Option<Vec<Folder>>>,
    title_requests: Mutex<Vec<Vec<String>>>,
    unavailable_title: Mutex<Option<String>>,
    reads: AtomicUsize,
    searches: Mutex<Vec<(String, Option<i32>, usize)>>,
    sends: AtomicUsize,
    events: broadcast::Sender<Event>,
}

impl Default for Fake {
    fn default() -> Self {
        let (events, _) = broadcast::channel(64);
        Self {
            folders: Mutex::new(None),
            title_requests: Mutex::new(Vec::new()),
            unavailable_title: Mutex::new(None),
            reads: AtomicUsize::new(0),
            searches: Mutex::new(Vec::new()),
            sends: AtomicUsize::new(0),
            events,
        }
    }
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

    async fn chat_titles(&self, peers: &Peers) -> Result<BTreeMap<String, String>> {
        self.title_requests
            .lock()
            .unwrap()
            .push(peers.keys().cloned().collect());
        ensure!(
            self.unavailable_title
                .lock()
                .unwrap()
                .as_ref()
                .is_none_or(|key| !peers.contains_key(key)),
            "peer metadata unavailable"
        );
        Ok(titles(peers))
    }

    async fn read(&self, _: InputPeer, _: Option<i32>, _: usize) -> Result<Page> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        Ok(Page {
            messages: Vec::new(),
            next_before_message_id: None,
        })
    }
    async fn search(
        &self,
        peer: InputPeer,
        query: &str,
        before: Option<i32>,
        limit: usize,
    ) -> Result<Page> {
        self.searches
            .lock()
            .unwrap()
            .push((query.to_owned(), before, limit));
        ensure!(matches!(peer, InputPeer::Chat(x) if x.chat_id == 1));
        Ok(Page {
            messages: vec![Message {
                message_id: if before.is_none() { 8 } else { 4 },
                sent_at: "2026-01-01T00:00:00Z".into(),
                text: Some(format!("Сообщение про {query}")),
            }],
            next_before_message_id: before.is_none().then_some(8),
        })
    }

    async fn send(&self, peer: InputPeer, text: String) -> Result<i32> {
        ensure!(matches!(peer, InputPeer::Chat(x) if x.chat_id == 1) && text == "hello");
        self.sends.fetch_add(1, Ordering::SeqCst);
        Ok(123)
    }

    fn subscribe_events(&self) -> broadcast::Receiver<Event> {
        self.events.subscribe()
    }
}

fn chat(id: i64) -> (String, InputPeer) {
    (format!("chat:{id}"), InputPeerChat { chat_id: id }.into())
}

fn folder(chats: impl IntoIterator<Item = (String, InputPeer)>) -> Folder {
    Folder {
        id: 2,
        title: "IM".into(),
        chats: Some(chats.into_iter().collect()),
    }
}

fn titles(peers: &Peers) -> BTreeMap<String, String> {
    peers
        .keys()
        .map(|key| (key.clone(), format!("Chat {}", &key["chat:".len()..])))
        .collect()
}

fn snapshot(folder: Folder) -> String {
    let titles = titles(folder.chats.as_ref().unwrap());
    crate::snapshot(&folder.with_titles(&titles))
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
    let unrelated = Folder {
        id: 3,
        ..folder([chat(100)])
    };
    let fake = Arc::new(Fake {
        folders: Mutex::new(Some(vec![initial.clone(), unrelated.clone()])),
        unavailable_title: Mutex::new(Some("chat:100".into())),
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
    let tools = tools["result"]["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 5);
    assert!(tools.iter().any(|tool| {
        tool["name"] == "search_messages" && tool["annotations"]["readOnlyHint"] == true
    }));
    assert!(tools.iter().any(|tool| {
        tool["name"] == "event_wait" && tool["annotations"]["readOnlyHint"] == true
    }));

    let page = call(&router, &ro, "list_chats", json!({"limit":1})).await;
    assert_eq!(
        page["result"]["structuredContent"]["next_after_chat_key"],
        "chat:1"
    );
    assert_eq!(
        page["result"]["structuredContent"]["chats"][0]["title"],
        "Chat 1"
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

    *fake.folders.lock().unwrap() = Some(vec![folder([chat(1), chat(3)]), unrelated]);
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
    assert_eq!(
        *fake.title_requests.lock().unwrap(),
        [vec!["chat:1".to_owned()], vec!["chat:2".to_owned()]]
    );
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
        .issue(approved.id, approved.chats.as_ref().unwrap(), false)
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

    *fake.unavailable_title.lock().unwrap() = Some("chat:1".into());
    let page = call(&router, &token, "list_chats", json!({})).await;
    assert!(page.to_string().contains("telegram_unavailable"));

    let result = call(
        &router,
        &token,
        "read_messages",
        json!({"chat_key":"chat:1"}),
    )
    .await;
    assert!(result["result"]["structuredContent"]["messages"].is_array());
    assert_eq!(fake.reads.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn search_uses_the_current_grant_and_pages_one_chat() {
    let initial = folder([chat(1), chat(2)]);
    let fake = Arc::new(Fake {
        folders: Mutex::new(Some(vec![folder([chat(1), chat(3)])])),
        ..Fake::default()
    });
    let store = Arc::new(Store::open(std::path::Path::new(":memory:")).await.unwrap());
    let token = store
        .issue(initial.id, initial.chats.as_ref().unwrap(), false)
        .await
        .unwrap();
    let router = router(
        App {
            tg: fake.clone(),
            store,
        },
        "mcp.example.com".into(),
    );

    for key in ["chat:2", "chat:3", "chat:100"] {
        let response = call(
            &router,
            &token,
            "search_messages",
            json!({"chat_key":key,"query":"встречу"}),
        )
        .await;
        assert!(response.to_string().contains("chat_not_found"));
    }
    for (arguments, error) in [
        (
            json!({"chat_key":"chat:1","query":"  "}),
            "query must not be blank",
        ),
        (
            json!({"chat_key":"chat:1","query":"встречу","limit":51}),
            "limit out of range",
        ),
        (
            json!({"chat_key":"chat:1","query":"встречу","before_message_id":0}),
            "before_message_id must be positive",
        ),
    ] {
        let response = call(&router, &token, "search_messages", arguments).await;
        assert!(response.to_string().contains(error), "{response}");
    }
    assert!(fake.searches.lock().unwrap().is_empty());

    let response = call(
        &router,
        &token,
        "search_messages",
        json!({"chat_key":"chat:1","query":"  встречу  ","limit":1}),
    )
    .await;
    let first = &response["result"]["structuredContent"];
    assert_eq!(first["messages"][0]["message_id"], 8);
    assert_eq!(first["messages"][0]["text"], "Сообщение про встречу");
    let cursor = &first["next_before_message_id"];
    assert_eq!(*cursor, 8);

    let response = call(
        &router,
        &token,
        "search_messages",
        json!({"chat_key":"chat:1","query":"встречу","before_message_id":cursor}),
    )
    .await;
    let second = &response["result"]["structuredContent"];
    assert_eq!(second["messages"][0]["message_id"], 4);
    assert!(second["next_before_message_id"].is_null());

    *fake.folders.lock().unwrap() = None;
    let response = call(
        &router,
        &token,
        "search_messages",
        json!({"chat_key":"chat:1","query":"встречу"}),
    )
    .await;
    assert!(response.to_string().contains("telegram_unavailable"));
    assert_eq!(
        *fake.searches.lock().unwrap(),
        [("встречу".into(), None, 1), ("встречу".into(), Some(8), 20)]
    );
    assert!(fake.title_requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn event_wait_delivers_only_approved_current_chat_events() {
    let approved = folder([chat(1), chat(2)]);
    let fake = Arc::new(Fake {
        folders: Mutex::new(Some(vec![folder([chat(1), chat(3)])])),
        ..Fake::default()
    });
    let store = Arc::new(Store::open(std::path::Path::new(":memory:")).await.unwrap());
    let token = store
        .issue(approved.id, approved.chats.as_ref().unwrap(), false)
        .await
        .unwrap();
    let router = router(
        App {
            tg: fake.clone(),
            store,
        },
        "mcp.example.com".into(),
    );

    for (arguments, error) in [
        (json!({"timeout_seconds":0}), "timeout_seconds out of range"),
        (
            json!({"timeout_seconds":86401}),
            "timeout_seconds out of range",
        ),
        (json!({"chat_key":"chat:2"}), "chat_not_found"),
        (json!({"chat_key":"chat:3"}), "chat_not_found"),
    ] {
        let response = call(&router, &token, "event_wait", arguments).await;
        assert!(response.to_string().contains(error), "{response}");
    }

    let waiting = {
        let router = router.clone();
        let token = token.clone();
        tokio::spawn(async move {
            call(
                &router,
                &token,
                "event_wait",
                json!({"chat_key":"chat:1","timeout_seconds":5}),
            )
            .await
        })
    };
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        while fake.events.receiver_count() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    for (key, id) in [("chat:3", 5), ("chat:2", 6), ("chat:1", 7)] {
        fake.events
            .send(Event {
                chat_key: key.into(),
                message_id: id,
                sent_at: "2026-01-01T00:00:00Z".into(),
                text: Some("hello".into()),
            })
            .unwrap();
    }
    let response = waiting.await.unwrap();
    assert_eq!(
        response["result"]["structuredContent"]["event"],
        json!({
            "chat_key": "chat:1",
            "message_id": 7,
            "sent_at": "2026-01-01T00:00:00Z",
            "text": "hello"
        })
    );
    assert_eq!(fake.reads.load(Ordering::SeqCst), 0);
    assert!(fake.title_requests.lock().unwrap().is_empty());

    let removed = {
        let router = router.clone();
        let token = token.clone();
        tokio::spawn(async move {
            call(
                &router,
                &token,
                "event_wait",
                json!({"chat_key":"chat:1","timeout_seconds":5}),
            )
            .await
        })
    };
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        while fake.events.receiver_count() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    *fake.folders.lock().unwrap() = Some(vec![folder([chat(2)])]);
    fake.events
        .send(Event {
            chat_key: "chat:1".into(),
            message_id: 8,
            sent_at: "2026-01-01T00:00:01Z".into(),
            text: None,
        })
        .unwrap();
    let response = removed.await.unwrap();
    assert!(
        response.to_string().contains("chat_not_found"),
        "{response}"
    );
    assert_eq!(fake.reads.load(Ordering::SeqCst), 0);

    *fake.folders.lock().unwrap() = Some(vec![folder([chat(1)])]);
    let response = call(&router, &token, "event_wait", json!({"timeout_seconds":1})).await;
    assert!(response["result"]["structuredContent"]["event"].is_null());
    assert_eq!(fake.reads.load(Ordering::SeqCst), 0);

    *fake.folders.lock().unwrap() = None;
    let response = call(&router, &token, "event_wait", json!({})).await;
    assert!(response.to_string().contains("telegram_unavailable"));
    assert_eq!(fake.reads.load(Ordering::SeqCst), 0);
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
    let issue = format!("folder_id=2&snapshot={}", snapshot(initial));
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
        snapshot(folder([chat(1), chat(2)]))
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

mod admin;
mod mcp;
mod store;
mod telegram;

use std::{
    collections::BTreeMap,
    env, fs,
    os::unix::fs::{DirBuilderExt, MetadataExt},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result, ensure};
use async_trait::async_trait;
use grammers_client::tl::enums::InputPeer;
use schemars::JsonSchema;
use serde::Serialize;
use sha2::{Digest, Sha256};
use store::{Grant, Store};

const TELEGRAM_TIMEOUT: Duration = Duration::from_secs(12);

#[derive(Clone)]
struct App {
    tg: Arc<dyn Telegram>,
    store: Arc<Store>,
}

impl App {
    async fn folders(&self) -> Result<Vec<Folder>> {
        tokio::time::timeout(TELEGRAM_TIMEOUT, async {
            let mut folders = self.tg.folders().await?;
            self.resolve_titles(&mut folders).await?;
            Ok(folders)
        })
        .await?
    }

    async fn approved_chats(&self, grant: &Grant) -> Result<Option<BTreeMap<String, Chat>>> {
        tokio::time::timeout(TELEGRAM_TIMEOUT, async {
            let Some(mut folder) = self
                .tg
                .folders()
                .await?
                .into_iter()
                .find(|folder| folder.id == grant.folder_id)
            else {
                return Ok(None);
            };
            let Some(chats) = &mut folder.chats else {
                return Ok(None);
            };
            chats.retain(|key, _| grant.chats.binary_search(key).is_ok());
            self.resolve_titles(std::slice::from_mut(&mut folder))
                .await?;
            Ok(folder.chats)
        })
        .await?
    }

    async fn resolve_titles(&self, folders: &mut [Folder]) -> Result<()> {
        let mut peers = BTreeMap::new();
        for chats in folders.iter().filter_map(|folder| folder.chats.as_ref()) {
            for (key, chat) in chats {
                if let Some(previous) = peers.insert(key.as_str(), &chat.peer) {
                    ensure!(previous == &chat.peer, "conflicting Telegram folder peers");
                }
            }
        }
        if peers.is_empty() {
            return Ok(());
        }
        let titles = self
            .tg
            .titles(peers)
            .await
            .context("resolve Telegram folder peers")?;
        for folder in folders {
            if let Some(chats) = &mut folder.chats {
                if chats.keys().any(|key| !titles.contains_key(key)) {
                    folder.chats = None;
                    continue;
                }
                for (key, chat) in chats {
                    let title = &titles[key];
                    chat.title = if title.trim().is_empty() {
                        key.clone()
                    } else {
                        title.clone()
                    };
                }
            }
        }
        Ok(())
    }
}

#[derive(Clone)]
struct Chat {
    title: String,
    peer: InputPeer,
}

#[derive(Clone)]
struct Folder {
    id: i32,
    title: String,
    chats: Option<BTreeMap<String, Chat>>,
}

#[derive(Serialize, JsonSchema)]
struct Message {
    message_id: i32,
    sent_at: String,
    text: Option<String>,
}

#[derive(Serialize, JsonSchema)]
struct Page {
    messages: Vec<Message>,
    next_before_message_id: Option<i32>,
}

#[async_trait]
trait Telegram: Send + Sync {
    async fn folders(&self) -> Result<Vec<Folder>>;
    async fn titles(&self, peers: BTreeMap<&str, &InputPeer>) -> Result<BTreeMap<String, String>>;
    async fn read(&self, peer: InputPeer, before: Option<i32>, limit: usize) -> Result<Page>;
    async fn send(&self, peer: InputPeer, text: String) -> Result<i32>;
}

fn snapshot(folder: &Folder) -> String {
    let mut digest = Sha256::new();
    digest.update(folder.id.to_be_bytes());
    if let Some(chats) = &folder.chats {
        for (key, chat) in chats {
            for value in [key, &chat.title] {
                digest.update(value.len().to_be_bytes());
                digest.update(value.as_bytes());
            }
        }
    }
    hex::encode(digest.finalize())
}

#[tokio::main]
async fn main() -> Result<()> {
    let mode = env::args().nth(1).unwrap_or_else(|| "serve".into());
    ensure!(
        mode == "login" || mode == "serve",
        "usage: tg-server [login|serve]"
    );
    let path = PathBuf::from(required("TG_DATA_DIR")?);
    secure_dir(&path)?;
    let api_id = required("TG_API_ID")?
        .parse()
        .context("invalid TG_API_ID")?;
    let grants = path.join("access.sqlite3");
    if mode == "login" {
        ensure!(
            !grants.try_exists()?,
            "use a new TG_DATA_DIR to log in again; existing grants must not carry over"
        );
    }
    let live = telegram::Live::open(&path.join("telegram.session"), api_id).await?;
    if mode == "login" {
        live.login(&required("TG_API_HASH")?).await?;
        return Ok(());
    }
    ensure!(
        tokio::time::timeout(TELEGRAM_TIMEOUT, live.authorized()).await??,
        "run tg-server login first"
    );
    let app = App {
        tg: Arc::new(live),
        store: Arc::new(Store::open(&grants).await?),
    };
    let mcp_host = host("TG_MCP_HOST")?;
    let admin_host = host("TG_ADMIN_HOST")?;
    ensure!(
        admin_host != mcp_host,
        "admin and MCP hostnames must differ"
    );
    let password = required("TG_ADMIN_PASSWORD")?;
    ensure!(
        password.len() >= 32,
        "TG_ADMIN_PASSWORD must have at least 32 bytes"
    );
    let mcp = tokio::net::TcpListener::bind("127.0.0.1:8080").await?;
    let admin = tokio::net::TcpListener::bind("127.0.0.1:8081").await?;
    tokio::try_join!(
        axum::serve(mcp, mcp::router(app.clone(), mcp_host)).into_future(),
        axum::serve(admin, admin::router(app, admin_host, password)).into_future(),
    )?;
    Ok(())
}

fn required(name: &str) -> Result<String> {
    env::var(name).with_context(|| format!("set {name}"))
}

fn host(name: &str) -> Result<String> {
    let host = required(name)?;
    ensure!(
        host.len() <= 253
            && host.split('.').all(|label| {
                !label.is_empty()
                    && label.len() <= 63
                    && !label.starts_with('-')
                    && !label.ends_with('-')
                    && label
                        .bytes()
                        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            }),
        "invalid hostname in {name}"
    );
    Ok(host)
}

fn secure_dir(path: &Path) -> Result<()> {
    if !path.exists() {
        fs::DirBuilder::new().mode(0o700).create(path)?;
    }
    let metadata = fs::symlink_metadata(path)?;
    ensure!(
        metadata.is_dir() && metadata.mode() & 0o777 == 0o700,
        "TG_DATA_DIR must be a directory with mode 0700"
    );
    Ok(())
}

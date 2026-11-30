use std::{collections::BTreeMap, path::Path, time::SystemTime};

use anyhow::{Result, anyhow};
use libsql::{Builder, Connection, Row, params};
use sha2::{Digest, Sha256};
use tokio::sync::Mutex;

pub(crate) struct Store(Mutex<Connection>);

#[derive(Clone)]
pub(crate) struct Grant {
    pub id: i64,
    pub folder_id: i32,
    pub can_send: bool,
    pub expires_at: i64,
    pub revoked: bool,
    pub chats: Vec<String>,
}

impl Store {
    pub async fn open(path: &Path) -> Result<Self> {
        let db = Builder::new_local(path).build().await?.connect()?;
        db.execute(
            "CREATE TABLE IF NOT EXISTS grants (
                id INTEGER PRIMARY KEY, digest BLOB NOT NULL UNIQUE,
                folder_id INTEGER NOT NULL, can_send INTEGER NOT NULL,
                expires_at INTEGER NOT NULL, revoked INTEGER NOT NULL DEFAULT 0,
                chats TEXT NOT NULL
            )",
            (),
        )
        .await?;
        Ok(Self(Mutex::new(db)))
    }

    pub async fn issue(
        &self,
        folder_id: i32,
        chats: &BTreeMap<String, impl Sync>,
        can_send: bool,
    ) -> Result<String> {
        let mut bytes = [0; 32];
        getrandom::fill(&mut bytes).map_err(|_| anyhow!("secure RNG unavailable"))?;
        let token = hex::encode(bytes);
        self.0.lock().await.execute(
            "INSERT INTO grants (digest, folder_id, can_send, expires_at, chats) VALUES (?1, ?2, ?3, ?4, ?5)",
            params![Sha256::digest(token.as_bytes()).to_vec(), folder_id, can_send, now()? + 30 * 86400,
                serde_json::to_string(&chats.keys().collect::<Vec<_>>())?],
        ).await?;
        Ok(token)
    }

    pub async fn authenticate(&self, token: &str) -> Result<Option<Grant>> {
        if token.len() != 64 || !token.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Ok(None);
        }
        let db = self.0.lock().await;
        let mut rows = db
            .query(
                "SELECT id, folder_id, can_send, expires_at, revoked, chats FROM grants
             WHERE digest = ?1 AND revoked = 0 AND expires_at > ?2",
                params![Sha256::digest(token.as_bytes()).to_vec(), now()?],
            )
            .await?;
        let Some(row) = rows.next().await? else {
            return Ok(None);
        };
        let mut grant = grant(&row)?;
        grant.chats = serde_json::from_str(row.get_str(5)?)?;
        Ok(Some(grant))
    }

    pub async fn list(&self) -> Result<Vec<Grant>> {
        let db = self.0.lock().await;
        let mut rows = db
            .query(
                "SELECT id, folder_id, can_send, expires_at, revoked FROM grants ORDER BY id DESC",
                (),
            )
            .await?;
        let mut grants = Vec::new();
        while let Some(row) = rows.next().await? {
            grants.push(grant(&row)?);
        }
        Ok(grants)
    }

    pub async fn revoke(&self, id: i64) -> Result<()> {
        self.0
            .lock()
            .await
            .execute("UPDATE grants SET revoked = 1 WHERE id = ?1", [id])
            .await?;
        Ok(())
    }
}

fn grant(r: &Row) -> Result<Grant> {
    Ok(Grant {
        id: r.get(0)?,
        folder_id: r.get(1)?,
        can_send: r.get::<i64>(2)? != 0,
        expires_at: r.get(3)?,
        revoked: r.get::<i64>(4)? != 0,
        chats: Vec::new(),
    })
}

pub(crate) fn now() -> Result<i64> {
    Ok(SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)?
        .as_secs()
        .try_into()?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn expired_tokens_are_rejected() {
        let store = Store::open(Path::new(":memory:")).await.unwrap();
        let token = store
            .issue(2, &BTreeMap::<String, ()>::new(), false)
            .await
            .unwrap();
        assert!(store.authenticate(&token).await.unwrap().is_some());
        store
            .0
            .lock()
            .await
            .execute("UPDATE grants SET expires_at = 0", ())
            .await
            .unwrap();
        assert!(store.authenticate(&token).await.unwrap().is_none());
    }
}

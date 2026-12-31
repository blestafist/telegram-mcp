use std::{
    collections::{BTreeMap, BTreeSet},
    io::{self, Write},
    path::Path,
    sync::Arc,
};

use anyhow::{Context, Result, bail, ensure};
use grammers_client::{
    Client, SignInError,
    client::{ClientConfiguration, MessageIter, SearchIter},
    tl,
    update::Update,
};
use grammers_mtsender::{ConnectionParams, NoRetries, SenderPool};
use grammers_session::{
    storages::SqliteSession,
    types::{PeerId, PeerKind},
};
use tl::enums::{DialogFilter, InputPeer, TextWithEntities, Update as RawUpdate, Updates};
use tokio::sync::broadcast;

use crate::{Event, Folder, Message, Page, Peers, Telegram};

pub(crate) struct Live {
    client: Client,
    events: broadcast::Sender<Event>,
}

impl Live {
    pub(crate) async fn open(path: &Path, api_id: i32) -> Result<Self> {
        let session = Arc::new(
            SqliteSession::open(path)
                .await
                .context("open Telegram session")?,
        );
        let SenderPool {
            runner,
            handle,
            updates,
            ..
        } = SenderPool::with_configuration(
            session,
            api_id,
            ConnectionParams {
                retry_policy: Box::new(NoRetries),
                ..Default::default()
            },
        );
        tokio::spawn(runner.run());
        let client = Client::with_configuration(
            handle,
            ClientConfiguration {
                auto_cache_peers: false,
            },
        );
        let (events, _) = broadcast::channel(256);
        let event_client = client.clone();
        let event_tx = events.clone();
        tokio::spawn(async move {
            let Ok(mut stream) = event_client
                .stream_updates(
                    updates,
                    grammers_mtsender::UpdatesConfiguration { catch_up: false },
                )
                .await
            else {
                return;
            };
            loop {
                match stream.next().await {
                    Ok(Update::NewMessage(message)) => {
                        if message.outgoing() {
                            continue;
                        }
                        let Some(chat_key) = peer_chat_key(message.peer_id()) else {
                            continue;
                        };
                        let text = message.text();
                        let _ = event_tx.send(Event {
                            chat_key,
                            message_id: message.id(),
                            sent_at: message.date().to_string(),
                            text: (!text.is_empty()).then(|| text.to_owned()),
                        });
                    }
                    Ok(_) => {}
                    Err(grammers_mtsender::InvocationError::Dropped(_)) => break,
                    Err(_) => tokio::time::sleep(std::time::Duration::from_secs(1)).await,
                }
            }
        });
        Ok(Self { client, events })
    }

    pub(crate) async fn authorized(&self) -> Result<bool> {
        Ok(self.client.is_authorized().await?)
    }

    pub(crate) async fn login(&self, api_hash: &str) -> Result<()> {
        if self.authorized().await? {
            println!("Telegram session already authorized.");
            return Ok(());
        }

        print!("Phone number in international format: ");
        io::stdout().flush()?;
        let mut phone = String::new();
        io::stdin().read_line(&mut phone)?;
        ensure!(!phone.trim().is_empty(), "phone number is required");
        let token = self
            .client
            .request_login_code(phone.trim(), api_hash)
            .await
            .context("request Telegram login code")?;
        let code = rpassword::prompt_password("Telegram login code: ")?;
        match self.client.sign_in(&token, code.trim()).await {
            Ok(_) => {}
            Err(SignInError::PasswordRequired(token)) => {
                let password = rpassword::prompt_password("Telegram 2FA password: ")?;
                self.client
                    .check_password(token, password)
                    .await
                    .map_err(|error| anyhow::anyhow!("{error}"))?;
            }
            Err(error) => bail!("{error}"),
        }
        println!("Telegram session authorized.");
        Ok(())
    }
}

fn take_chats(result: tl::enums::messages::Chats) -> Vec<tl::enums::Chat> {
    match result {
        tl::enums::messages::Chats::Chats(result) => result.chats,
        tl::enums::messages::Chats::Slice(result) => result.chats,
    }
}

fn direct_peer(peer: &InputPeer) -> Option<(&'static str, PeerId)> {
    match peer {
        InputPeer::User(user) if user.access_hash != 0 => {
            Some(("user", PeerId::user(user.user_id)?))
        }
        InputPeer::Chat(chat) => Some(("chat", PeerId::chat(chat.chat_id)?)),
        InputPeer::Channel(channel) if channel.access_hash != 0 => {
            Some(("channel", PeerId::channel(channel.channel_id)?))
        }
        // Self has no bare ID and may alias an included or excluded user.
        _ => None,
    }
}

fn chat_key(peer: &InputPeer) -> Option<String> {
    let (kind, id) = direct_peer(peer)?;
    Some(format!("{kind}:{}", id.bare_id()?))
}

fn peer_chat_key(peer: PeerId) -> Option<String> {
    let kind = match peer.kind() {
        PeerKind::User => "user",
        PeerKind::Chat => "chat",
        PeerKind::Channel => "channel",
    };
    Some(format!("{kind}:{}", peer.bare_id()?))
}

fn explicit_members(filter: &tl::types::DialogFilter) -> Option<Peers> {
    if filter.contacts
        || filter.non_contacts
        || filter.groups
        || filter.broadcasts
        || filter.bots
        || filter.exclude_muted
        || filter.exclude_read
        || filter.exclude_archived
    {
        return None;
    }
    let excluded = filter
        .exclude_peers
        .iter()
        .map(chat_key)
        .collect::<Option<BTreeSet<_>>>()?;
    let mut members = Peers::new();
    for peer in filter.include_peers.iter().chain(&filter.pinned_peers) {
        let key = chat_key(peer)?;
        if excluded.contains(&key) {
            continue;
        }
        if let Some(existing) = members.insert(key, peer.clone())
            && existing != *peer
        {
            return None;
        }
    }
    Some(members)
}

fn folder(filter: DialogFilter) -> Option<Folder> {
    let (id, TextWithEntities::Entities(title), chats) = match filter {
        DialogFilter::Filter(filter) => {
            let chats = explicit_members(&filter);
            (filter.id, filter.title, chats)
        }
        DialogFilter::Chatlist(filter) => (filter.id, filter.title, None),
        DialogFilter::Default => return None,
    };
    Some(Folder {
        id,
        title: title.text,
        chats,
    })
}

fn send_receipt(updates: Updates, random_id: i64) -> Option<i32> {
    let updates = match &updates {
        Updates::UpdateShortSentMessage(message) => return (message.id > 0).then_some(message.id),
        Updates::Updates(updates) => &updates.updates[..],
        Updates::Combined(updates) => &updates.updates[..],
        Updates::UpdateShort(update) => std::slice::from_ref(&update.update),
        _ => return None,
    };
    let mut ids = updates.iter().filter_map(|update| match update {
        RawUpdate::MessageId(message) if message.random_id == random_id => Some(message.id),
        _ => None,
    });
    let id = ids.next()?;
    (id > 0 && ids.next().is_none()).then_some(id)
}

#[async_trait::async_trait]
impl Telegram for Live {
    fn subscribe_events(&self) -> broadcast::Receiver<Event> {
        self.events.subscribe()
    }

    async fn folders(&self) -> Result<Vec<Folder>> {
        let tl::enums::messages::DialogFilters::Filters(filters) = self
            .client
            .invoke(&tl::functions::messages::GetDialogFilters {})
            .await
            .context("fetch Telegram dialog filters")?;
        let folders: Vec<_> = filters.filters.into_iter().filter_map(folder).collect();
        let mut ids = BTreeSet::new();
        ensure!(
            folders.iter().all(|folder| ids.insert(folder.id)),
            "duplicate Telegram folder ID"
        );
        Ok(folders)
    }

    async fn chat_titles(&self, peers: &Peers) -> Result<BTreeMap<String, String>> {
        let mut users = Vec::new();
        let mut groups = Vec::new();
        let mut channels = Vec::new();
        for peer in peers.values() {
            match peer {
                InputPeer::User(user) => {
                    users.push(tl::enums::InputUser::User(tl::types::InputUser {
                        user_id: user.user_id,
                        access_hash: user.access_hash,
                    }))
                }
                InputPeer::Chat(group) => groups.push(group.chat_id),
                InputPeer::Channel(channel) => {
                    channels.push(tl::enums::InputChannel::Channel(tl::types::InputChannel {
                        channel_id: channel.channel_id,
                        access_hash: channel.access_hash,
                    }))
                }
                _ => bail!("unsupported Telegram peer"),
            }
        }

        let mut titles = BTreeMap::new();
        for chunk in users.chunks(100) {
            for user in self
                .client
                .invoke(&tl::functions::users::GetUsers { id: chunk.to_vec() })
                .await?
            {
                if let tl::enums::User::User(user) = user
                    && !user.deleted
                {
                    let name = [user.first_name, user.last_name]
                        .into_iter()
                        .flatten()
                        .filter(|part| !part.trim().is_empty())
                        .collect::<Vec<_>>()
                        .join(" ");
                    titles.insert(format!("user:{}", user.id), name);
                }
            }
        }
        for chunk in groups.chunks(100) {
            let result = self
                .client
                .invoke(&tl::functions::messages::GetChats { id: chunk.to_vec() })
                .await?;
            for chat in take_chats(result) {
                if let tl::enums::Chat::Chat(chat) = chat
                    && !chat.deactivated
                    && chat.migrated_to.is_none()
                {
                    titles.insert(format!("chat:{}", chat.id), chat.title);
                }
            }
        }
        for chunk in channels.chunks(100) {
            let result = self
                .client
                .invoke(&tl::functions::channels::GetChannels { id: chunk.to_vec() })
                .await?;
            for chat in take_chats(result) {
                match chat {
                    tl::enums::Chat::Channel(channel) => {
                        titles.insert(format!("channel:{}", channel.id), channel.title);
                    }
                    tl::enums::Chat::Community(community) => {
                        titles.insert(format!("channel:{}", community.id), community.title);
                    }
                    _ => {}
                }
            }
        }
        titles.retain(|key, title| {
            if title.trim().is_empty() {
                title.clone_from(key);
            }
            peers.contains_key(key)
        });
        Ok(titles)
    }

    async fn read(&self, peer: InputPeer, before: Option<i32>, limit: usize) -> Result<Page> {
        let (_, expected_peer) = direct_peer(&peer).context("unsupported Telegram peer")?;
        let history = self
            .client
            .iter_messages(peer)
            .offset_id(before.unwrap_or(0));
        message_page(
            MessageSource::History(history),
            expected_peer,
            before,
            limit,
        )
        .await
    }

    async fn search(
        &self,
        peer: InputPeer,
        query: &str,
        before: Option<i32>,
        limit: usize,
    ) -> Result<Page> {
        let (_, expected_peer) = direct_peer(&peer).context("unsupported Telegram peer")?;
        ensure!(!query.trim().is_empty(), "invalid search query");
        let matches = self
            .client
            .search_messages(peer)
            .query(query)
            .offset_id(before.unwrap_or(0));
        message_page(MessageSource::Search(matches), expected_peer, before, limit).await
    }

    async fn send(&self, peer: InputPeer, text: String) -> Result<i32> {
        direct_peer(&peer).context("unsupported Telegram peer")?;
        ensure!(
            !text.trim().is_empty() && text.chars().count() <= 4096,
            "invalid message text"
        );
        let random_id =
            getrandom::u64().map_err(|_| anyhow::anyhow!("generate Telegram send ID"))? as i64;
        let updates = self
            .client
            .invoke(&tl::functions::messages::SendMessage {
                no_webpage: true,
                silent: false,
                background: false,
                clear_draft: false,
                noforwards: false,
                update_stickersets_order: false,
                invert_media: false,
                allow_paid_floodskip: false,
                peer,
                reply_to: None,
                message: text,
                random_id,
                reply_markup: None,
                entities: None,
                schedule_date: None,
                schedule_repeat_period: None,
                send_as: None,
                quick_reply_shortcut: None,
                effect: None,
                allow_paid_stars: None,
                suggested_post: None,
                rich_message: None,
            })
            .await
            .context("Telegram send unconfirmed")?;
        send_receipt(updates, random_id).context("Telegram send unconfirmed: missing message ID")
    }
}

enum MessageSource {
    History(MessageIter),
    Search(SearchIter),
}

async fn message_page(
    mut source: MessageSource,
    expected_peer: PeerId,
    before: Option<i32>,
    limit: usize,
) -> Result<Page> {
    ensure!((1..=50).contains(&limit), "invalid message limit");
    ensure!(before.is_none_or(|id| id > 0), "invalid message cursor");
    let mut messages: Vec<Message> = Vec::with_capacity(limit);
    let mut previous = before;
    let mut next_before_message_id = None;
    while let Some(message) = match &mut source {
        MessageSource::History(history) => history.next().await,
        MessageSource::Search(matches) => matches.next().await,
    }
    .context("fetch Telegram messages")?
    {
        let message_id = message.id();
        ensure!(
            message_id > 0 && previous.is_none_or(|id| message_id < id),
            "invalid Telegram message order"
        );
        previous = Some(message_id);
        if matches!(message.raw, tl::enums::Message::Empty(_)) {
            continue;
        }
        ensure!(
            message.peer_id() == expected_peer,
            "unexpected Telegram message peer"
        );
        if messages.len() == limit {
            next_before_message_id = messages.last().map(|message| message.message_id);
            break;
        }
        let text = message.text();
        messages.push(Message {
            message_id,
            sent_at: message.date().to_string(),
            text: (!text.is_empty()).then(|| text.to_owned()),
        });
    }
    Ok(Page {
        messages,
        next_before_message_id,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn filter() -> tl::types::DialogFilter {
        let user: InputPeer = tl::types::InputPeerUser {
            user_id: 7,
            access_hash: 1,
        }
        .into();
        let group: InputPeer = tl::types::InputPeerChat { chat_id: 7 }.into();
        tl::types::DialogFilter {
            contacts: false,
            non_contacts: false,
            groups: false,
            broadcasts: false,
            bots: false,
            exclude_muted: false,
            exclude_read: false,
            exclude_archived: false,
            title_noanimate: false,
            id: 2,
            title: tl::types::TextWithEntities {
                text: "Inbox".into(),
                entities: vec![],
            }
            .into(),
            emoticon: None,
            color: None,
            pinned_peers: vec![user.clone(), group.clone()],
            include_peers: vec![user, tl::types::InputPeerChat { chat_id: 9 }.into()],
            exclude_peers: vec![group],
        }
    }

    #[test]
    fn members_include_pins_and_deduplicate_by_typed_id_before_exclusion() {
        let mut filter = filter();
        filter
            .pinned_peers
            .push(tl::types::InputPeerChat { chat_id: 8 }.into());
        let members = explicit_members(&filter).unwrap();
        let keys: Vec<_> = members.keys().map(String::as_str).collect();
        assert_eq!(keys, ["chat:8", "chat:9", "user:7"]);
    }

    #[test]
    fn dynamic_and_unusable_peer_filters_fail_closed() {
        let mut filter = filter();
        filter.exclude_muted = true;
        assert!(explicit_members(&filter).is_none());
        filter.exclude_muted = false;
        filter.exclude_peers.push(InputPeer::PeerSelf);
        assert!(explicit_members(&filter).is_none());
        filter.exclude_peers.pop();
        filter.include_peers.push(
            tl::types::InputPeerChannel {
                channel_id: 9,
                access_hash: 0,
            }
            .into(),
        );
        assert!(explicit_members(&filter).is_none());
    }

    #[test]
    fn send_receipt_requires_a_matching_positive_id() {
        let updates = |id, random_id| {
            tl::types::Updates {
                updates: vec![tl::types::UpdateMessageId { id, random_id }.into()],
                users: vec![],
                chats: vec![],
                date: 0,
                seq: 0,
            }
            .into()
        };
        assert_eq!(send_receipt(updates(7, 42), 42), Some(7));
        assert_eq!(send_receipt(updates(7, 43), 42), None);
        assert_eq!(send_receipt(updates(0, 42), 42), None);
    }
}

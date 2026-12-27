//! Локальное хранилище: ник, постоянный SecretKey, закреплённые серверы,
//! друзья, история чата и входящие заявки.
//!
//! Данные лежат в `messenger_data.json` рядом с исполняемым файлом.
//! Все новые поля помечены `#[serde(default)]`, поэтому старые файлы
//! загружаются без ошибок.

use std::collections::HashMap;
use std::fs;
use std::path::PathBuf;

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

use crate::models::{
    hex_decode, hex_encode, new_id, ChatMessage, PendingRequest, RequestKind,
    SavedFriend, SavedServer,
};

/// Имя файла хранилища.
const DATA_FILE: &str = "messenger_data.json";

/// Корневая структура файла `messenger_data.json`.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct StorageData {
    /// Ник пользователя.
    #[serde(default)]
    nickname: String,
    /// Постоянный SecretKey в hex (32 байта).
    #[serde(default)]
    secret_key_hex: String,
    /// Закреплённые серверы с историей.
    #[serde(default)]
    servers: Vec<SavedServer>,
    /// Сохранённые друзья (для личных чатов).
    #[serde(default)]
    friends: Vec<SavedFriend>,
    /// Входящие заявки в друзья и на серверы.
    #[serde(default)]
    pending_requests: Vec<PendingRequest>,
}

impl Default for StorageData {
    fn default() -> Self {
        Self {
            nickname: String::new(),
            secret_key_hex: String::new(),
            servers: Vec::new(),
            friends: Vec::new(),
            pending_requests: Vec::new(),
        }
    }
}

/// Высокоуровневый API хранилища.
pub struct Storage {
    path: PathBuf,
    data: StorageData,
}

impl Storage {
    /// Открывает (или создаёт) хранилище по пути по умолчанию.
    pub fn open_default() -> Result<Self> {
        Self::open(PathBuf::from(DATA_FILE))
    }

    /// Открывает хранилище по указанному пути.
    pub fn open(path: PathBuf) -> Result<Self> {
        let data = if path.exists() {
            let raw = fs::read_to_string(&path)
                .with_context(|| format!("чтение {}", path.display()))?;
            serde_json::from_str::<StorageData>(&raw)
                .with_context(|| format!("парсинг {}", path.display()))?
        } else {
            StorageData::default()
        };

        let mut storage = Self { path, data };

        for server in &mut storage.data.servers {
            normalize_history(&mut server.history);
        }

        if !storage.path.exists() {
            storage.save()?;
        }

        Ok(storage)
    }

    /// Сохраняет данные на диск (атомарно через временный файл).
    pub fn save(&self) -> Result<()> {
        let raw = serde_json::to_string_pretty(&self.data)
            .context("сериализация StorageData")?;

        let tmp_path = self.path.with_extension("json.tmp");
        fs::write(&tmp_path, raw)
            .with_context(|| format!("запись {}", tmp_path.display()))?;

        if self.path.exists() {
            let _ = fs::remove_file(&self.path);
        }

        fs::rename(&tmp_path, &self.path).with_context(|| {
            format!(
                "переименование {} → {}",
                tmp_path.display(),
                self.path.display()
            )
        })?;

        Ok(())
    }

    // --- Ник ---------------------------------------------------------------

    pub fn get_or_init_nickname(&mut self) -> Result<String> {
        if self.data.nickname.trim().is_empty() {
            self.data.nickname = generate_nickname();
            self.save()?;
        }
        Ok(self.data.nickname.clone())
    }

    pub fn set_nickname(&mut self, nickname: &str) -> Result<()> {
        let trimmed = nickname.trim();
        if !trimmed.is_empty() {
            self.data.nickname = trimmed.to_string();
            self.save()?;
        }
        Ok(())
    }

    pub fn nickname(&self) -> &str {
        &self.data.nickname
    }

    // --- Постоянный SecretKey ----------------------------------------------

    pub fn get_or_init_secret_key(&mut self) -> Result<[u8; 32]> {
        if self.data.secret_key_hex.is_empty() {
            let mut bytes = [0u8; 32];
            use rand::RngCore;
            rand::thread_rng().fill_bytes(&mut bytes);
            self.data.secret_key_hex = hex_encode(&bytes);
            self.save()?;
            return Ok(bytes);
        }

        let decoded = hex_decode(&self.data.secret_key_hex)
            .map_err(|e| anyhow::anyhow!("secret_key_hex: {e}"))?;
        if decoded.len() != 32 {
            return Err(anyhow::anyhow!(
                "secret_key_hex должен содержать 32 байта, а содержит {}",
                decoded.len()
            ));
        }
        let mut bytes = [0u8; 32];
        bytes.copy_from_slice(&decoded);
        Ok(bytes)
    }

    pub fn secret_key_hex(&self) -> &str {
        &self.data.secret_key_hex
    }

    // --- Серверы -----------------------------------------------------------

    pub fn servers(&self) -> &[SavedServer] {
        &self.data.servers
    }

    pub fn find_server(&self, name: &str) -> Option<&SavedServer> {
        self.data.servers.iter().find(|s| s.name == name)
    }

    pub fn find_server_mut(&mut self, name: &str) -> Option<&mut SavedServer> {
        self.data.servers.iter_mut().find(|s| s.name == name)
    }

    pub fn ensure_server(&mut self, name: &str) -> Result<()> {
        let trimmed = name.trim();
        if trimmed.is_empty() {
            return Ok(());
        }
        if self.find_server(trimmed).is_none() {
            self.data.servers.push(SavedServer::new(trimmed.to_string()));
            self.save()?;
        }
        Ok(())
    }

    pub fn remove_server(&mut self, name: &str) -> Result<bool> {
        let before = self.data.servers.len();
        self.data.servers.retain(|s| s.name != name);
        let removed = self.data.servers.len() != before;
        if removed {
            self.save()?;
        }
        Ok(removed)
    }

    // --- Владелец и эпоха --------------------------------------------------

    pub fn set_owner(&mut self, server_name: &str, owner_id: &str) -> Result<()> {
        self.ensure_server(server_name)?;
        if let Some(server) = self.find_server_mut(server_name.trim()) {
            if server.owner_id != owner_id {
                server.owner_id = owner_id.to_string();
                self.save()?;
            }
        }
        Ok(())
    }

    pub fn owner_id(&self, server_name: &str) -> String {
        self.find_server(server_name)
            .map(|s| s.owner_id.clone())
            .unwrap_or_default()
    }

    pub fn set_epoch(&mut self, server_name: &str, epoch: u64) -> Result<()> {
        self.ensure_server(server_name)?;
        if let Some(server) = self.find_server_mut(server_name.trim()) {
            if server.epoch != epoch {
                server.epoch = epoch;
                self.save()?;
            }
        }
        Ok(())
    }

    pub fn epoch(&self, server_name: &str) -> u64 {
        self.find_server(server_name)
            .map(|s| s.epoch)
            .unwrap_or(0)
    }

    // --- Баны --------------------------------------------------------------

    pub fn add_banned_peer(&mut self, server_name: &str, peer_id: &str) -> Result<()> {
        self.ensure_server(server_name)?;
        if let Some(server) = self.find_server_mut(server_name.trim()) {
            let pid = peer_id.to_string();
            if !server.banned_peers.contains(&pid) {
                server.banned_peers.push(pid);
                self.save()?;
            }
        }
        Ok(())
    }

    pub fn is_banned(&self, server_name: &str, peer_id: &str) -> bool {
        self.find_server(server_name)
            .map(|s| s.banned_peers.iter().any(|b| b == peer_id))
            .unwrap_or(false)
    }

    pub fn banned_peers(&self, server_name: &str) -> Vec<String> {
        self.find_server(server_name)
            .map(|s| s.banned_peers.clone())
            .unwrap_or_default()
    }

    // --- Пиры сервера ------------------------------------------------------

    pub fn set_last_known_peers(&mut self, server_name: &str, peers: Vec<String>) -> Result<()> {
        self.ensure_server(server_name)?;
        if let Some(server) = self.find_server_mut(server_name.trim()) {
            server.last_known_peers = peers;
            self.save()?;
        }
        Ok(())
    }

    pub fn add_last_known_peer(&mut self, server_name: &str, peer_id: &str) -> Result<()> {
        self.ensure_server(server_name)?;
        if let Some(server) = self.find_server_mut(server_name.trim()) {
            let pid = peer_id.to_string();
            if !server.last_known_peers.contains(&pid) {
                server.last_known_peers.push(pid);
                self.save()?;
            }
        }
        Ok(())
    }

    pub fn last_known_peers(&self, server_name: &str) -> Vec<String> {
        self.find_server(server_name)
            .map(|s| s.last_known_peers.clone())
            .unwrap_or_default()
    }

    // --- Друзья ------------------------------------------------------------

    pub fn friends(&self) -> &[SavedFriend] {
        &self.data.friends
    }

    pub fn add_friend(&mut self, id: &str, nickname: &str) -> Result<()> {
        let id = id.trim();
        if id.is_empty() {
            return Ok(());
        }
        let nickname = nickname.trim();

        if let Some(friend) = self.data.friends.iter_mut().find(|f| f.id == id) {
            if !nickname.is_empty() && friend.nickname != nickname {
                friend.nickname = nickname.to_string();
                self.save()?;
            }
        } else {
            self.data.friends.push(SavedFriend::new(id, nickname));
            self.save()?;
        }
        Ok(())
    }

    pub fn remove_friend(&mut self, id: &str) -> Result<bool> {
        let before = self.data.friends.len();
        self.data.friends.retain(|f| f.id != id);
        let removed = self.data.friends.len() != before;
        if removed {
            self.save()?;
        }
        Ok(removed)
    }

    pub fn find_friend(&self, id: &str) -> Option<&SavedFriend> {
        self.data.friends.iter().find(|f| f.id == id)
    }

    // --- Входящие заявки ---------------------------------------------------

    /// Все входящие заявки (в друзья и на серверы).
    pub fn pending_requests(&self) -> &[PendingRequest] {
        &self.data.pending_requests
    }

    /// Только заявки в друзья.
    pub fn friend_requests(&self) -> Vec<PendingRequest> {
        self.data
            .pending_requests
            .iter()
            .filter(|r| matches!(r.kind, RequestKind::Friend))
            .cloned()
            .collect()
    }

    /// Только заявки на серверы.
    pub fn server_requests(&self) -> Vec<PendingRequest> {
        self.data
            .pending_requests
            .iter()
            .filter(|r| matches!(r.kind, RequestKind::Server { .. }))
            .cloned()
            .collect()
    }

    /// Добавляет входящую заявку с дедупликацией по `(kind, from_id)`.
    ///
    /// Возвращает `true`, если заявка была добавлена, `false` — если
    /// такая уже есть (или пустая).
    pub fn add_pending_request(&mut self, req: PendingRequest) -> Result<bool> {
        if req.from_id.trim().is_empty() || req.id.trim().is_empty() {
            return Ok(false);
        }

        let exists = self
            .data
            .pending_requests
            .iter()
            .any(|r| r.kind == req.kind && r.from_id == req.from_id);

        if exists {
            return Ok(false);
        }

        self.data.pending_requests.push(req);
        self.save()?;
        Ok(true)
    }

    /// Удаляет заявку по `id`. Возвращает `true`, если она была найдена.
    pub fn remove_pending_request(&mut self, id: &str) -> Result<bool> {
        let before = self.data.pending_requests.len();
        self.data
            .pending_requests
            .retain(|r| r.id != id);
        let removed = self.data.pending_requests.len() != before;
        if removed {
            self.save()?;
        }
        Ok(removed)
    }

    // --- История -----------------------------------------------------------

    pub fn history(&self, server_name: &str) -> Vec<ChatMessage> {
        self.find_server(server_name)
            .map(|s| {
                let mut h = s.history.clone();
                normalize_history(&mut h);
                h
            })
            .unwrap_or_default()
    }

    pub fn add_messages(&mut self, server_name: &str, messages: &[ChatMessage]) -> Result<bool> {
        self.ensure_server(server_name)?;

        let server = match self.find_server_mut(server_name.trim()) {
            Some(s) => s,
            None => return Ok(false),
        };

        let before_len = server.history.len();
        server.history.extend(messages.iter().cloned());
        normalize_history(&mut server.history);
        let changed = server.history.len() != before_len;

        if changed {
            self.save()?;
        }
        Ok(changed)
    }

    pub fn clear_history(&mut self, server_name: &str) -> Result<()> {
        if let Some(server) = self.find_server_mut(server_name.trim()) {
            if !server.history.is_empty() {
                server.history.clear();
                self.save()?;
            }
        }
        Ok(())
    }
}

/// Удаляет дубликаты сообщений по `id` и сортирует по `timestamp_ms`.
pub fn normalize_history(history: &mut Vec<ChatMessage>) {
    let mut seen: HashMap<String, usize> = HashMap::new();
    let mut deduped: Vec<ChatMessage> = Vec::with_capacity(history.len());

    for msg in history.drain(..) {
        if !seen.contains_key(&msg.id) {
            seen.insert(msg.id.clone(), deduped.len());
            deduped.push(msg);
        }
    }

    deduped.sort_by_key(|m| m.timestamp_ms);
    *history = deduped;
}

/// Генерирует ник вида `User_XXXX` (4 hex-символа).
fn generate_nickname() -> String {
    let id = new_id();
    format!("User_{}", &id[..4].to_uppercase())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::MessageKind;

    fn tmp_path(tag: &str) -> PathBuf {
        let mut p = std::env::temp_dir();
        p.push(format!(
            "messenger_test_{}_{}.json",
            tag,
            std::process::id()
        ));
        let _ = fs::remove_file(&p);
        p
    }

    fn msg(id: &str, ts: u64, content: &str) -> ChatMessage {
        ChatMessage {
            id: id.to_string(),
            sender_id: "peer".to_string(),
            sender_name: "Peer".to_string(),
            content: content.to_string(),
            timestamp_ms: ts,
            kind: MessageKind::Text,
        }
    }

    #[test]
    fn nickname_autogenerated_when_empty() {
        let path = tmp_path("nick");
        let mut s = Storage::open(path.clone()).unwrap();
        let nick = s.get_or_init_nickname().unwrap();
        assert!(nick.starts_with("User_"));
        assert_eq!(nick.len(), 9);
        let nick2 = s.get_or_init_nickname().unwrap();
        assert_eq!(nick, nick2);
        let _ = fs::remove_file(path);
    }

    #[test]
    fn secret_key_is_persistent() {
        let path = tmp_path("secret");
        let first: [u8; 32];
        {
            let mut s = Storage::open(path.clone()).unwrap();
            first = s.get_or_init_secret_key().unwrap();
            assert!(!s.secret_key_hex().is_empty());
        }
        let mut s2 = Storage::open(path.clone()).unwrap();
        let second = s2.get_or_init_secret_key().unwrap();
        assert_eq!(first, second);
        let _ = fs::remove_file(path);
    }

    #[test]
    fn friends_persist_and_dedup() {
        let path = tmp_path("friends");
        {
            let mut s = Storage::open(path.clone()).unwrap();
            s.add_friend("peer-1", "Alice").unwrap();
            s.add_friend("peer-1", "Alice Updated").unwrap();
            s.add_friend("peer-2", "Bob").unwrap();
        }
        let s2 = Storage::open(path.clone()).unwrap();
        assert_eq!(s2.friends().len(), 2);
        assert_eq!(s2.find_friend("peer-1").unwrap().nickname, "Alice Updated");
        assert!(s2.remove_friend("peer-2").unwrap());
        assert!(!s2.remove_friend("peer-2").unwrap());
        let _ = fs::remove_file(path);
    }

    #[test]
    fn pending_requests_dedup_by_kind_and_from_id() {
        let path = tmp_path("requests");
        let mut s = Storage::open(path.clone()).unwrap();

        // Дубликат: тот же from_id, тот же kind — не добавляется.
        let r1 = PendingRequest::new("req-1", RequestKind::Friend, "peer-1", "Alice");
        let r2 = PendingRequest::new("req-2", RequestKind::Friend, "peer-1", "Alice");
        assert!(s.add_pending_request(r1).unwrap());
        assert!(!s.add_pending_request(r2).unwrap());
        assert_eq!(s.pending_requests().len(), 1);

        // Тот же from_id, но kind::Server — добавляется.
        let r3 = PendingRequest::new(
            "req-3",
            RequestKind::Server {
                server_name: "room-a".into(),
            },
            "peer-1",
            "Alice",
        );
        assert!(s.add_pending_request(r3).unwrap());
        assert_eq!(s.pending_requests().len(), 2);

        // Тот же from_id, другой сервер — тоже добавляется.
        let r4 = PendingRequest::new(
            "req-4",
            RequestKind::Server {
                server_name: "room-b".into(),
            },
            "peer-1",
            "Alice",
        );
        assert!(s.add_pending_request(r4).unwrap());
        assert_eq!(s.pending_requests().len(), 3);

        // Другой from_id с Friend — добавляется.
        let r5 = PendingRequest::new("req-5", RequestKind::Friend, "peer-2", "Bob");
        assert!(s.add_pending_request(r5).unwrap());
        assert_eq!(s.pending_requests().len(), 4);

        let _ = fs::remove_file(path);
    }

    #[test]
    fn pending_requests_filters_and_remove() {
        let path = tmp_path("requests_filter");
        let mut s = Storage::open(path.clone()).unwrap();

        s.add_pending_request(PendingRequest::new(
            "req-1",
            RequestKind::Friend,
            "peer-1",
            "Alice",
        ))
        .unwrap();
        s.add_pending_request(PendingRequest::new(
            "req-2",
            RequestKind::Server {
                server_name: "room-a".into(),
            },
            "peer-2",
            "Bob",
        ))
        .unwrap();
        s.add_pending_request(PendingRequest::new(
            "req-3",
            RequestKind::Server {
                server_name: "room-b".into(),
            },
            "peer-3",
            "Carol",
        ))
        .unwrap();

        assert_eq!(s.friend_requests().len(), 1);
        assert_eq!(s.server_requests().len(), 2);
        assert_eq!(s.friend_requests()[0].id, "req-1");

        assert!(s.remove_pending_request("req-2").unwrap());
        assert_eq!(s.server_requests().len(), 1);
        assert!(!s.remove_pending_request("req-2").unwrap());

        let _ = fs::remove_file(path);
    }

    #[test]
    fn pending_requests_persist_across_open() {
        let path = tmp_path("requests_persist");
        {
            let mut s = Storage::open(path.clone()).unwrap();
            s.add_pending_request(PendingRequest::new(
                "req-1",
                RequestKind::Friend,
                "peer-1",
                "Alice",
            ))
            .unwrap();
            s.add_pending_request(PendingRequest::new(
                "req-2",
                RequestKind::Server {
                    server_name: "room-a".into(),
                },
                "peer-2",
                "Bob",
            ))
            .unwrap();
        }
        let s2 = Storage::open(path.clone()).unwrap();
        assert_eq!(s2.pending_requests().len(), 2);
        assert_eq!(s2.friend_requests().len(), 1);
        assert_eq!(s2.server_requests().len(), 1);
        let _ = fs::remove_file(path);
    }

    #[test]
    fn owner_and_epoch_persist() {
        let path = tmp_path("owner_epoch");
        {
            let mut s = Storage::open(path.clone()).unwrap();
            s.ensure_server("room").unwrap();
            s.set_owner("room", "owner-1").unwrap();
            s.set_epoch("room", 5).unwrap();
        }
        let s2 = Storage::open(path.clone()).unwrap();
        assert_eq!(s2.owner_id("room"), "owner-1");
        assert_eq!(s2.epoch("room"), 5);
        let _ = fs::remove_file(path);
    }

    #[test]
    fn banned_peers_persist_and_dedup() {
        let path = tmp_path("banned");
        {
            let mut s = Storage::open(path.clone()).unwrap();
            s.add_banned_peer("room", "bad-1").unwrap();
            s.add_banned_peer("room", "bad-1").unwrap();
            s.add_banned_peer("room", "bad-2").unwrap();
        }
        let s2 = Storage::open(path.clone()).unwrap();
        assert!(s2.is_banned("room", "bad-1"));
        assert!(s2.is_banned("room", "bad-2"));
        assert!(!s2.is_banned("room", "good-1"));
        assert_eq!(s2.banned_peers("room"), vec!["bad-1", "bad-2"]);
        let _ = fs::remove_file(path);
    }

    #[test]
    fn history_dedup_and_sort() {
        let path = tmp_path("history");
        let mut s = Storage::open(path.clone()).unwrap();

        s.add_messages(
            "room",
            &[
                msg("b", 200, "second"),
                msg("a", 100, "first"),
                msg("a", 100, "duplicate"),
            ],
        )
        .unwrap();

        let h = s.history("room");
        assert_eq!(h.len(), 2);
        assert_eq!(h[0].id, "a");
        assert_eq!(h[1].id, "b");

        let _ = fs::remove_file(path);
    }

    #[test]
    fn old_file_without_new_fields_loads() {
        let path = tmp_path("legacy");
        let legacy = r#"{
            "nickname": "User_TEST",
            "servers": [
                {
                    "name": "old-room",
                    "last_known_peers": ["p1"],
                    "history": []
                }
            ]
        }"#;
        fs::write(&path, legacy).unwrap();

        let s = Storage::open(path.clone()).unwrap();
        let srv = s.find_server("old-room").unwrap();
        assert_eq!(srv.owner_id, "");
        assert_eq!(srv.epoch, 0);
        assert!(srv.banned_peers.is_empty());
        assert_eq!(srv.last_known_peers, vec!["p1"]);
        assert!(s.friends().is_empty());
        assert!(s.secret_key_hex().is_empty());
        assert!(s.pending_requests().is_empty());

        let _ = fs::remove_file(path);
    }

    #[test]
    fn server_ensure_and_remove() {
        let path = tmp_path("servers");
        let mut s = Storage::open(path.clone()).unwrap();

        s.ensure_server("alpha").unwrap();
        s.ensure_server("alpha").unwrap();
        assert_eq!(s.servers().len(), 1);

        assert!(s.remove_server("alpha").unwrap());
        assert!(!s.remove_server("alpha").unwrap());

        let _ = fs::remove_file(path);
    }
}
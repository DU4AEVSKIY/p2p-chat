//! Локальное хранилище: ник, постоянный SecretKey, закреплённые серверы,
//! друзья, история чата, входящие заявки и настройки приложения.

use std::collections::HashMap;
use std::fs;
use std::path::PathBuf;

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

use crate::models::{
    hex_decode, hex_encode, new_id, ChatMessage, PendingRequest, RequestKind,
    SavedFriend, SavedServer,
};

const DATA_FILE: &str = "messenger_data.json";

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StorageData {
    #[serde(default)]
    nickname: String,
    #[serde(default)]
    secret_key_hex: String,
    #[serde(default)]
    servers: Vec<SavedServer>,
    #[serde(default)]
    friends: Vec<SavedFriend>,
    #[serde(default)]
    pending_requests: Vec<PendingRequest>,

    // --- Настройки приложения ------------------------------------------------
    /// Тёмная тема (по умолчанию true).
    #[serde(default = "default_dark_theme")]
    dark_theme: bool,
    /// Имя выбранного устройства ввода (None = по умолчанию).
    #[serde(default)]
    input_device: Option<String>,
    /// Имя выбранного устройства вывода (None = по умолчанию).
    #[serde(default)]
    output_device: Option<String>,
    /// Громкость собеседников 0.0..2.0 (по умолчанию 1.0).
    #[serde(default = "default_output_volume")]
    output_volume: f32,
    /// Порог шумоподавления 0.0..0.2 (по умолчанию 0.01).
    #[serde(default = "default_noise_gate")]
    noise_gate: f32,
    #[serde(default = "default_mic_gain")]
    mic_gain: f32,
    #[serde(default = "default_echo_cancel")]
    echo_cancel: bool,

}

fn default_dark_theme() -> bool { true }
fn default_output_volume() -> f32 { 1.0 }
fn default_noise_gate() -> f32 { 0.01 }
fn default_mic_gain() -> f32 { 2.5 }
fn default_echo_cancel() -> bool { true }


impl Default for StorageData {
    fn default() -> Self {
        Self {
            nickname: String::new(),
            secret_key_hex: String::new(),
            servers: Vec::new(),
            friends: Vec::new(),
            pending_requests: Vec::new(),
            dark_theme: default_dark_theme(),
            input_device: None,
            output_device: None,
            output_volume: default_output_volume(),
            noise_gate: default_noise_gate(),
            mic_gain: default_mic_gain(),
            echo_cancel: default_echo_cancel(),
        }
    }
}

pub struct Storage {
    path: PathBuf,
    data: StorageData,
}

impl Storage {
        pub fn open_default() -> Result<Self> {
        let base_dir = std::env::var_os("APPDATA")
            .or_else(|| std::env::var_os("HOME"))
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("."));
        let app_dir = base_dir.join("p2p_chat");
        let _ = fs::create_dir_all(&app_dir);
        Self::open(app_dir.join(DATA_FILE))
    }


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
            format!("переименование {} → {}", tmp_path.display(), self.path.display())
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

    pub fn nickname(&self) -> &str { &self.data.nickname }

    // --- SecretKey ---------------------------------------------------------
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
            return Err(anyhow::anyhow!("secret_key_hex должен быть 32 байта"));
        }
        let mut bytes = [0u8; 32];
        bytes.copy_from_slice(&decoded);
        Ok(bytes)
    }

    pub fn secret_key_hex(&self) -> &str { &self.data.secret_key_hex }

    // --- Серверы -----------------------------------------------------------
    pub fn servers(&self) -> &[SavedServer] { &self.data.servers }
    pub fn find_server(&self, name: &str) -> Option<&SavedServer> {
        self.data.servers.iter().find(|s| s.name == name)
    }
    pub fn find_server_mut(&mut self, name: &str) -> Option<&mut SavedServer> {
        self.data.servers.iter_mut().find(|s| s.name == name)
    }
    pub fn ensure_server(&mut self, name: &str) -> Result<()> {
        let trimmed = name.trim();
        if trimmed.is_empty() { return Ok(()); }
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
        if removed { self.save()?; }
        Ok(removed)
    }

    // --- Владелец / эпоха --------------------------------------------------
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
        self.find_server(server_name).map(|s| s.owner_id.clone()).unwrap_or_default()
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
        self.find_server(server_name).map(|s| s.epoch).unwrap_or(0)
    }

    // --- Баны / пиры -------------------------------------------------------
    pub fn add_banned_peer(&mut self, server_name: &str, peer_id: &str) -> Result<()> {
        self.ensure_server(server_name)?;
        if let Some(server) = self.find_server_mut(server_name.trim()) {
            if !server.banned_peers.iter().any(|b| b == peer_id) {
                server.banned_peers.push(peer_id.to_string());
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
        self.find_server(server_name).map(|s| s.banned_peers.clone()).unwrap_or_default()
    }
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
            if !server.last_known_peers.iter().any(|p| p == peer_id) {
                server.last_known_peers.push(peer_id.to_string());
                self.save()?;
            }
        }
        Ok(())
    }
    pub fn last_known_peers(&self, server_name: &str) -> Vec<String> {
        self.find_server(server_name).map(|s| s.last_known_peers.clone()).unwrap_or_default()
    }

    // --- Друзья ------------------------------------------------------------
    pub fn friends(&self) -> &[SavedFriend] { &self.data.friends }
    pub fn add_friend(&mut self, id: &str, nickname: &str) -> Result<()> {
        let id = id.trim();
        if id.is_empty() { return Ok(()); }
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
        if removed { self.save()?; }
        Ok(removed)
    }
    pub fn find_friend(&self, id: &str) -> Option<&SavedFriend> {
        self.data.friends.iter().find(|f| f.id == id)
    }

    // --- Заявки ------------------------------------------------------------
    pub fn pending_requests(&self) -> &[PendingRequest] { &self.data.pending_requests }
    pub fn friend_requests(&self) -> Vec<PendingRequest> {
        self.data.pending_requests.iter()
            .filter(|r| matches!(r.kind, RequestKind::Friend))
            .cloned().collect()
    }
    pub fn server_requests(&self) -> Vec<PendingRequest> {
        self.data.pending_requests.iter()
            .filter(|r| matches!(r.kind, RequestKind::Server { .. }))
            .cloned().collect()
    }
    pub fn add_pending_request(&mut self, req: PendingRequest) -> Result<bool> {
        if req.from_id.trim().is_empty() || req.id.trim().is_empty() {
            return Ok(false);
        }
        let exists = self.data.pending_requests.iter()
            .any(|r| r.kind == req.kind && r.from_id == req.from_id);
        if exists { return Ok(false); }
        self.data.pending_requests.push(req);
        self.save()?;
        Ok(true)
    }
    pub fn remove_pending_request(&mut self, id: &str) -> Result<bool> {
        let before = self.data.pending_requests.len();
        self.data.pending_requests.retain(|r| r.id != id);
        let removed = self.data.pending_requests.len() != before;
        if removed { self.save()?; }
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
        if changed { self.save()?; }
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

    // --- Настройки приложения ----------------------------------------------

    pub fn dark_theme(&self) -> bool { self.data.dark_theme }

    pub fn set_dark_theme(&mut self, dark: bool) -> Result<()> {
        if self.data.dark_theme != dark {
            self.data.dark_theme = dark;
            self.save()?;
        }
        Ok(())
    }

    pub fn input_device(&self) -> Option<String> { self.data.input_device.clone() }

    pub fn set_input_device(&mut self, device: Option<String>) -> Result<()> {
        if self.data.input_device != device {
            self.data.input_device = device;
            self.save()?;
        }
        Ok(())
    }

    pub fn output_device(&self) -> Option<String> { self.data.output_device.clone() }

    pub fn set_output_device(&mut self, device: Option<String>) -> Result<()> {
        if self.data.output_device != device {
            self.data.output_device = device;
            self.save()?;
        }
        Ok(())
    }

    pub fn output_volume(&self) -> f32 { self.data.output_volume }

    pub fn set_output_volume(&mut self, volume: f32) -> Result<()> {
        let v = volume.clamp(0.0, 2.0);
        if (self.data.output_volume - v).abs() > 1e-6 {
            self.data.output_volume = v;
            self.save()?;
        }
        Ok(())
    }

    pub fn noise_gate(&self) -> f32 { self.data.noise_gate }

    pub fn set_noise_gate(&mut self, gate: f32) -> Result<()> {
        let g = gate.clamp(0.0, 0.2);
        if (self.data.noise_gate - g).abs() > 1e-6 {
            self.data.noise_gate = g;
            self.save()?;
        }
        Ok(())
    }

   
    pub fn mic_gain(&self) -> f32 { self.data.mic_gain }

    pub fn set_mic_gain(&mut self, gain: f32) -> Result<()> {
        let g = gain.clamp(0.5, 5.0);
        if (self.data.mic_gain - g).abs() > 1e-6 {
            self.data.mic_gain = g;
            self.save()?;
        }
        Ok(())
    }

    pub fn echo_cancel(&self) -> bool { self.data.echo_cancel }

    pub fn set_echo_cancel(&mut self, enabled: bool) -> Result<()> {
        if self.data.echo_cancel != enabled {
            self.data.echo_cancel = enabled;
            self.save()?;
        }
        Ok(())
    }
}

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
        p.push(format!("messenger_test_{}_{}.json", tag, std::process::id()));
        let _ = fs::remove_file(&p);
        p
    }

    #[test]
    fn settings_persist_across_open() {
        let path = tmp_path("settings");
        {
            let mut s = Storage::open(path.clone()).unwrap();
            s.set_dark_theme(false).unwrap();
            s.set_input_device(Some("Mic A".into())).unwrap();
            s.set_output_device(Some("Speakers".into())).unwrap();
            s.set_output_volume(1.5).unwrap();
            s.set_noise_gate(0.05).unwrap();
        }
        let s2 = Storage::open(path.clone()).unwrap();
        assert!(!s2.dark_theme());
        assert_eq!(s2.input_device().as_deref(), Some("Mic A"));
        assert_eq!(s2.output_device().as_deref(), Some("Speakers"));
        assert!((s2.output_volume() - 1.5).abs() < 1e-6);
        assert!((s2.noise_gate() - 0.05).abs() < 1e-6);
        let _ = fs::remove_file(path);
    }

    #[test]
    fn settings_defaults_on_legacy_file() {
        let path = tmp_path("legacy_settings");
        let legacy = r#"{ "nickname": "User_TEST", "servers": [] }"#;
        fs::write(&path, legacy).unwrap();
        let s = Storage::open(path.clone()).unwrap();
        assert!(s.dark_theme());
        assert!(s.input_device().is_none());
        assert!(s.output_device().is_none());
        assert!((s.output_volume() - 1.0).abs() < 1e-6);
        assert!((s.noise_gate() - 0.01).abs() < 1e-6);
        let _ = fs::remove_file(path);
    }
}
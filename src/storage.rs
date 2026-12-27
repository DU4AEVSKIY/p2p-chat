use std::collections::HashMap;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use rand::RngCore;
use serde::{Deserialize, Serialize};
use tracing::warn;

use crate::crypto::{derive_dm_shared_secret, DoubleRatchetState, RoomCryptoKeys};
use crate::models::{
    hex_decode, hex_encode, ChatMessage, PendingRequest, RequestKind, SavedFriend, SavedServer,
};

fn default_true() -> bool {
    true
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct StorageData {
    #[serde(default)]
    secret_key_hex: String,
    #[serde(default)]
    nickname: String,
    #[serde(default = "default_true")]
    dark_theme: bool,

    #[serde(default)]
    input_device: Option<String>,
    #[serde(default)]
    output_device: Option<String>,
    #[serde(default)]
    output_volume: Option<f32>,
    #[serde(default)]
    noise_gate: Option<f32>,
    #[serde(default)]
    mic_gain: Option<f32>,
    #[serde(default)]
    echo_cancel: Option<bool>,

    #[serde(default)]
    servers: Vec<SavedServer>,
    #[serde(default)]
    friends: Vec<SavedFriend>,
    #[serde(default)]
    pending_requests: Vec<PendingRequest>,
    #[serde(default)]
    histories: HashMap<String, Vec<ChatMessage>>,
}

pub struct Storage {
    path: PathBuf,
    data: StorageData,
}

impl Storage {
    pub fn open_default() -> Result<Self> {
        Self::open(default_data_path())
    }

    pub fn open(path: PathBuf) -> Result<Self> {
        let mut data = if path.exists() {
            let raw = std::fs::read_to_string(&path)
                .with_context(|| format!("чтение {}", path.display()))?;
            if raw.trim().is_empty() {
                StorageData::default()
            } else {
                match serde_json::from_str::<StorageData>(&raw) {
                    Ok(d) => d,
                    Err(e) => {
                        warn!("повреждённый {}: {e}; резервная копия в .bak", path.display());
                        let _ = std::fs::copy(&path, path.with_extension("json.bak"));
                        StorageData::default()
                    }
                }
            }
        } else {
            StorageData::default()
        };

        let mut updated = false;
        for s in &mut data.servers {
            if !s.name.starts_with("dm:")
                && (s.inner_room_key_hex.is_empty() || s.outer_room_key_hex.is_empty())
            {
                let keys = RoomCryptoKeys::generate();
                s.inner_room_key_hex = keys.inner_hex();
                s.outer_room_key_hex = keys.outer_hex();
                updated = true;
            }
        }

        let st = Self { path, data };
        if updated {
            let _ = st.save();
        }
        Ok(st)
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    fn save(&self) -> Result<()> {
        if let Some(parent) = self.path.parent() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("создание {}", parent.display()))?;
        }
        let json = serde_json::to_string_pretty(&self.data)?;
        let tmp = self.path.with_extension("json.tmp");
        std::fs::write(&tmp, json.as_bytes())
            .with_context(|| format!("запись {}", tmp.display()))?;
        std::fs::rename(&tmp, &self.path)
            .with_context(|| format!("переименование {}", tmp.display()))?;
        Ok(())
    }

    pub fn get_or_init_secret_key(&mut self) -> Result<[u8; 32]> {
        if !self.data.secret_key_hex.is_empty() {
            if let Ok(bytes) = hex_decode(&self.data.secret_key_hex) {
                if bytes.len() == 32 {
                    let mut arr = [0u8; 32];
                    arr.copy_from_slice(&bytes);
                    return Ok(arr);
                }
            }
        }
        let mut bytes = [0u8; 32];
        rand::thread_rng().fill_bytes(&mut bytes);
        self.data.secret_key_hex = hex_encode(&bytes);
        self.save()?;
        Ok(bytes)
    }

    pub fn nickname(&self) -> &str {
        &self.data.nickname
    }

    pub fn set_nickname(&mut self, nick: &str) -> Result<()> {
        self.data.nickname = nick.to_string();
        self.save()
    }

    pub fn get_or_init_nickname(&mut self) -> Result<String> {
        if !self.data.nickname.trim().is_empty() {
            return Ok(self.data.nickname.clone());
        }
        let n = generate_nickname();
        self.data.nickname = n.clone();
        self.save()?;
        Ok(n)
    }

    pub fn dark_theme(&self) -> bool {
        self.data.dark_theme
    }

    pub fn set_dark_theme(&mut self, dark: bool) -> Result<()> {
        self.data.dark_theme = dark;
        self.save()
    }

    pub fn input_device(&self) -> Option<String> {
        self.data.input_device.clone()
    }

    pub fn set_input_device(&mut self, dev: Option<String>) -> Result<()> {
        self.data.input_device = dev;
        self.save()
    }

    pub fn output_device(&self) -> Option<String> {
        self.data.output_device.clone()
    }

    pub fn set_output_device(&mut self, dev: Option<String>) -> Result<()> {
        self.data.output_device = dev;
        self.save()
    }

    pub fn output_volume(&self) -> f32 {
        self.data.output_volume.unwrap_or(1.0)
    }

    pub fn set_output_volume(&mut self, vol: f32) -> Result<()> {
        self.data.output_volume = Some(vol);
        self.save()
    }

    pub fn noise_gate(&self) -> f32 {
        self.data.noise_gate.unwrap_or(0.01)
    }

    pub fn set_noise_gate(&mut self, v: f32) -> Result<()> {
        self.data.noise_gate = Some(v);
        self.save()
    }

    pub fn mic_gain(&self) -> f32 {
        self.data.mic_gain.unwrap_or(2.5)
    }

    pub fn set_mic_gain(&mut self, v: f32) -> Result<()> {
        self.data.mic_gain = Some(v);
        self.save()
    }

    pub fn echo_cancel(&self) -> bool {
        self.data.echo_cancel.unwrap_or(true)
    }

    pub fn set_echo_cancel(&mut self, v: bool) -> Result<()> {
        self.data.echo_cancel = Some(v);
        self.save()
    }

    pub fn servers(&self) -> &[SavedServer] {
        &self.data.servers
    }

    pub fn find_server(&self, name: &str) -> Option<&SavedServer> {
        self.data.servers.iter().find(|s| s.name == name)
    }

    pub fn ensure_server(&mut self, name: &str) -> Result<()> {
        if self.data.servers.iter().any(|s| s.name == name) {
            return Ok(());
        }
        let keys = RoomCryptoKeys::generate();
        let server = SavedServer {
            name: name.to_string(),
            owner_id: String::new(),
            epoch: 0,
            last_known_peers: Vec::new(),
            banned_peers: Vec::new(),
            inner_room_key_hex: keys.inner_hex(),
            outer_room_key_hex: keys.outer_hex(),
        };
        self.data.servers.push(server);
        self.save()
    }

    pub fn remove_server(&mut self, name: &str) -> Result<()> {
        let before = self.data.servers.len();
        self.data.servers.retain(|s| s.name != name);
        self.data.histories.remove(name);
        if self.data.servers.len() != before {
            self.save()?;
        }
        Ok(())
    }

    pub fn set_owner(&mut self, name: &str, owner_id: &str) -> Result<()> {
        if let Some(s) = self.data.servers.iter_mut().find(|s| s.name == name) {
            s.owner_id = owner_id.to_string();
            self.save()?;
        }
        Ok(())
    }

    pub fn owner_id(&self, name: &str) -> String {
        self.data
            .servers
            .iter()
            .find(|s| s.name == name)
            .map(|s| s.owner_id.clone())
            .unwrap_or_default()
    }

    pub fn epoch(&self, name: &str) -> u64 {
        self.data
            .servers
            .iter()
            .find(|s| s.name == name)
            .map(|s| s.epoch)
            .unwrap_or(0)
    }

    pub fn set_epoch(&mut self, name: &str, epoch: u64) -> Result<()> {
        if let Some(s) = self.data.servers.iter_mut().find(|s| s.name == name) {
            s.epoch = epoch;
            self.save()?;
        }
        Ok(())
    }

    pub fn add_last_known_peer(&mut self, name: &str, peer_id: &str) -> Result<()> {
        if let Some(s) = self.data.servers.iter_mut().find(|s| s.name == name) {
            if !s.last_known_peers.iter().any(|p| p == peer_id) {
                s.last_known_peers.push(peer_id.to_string());
                self.save()?;
            }
        }
        Ok(())
    }

    pub fn room_crypto_keys(&self, name: &str) -> Result<Option<RoomCryptoKeys>> {
        let Some(server) = self.data.servers.iter().find(|s| s.name == name) else {
            return Ok(None);
        };
        if server.inner_room_key_hex.is_empty() || server.outer_room_key_hex.is_empty() {
            return Ok(None);
        }
        let keys = RoomCryptoKeys::from_hex(&server.inner_room_key_hex, &server.outer_room_key_hex)
            .with_context(|| format!("разбор crypto-ключей комнаты '{name}'"))?;
        Ok(Some(keys))
    }

    pub fn set_room_crypto_keys(&mut self, name: &str, keys: &RoomCryptoKeys) -> Result<()> {
        if let Some(s) = self.data.servers.iter_mut().find(|s| s.name == name) {
            s.inner_room_key_hex = keys.inner_hex();
            s.outer_room_key_hex = keys.outer_hex();
        } else {
            self.data.servers.push(SavedServer {
                name: name.to_string(),
                owner_id: String::new(),
                epoch: 0,
                last_known_peers: Vec::new(),
                banned_peers: Vec::new(),
                inner_room_key_hex: keys.inner_hex(),
                outer_room_key_hex: keys.outer_hex(),
            });
        }
        self.save()
    }

    pub fn friends(&self) -> &[SavedFriend] {
        &self.data.friends
    }

    pub fn find_friend(&self, id: &str) -> Option<&SavedFriend> {
        self.data.friends.iter().find(|f| f.id == id)
    }

    pub fn add_friend(&mut self, id: &str, nickname: &str) -> Result<()> {
        if let Some(f) = self.data.friends.iter_mut().find(|f| f.id == id) {
            f.nickname = nickname.to_string();
        } else {
            self.data.friends.push(SavedFriend {
                id: id.to_string(),
                nickname: nickname.to_string(),
                ratchet_state: None,
            });
        }
        self.save()
    }

    pub fn remove_friend(&mut self, id: &str) -> Result<()> {
        let before = self.data.friends.len();
        self.data.friends.retain(|f| f.id != id);
        if self.data.friends.len() != before {
            self.save()?;
        }
        Ok(())
    }

    pub fn get_or_init_friend_ratchet(
        &mut self,
        friend_id: &str,
        my_secret: &[u8; 32],
    ) -> Result<DoubleRatchetState> {
        if let Some(friend) = self.data.friends.iter().find(|f| f.id == friend_id) {
            if let Some(state) = &friend.ratchet_state {
                return Ok(state.clone());
            }
        }
        let peer_ep: iroh::EndpointId = friend_id.parse().context("парсинг friend_id")?;
        let shared = derive_dm_shared_secret(my_secret, &peer_ep)?;
        let state = DoubleRatchetState::new(shared);
        self.save_friend_ratchet(friend_id, &state)?;
        Ok(state)
    }

    pub fn save_friend_ratchet(
        &mut self,
        friend_id: &str,
        state: &DoubleRatchetState,
    ) -> Result<()> {
        if let Some(friend) = self.data.friends.iter_mut().find(|f| f.id == friend_id) {
            friend.ratchet_state = Some(state.clone());
        } else {
            self.data.friends.push(SavedFriend {
                id: friend_id.to_string(),
                nickname: String::new(),
                ratchet_state: Some(state.clone()),
            });
        }
        self.save()
    }

    pub fn history(&self, server: &str) -> Vec<ChatMessage> {
        self.data.histories.get(server).cloned().unwrap_or_default()
    }

    pub fn add_messages(&mut self, server: &str, messages: &[ChatMessage]) -> Result<()> {
        let list = self.data.histories.entry(server.to_string()).or_default();
        for m in messages {
            if !list.iter().any(|x| x.id == m.id) {
                list.push(m.clone());
            }
        }
        list.sort_by_key(|m| m.timestamp_ms);
        self.save()
    }

    pub fn server_requests(&self) -> Vec<PendingRequest> {
        self.data
            .pending_requests
            .iter()
            .filter(|r| matches!(r.kind, RequestKind::Server { .. }))
            .cloned()
            .collect()
    }

    pub fn friend_requests(&self) -> Vec<PendingRequest> {
        self.data
            .pending_requests
            .iter()
            .filter(|r| matches!(r.kind, RequestKind::Friend))
            .cloned()
            .collect()
    }

    pub fn add_pending_request(&mut self, req: PendingRequest) -> Result<bool> {
        if self.data.pending_requests.iter().any(|r| r.id == req.id) {
            return Ok(false);
        }
        self.data.pending_requests.push(req);
        self.save()?;
        Ok(true)
    }

    pub fn remove_pending_request(&mut self, id: &str) -> Result<()> {
        let before = self.data.pending_requests.len();
        self.data.pending_requests.retain(|r| r.id != id);
        if self.data.pending_requests.len() != before {
            self.save()?;
        }
        Ok(())
    }
}

fn default_data_path() -> PathBuf {
    if let Ok(appdata) = std::env::var("APPDATA") {
        PathBuf::from(appdata)
            .join("p2p_chat")
            .join("messenger_data.json")
    } else if let Ok(home) = std::env::var("HOME") {
        PathBuf::from(home)
            .join(".local/share/p2p_chat")
            .join("messenger_data.json")
    } else {
        PathBuf::from("messenger_data.json")
    }
}

fn generate_nickname() -> String {
    use rand::Rng;
    const ADJS: &[&str] = &[
        "Быстрый", "Тихий", "Яркий", "Тёмный", "Добрый", "Смелый",
        "Мудрый", "Лёгкий", "Громкий", "Хитрый", "Весёлый", "Строгий",
    ];
    const NOUNS: &[&str] = &[
        "Волк", "Лис", "Ёж", "Кот", "Филин", "Ворон",
        "Барс", "Тигр", "Сокол", "Дельфин", "Олень", "Медведь",
    ];
    let mut rng = rand::thread_rng();
    let a = ADJS[rng.gen_range(0..ADJS.len())];
    let n = NOUNS[rng.gen_range(0..NOUNS.len())];
    let d = rng.gen_range(10..100);
    format!("{a}{n}{d}")
}

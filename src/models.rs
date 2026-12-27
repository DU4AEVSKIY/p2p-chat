//! Модели данных и wire-пакеты для p2p-messenger.
//!
//! Содержит:
//! - `ChatMessage`, `PeerInfo`, `SavedServer`, `SavedFriend`, `PendingRequest`
//! - `InviteLink` и утилиты `hex_encode` / `hex_decode` / `new_id` / `now_ms`
//! - Wire-пакеты Double E2EE: `InnerWirePayload`, `WirePacket`,
//!   `InnerMediaPayload`, `MediaPacket`

use serde::{Deserialize, Serialize};

// ---------------------------------------------------------------------------
// Базовые модели чата
// ---------------------------------------------------------------------------

/// Тип сообщения в чате.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum MessageKind {
    Text,
    System,
}

/// Сообщение чата.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChatMessage {
    pub id: String,
    pub sender_id: String,
    pub sender_name: String,
    pub content: String,
    pub kind: MessageKind,
    pub timestamp_ms: u64,
}

impl ChatMessage {
    /// Создать обычное сообщение (id и время генерируются автоматически).
    pub fn new(
        sender_id: impl Into<String>,
        sender_name: impl Into<String>,
        content: impl Into<String>,
        kind: MessageKind,
    ) -> Self {
        Self {
            id: new_id(),
            sender_id: sender_id.into(),
            sender_name: sender_name.into(),
            content: content.into(),
            kind,
            timestamp_ms: now_ms(),
        }
    }

    /// Создать системное сообщение (например, «X вошёл в комнату»).
    pub fn system(content: impl Into<String>) -> Self {
        Self {
            id: new_id(),
            sender_id: "system".to_string(),
            sender_name: "system".to_string(),
            content: content.into(),
            kind: MessageKind::System,
            timestamp_ms: now_ms(),
        }
    }
}

/// Информация о пире в комнате.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerInfo {
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub is_host: bool,
}

// ---------------------------------------------------------------------------
// Персистентное состояние (сохраняется в messenger_data.json)
// ---------------------------------------------------------------------------

/// Сохранённый сервер (обычный или DM-комната `dm:<min>:<max>`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SavedServer {
    pub name: String,
    #[serde(default)]
    pub owner_id: String,
    #[serde(default)]
    pub epoch: u64,
    #[serde(default)]
    pub last_known_peers: Vec<String>,
    #[serde(default)]
    pub banned_peers: Vec<String>,
    /// Внутренний (inner) ключ комнаты в hex. Используется для inner-слоя Double E2EE.
    #[serde(default)]
    pub inner_room_key_hex: String,
    /// Внешний (outer) ключ комнаты в hex. Используется для outer-слоя Double E2EE.
    #[serde(default)]
    pub outer_room_key_hex: String,
}

/// Сохранённый друг (используется для DM-комнат).
///
/// `PartialEq` / `Eq` намеренно не выводятся: `DoubleRatchetState` из
/// `crate::crypto` их не реализует (содержит `Zeroizing<...>` и т.п.).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SavedFriend {
    pub id: String,
    #[serde(default)]
    pub nickname: String,
    /// Состояние double-ratchet для DM-переписки с этим другом.
    #[serde(default)]
    pub ratchet_state: Option<crate::crypto::DoubleRatchetState>,
}
impl SavedServer {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            owner_id: String::new(),
            epoch: 0,
            last_known_peers: Vec::new(),
            banned_peers: Vec::new(),
            inner_room_key_hex: String::new(),
            outer_room_key_hex: String::new(),
        }
    }

    pub fn is_owner(&self, peer_id: &str) -> bool {
        !self.owner_id.is_empty() && self.owner_id == peer_id
    }
}

impl SavedFriend {
    pub fn new(id: impl Into<String>, nickname: impl Into<String>) -> Self {
        let id = id.into();
        let nick = nickname.into();
        let nickname = if nick.trim().is_empty() {
            id.chars().take(8).collect()
        } else {
            nick
        };
        Self {
            id,
            nickname,
            ratchet_state: None,
        }
    }
}

pub fn dm_room_name(id_a: &str, id_b: &str) -> String {
    if id_a <= id_b {
        format!("dm:{}:{}", id_a, id_b)
    } else {
        format!("dm:{}:{}", id_b, id_a)
    }
}

pub fn topic_id_from_server_name(server_name: &str, epoch: u64) -> iroh_gossip::proto::TopicId {
    let input = if epoch == 0 {
        format!("p2p-messenger/room/v1/{}", server_name)
    } else {
        format!("p2p-messenger/room/v1/{}/epoch/{}", server_name, epoch)
    };
    let hash = blake3::hash(input.as_bytes());
    iroh_gossip::proto::TopicId::from_bytes(*hash.as_bytes())
}

// ---------------------------------------------------------------------------
// Заявки на присоединение
// ---------------------------------------------------------------------------

/// Тип заявки: в друзья или на сервер.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum RequestKind {
    Friend,
    Server { server_name: String },
}

/// Входящая заявка (в друзья или на сервер).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingRequest {
    pub id: String,
    pub kind: RequestKind,
    pub from_id: String,
    pub from_nick: String,
    #[serde(default)]
    pub received_at_ms: u64,
}

// ---------------------------------------------------------------------------
// Инвайт-ссылки
// ---------------------------------------------------------------------------

/// Инвайт-ссылка: сервер (`p2p://server/<name>/<owner_id>`) или друг
/// (`p2p://friend/<endpoint_id>`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InviteLink {
    Server { name: String, owner_id: String },
    Friend { endpoint_id: String },
}

impl InviteLink {
    /// Разобрать ссылку. Возвращает `Err(String)` с человекочитаемой причиной.
    pub fn parse(input: &str) -> Result<Self, String> {
        let s = input.trim();
        let rest = s
            .strip_prefix("p2p://")
            .ok_or_else(|| "ссылка должна начинаться с p2p://".to_string())?;

        if let Some(after) = rest.strip_prefix("server/") {
            let mut parts = after.splitn(2, '/');
            let name = parts
                .next()
                .filter(|x| !x.is_empty())
                .ok_or_else(|| "не указано имя сервера".to_string())?;
            let owner_id = parts
                .next()
                .filter(|x| !x.is_empty())
                .ok_or_else(|| "не указан owner_id".to_string())?;
            return Ok(InviteLink::Server {
                name: name.to_string(),
                owner_id: owner_id.to_string(),
            });
        }

        if let Some(after) = rest.strip_prefix("friend/") {
            let endpoint_id = after.trim_end_matches('/').to_string();
            if endpoint_id.is_empty() {
                return Err("не указан endpoint_id".to_string());
            }
            return Ok(InviteLink::Friend { endpoint_id });
        }

        Err("неизвестный тип ссылки".to_string())
    }

    /// Сформировать ссылку на сервер.
    pub fn format_server(name: &str, owner_id: &str) -> String {
        format!("p2p://server/{}/{}", name, owner_id)
    }

    /// Сформировать ссылку-приглашение в друзья.
    pub fn format_friend(endpoint_id: &str) -> String {
        format!("p2p://friend/{}", endpoint_id)
    }
}

// ---------------------------------------------------------------------------
// Утилиты
// ---------------------------------------------------------------------------

/// Hex-кодирование (нижний регистр).
pub fn hex_encode(data: &[u8]) -> String {
    use std::fmt::Write;
    let mut s = String::with_capacity(data.len() * 2);
    for b in data {
        let _ = write!(&mut s, "{:02x}", b);
    }
    s
}

/// Hex-декодирование. Принимает оба регистра, отвергает нечётную длину и
/// не-hex-символы.
pub fn hex_decode(s: &str) -> Result<Vec<u8>, String> {
    let s = s.trim();
    if s.len() % 2 != 0 {
        return Err("нечётная длина hex-строки".to_string());
    }
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len() / 2);
    for chunk in bytes.chunks_exact(2) {
        let hi = hex_nibble(chunk[0])?;
        let lo = hex_nibble(chunk[1])?;
        out.push((hi << 4) | lo);
    }
    Ok(out)
}

fn hex_nibble(b: u8) -> Result<u8, String> {
    match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        b'A'..=b'F' => Ok(b - b'A' + 10),
        _ => Err(format!("некорректный hex-символ: '{}'", b as char)),
    }
}

/// Сгенерировать случайный 128-битный id в hex.
pub fn new_id() -> String {
    use rand::RngCore;
    let mut buf = [0u8; 16];
    rand::thread_rng().fill_bytes(&mut buf);
    hex_encode(&buf)
}

/// Текущее время в миллисекундах Unix-эпохи.
pub fn now_ms() -> u64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

// ---------------------------------------------------------------------------
// Wire-пакеты Double E2EE
// ---------------------------------------------------------------------------

/// Внутренняя полезная нагрузка, которая шифруется в `EncryptedEnvelope`.
///
/// Шифруется **двумя** слоями (inner + outer) с ключами
/// `inner_room_key_hex` / `outer_room_key_hex`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum InnerWirePayload {
    /// Приветствие после входа в комнату.
    Hello {
        name: String,
        #[serde(default)]
        is_host: bool,
    },
    /// Обычное сообщение чата.
    Chat { message: ChatMessage },
    /// Синхронизация истории (для догоняющих пиров).
    HistorySync { messages: Vec<ChatMessage> },
    /// Кик пира (только от owner'а).
    Kick {
        target_id: String,
        #[serde(default)]
        reason: Option<String>,
    },
    /// Изменение голосового состояния пира.
    VoiceState { peer_id: String, in_voice: bool },
}

/// Внешний wire-пакет — то, что реально уходит в gossip.
///
/// `EncryptedEnvelope` содержит уже зашифрованный (inner + outer) `InnerWirePayload`.
/// `JoinRequest` / `JoinAccepted` / `JoinRejected` передаются в открытом виде,
/// но подписаны Ed25519-ключом отправителя.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WirePacket {
    EncryptedEnvelope {
        /// Кто отправитель (EndpointId или короткий код).
        sender_id: String,
        /// Эпоха комнаты, к которой относится сообщение.
        epoch: u64,
        /// Эфемерный X25519-ключ отправителя (для ratchet-шага, если нужен).
        #[serde(default)]
        ephemeral_pub: Option<[u8; 32]>,
        /// Номер сообщения в цепочке (для ratchet/nonce).
        msg_n: u32,
        /// Шифртекст (inner+outer).
        ciphertext: Vec<u8>,
        /// Ed25519-подпись над (sender_id || epoch || msg_n || ciphertext).
        signature: Vec<u8>,
    },
    JoinRequest {
        request_id: String,
        kind: RequestKind,
        from_id: String,
        from_nick: String,
        signature: Vec<u8>,
    },
    JoinAccepted {
        request_id: String,
        kind: RequestKind,
        from_id: String,
        from_nick: String,
        epoch: u64,
        /// Зашифрованные ключи комнаты (inner+outer), зашифрованные на ключе получателя.
        #[serde(default)]
        encrypted_room_keys: Option<Vec<u8>>,
        signature: Vec<u8>,
    },
    JoinRejected {
        request_id: String,
        kind: RequestKind,
        from_id: String,
        signature: Vec<u8>,
    },
}

// ---------------------------------------------------------------------------
// Медиа-пакеты Double E2EE
// ---------------------------------------------------------------------------

/// Внутренняя полезная нагрузка медиа-пакета (шифруется).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum InnerMediaPayload {
    /// Кадр голоса: PCM s16le.
    VoiceFrame { room_name: String, pcm16: Vec<u8> },
    /// Кадр шаринга экрана: JPEG.
    ScreenFrame {
        room_name: String,
        width: u16,
        height: u16,
        jpeg_data: Vec<u8>,
    },
}

/// Внешний медиа-пакет — всегда зашифрован.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum MediaPacket {
    EncryptedMedia {
        room_name: String,
        sender_id: String,
        /// Шифртекст `InnerMediaPayload` (inner+outer).
        ciphertext: Vec<u8>,
        /// Ed25519-подпись над (room_name || sender_id || ciphertext).
        signature: Vec<u8>,
    },
}
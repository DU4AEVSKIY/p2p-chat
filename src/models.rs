//! Общие структуры данных, используемые и UI, и сетевым слоем.
//! Не зависят от eframe и iroh — только serde, rand, blake3 и std.

use serde::{Deserialize, Serialize};
use std::time::{SystemTime, UNIX_EPOCH};

/// ALPN-идентификатор протокола для медиа-трафика (голос, будущий экран).
/// Отдельный iroh-протокол, чтобы не грузить gossip тяжёлыми кадрами.
pub const MEDIA_ALPN: &[u8] = b"p2p-chat/media/1";

/// Тип сообщения в чате.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum MessageKind {
    /// Обычное текстовое сообщение от пользователя.
    Text,
    /// Системное уведомление (вход/выход участника, кик, смена эпохи и т.п.).
    System,
}

/// Сообщение чата.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChatMessage {
    /// Уникальный идентификатор сообщения (hex-строка, 128 бит).
    pub id: String,
    /// Идентификатор отправителя (EndpointId в hex-представлении).
    pub sender_id: String,
    /// Отображаемое имя отправителя.
    pub sender_name: String,
    /// Текст сообщения. Для `MessageKind::System` — текст уведомления.
    pub content: String,
    /// Время отправки, миллисекунды с UNIX_EPOCH.
    pub timestamp_ms: u64,
    /// Тип сообщения.
    pub kind: MessageKind,
}

impl ChatMessage {
    /// Создаёт новое сообщение с текущим временем и сгенерированным `id`.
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
            timestamp_ms: now_ms(),
            kind,
        }
    }

    /// Системное сообщение от имени текущего узла.
    pub fn system(content: impl Into<String>) -> Self {
        Self::new("system", "system", content, MessageKind::System)
    }
}

/// Информация об участнике комнаты.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PeerInfo {
    /// Идентификатор участника (EndpointId в hex).
    pub id: String,
    /// Отображаемое имя (ник из `WirePacket::Hello`; до его получения
    /// совпадает с `short_id` EndpointId).
    pub name: String,
    /// Является ли участник создателем (владельцем) сервера.
    pub is_host: bool,
    /// Время последней активности, миллисекунды с UNIX_EPOCH.
    pub last_seen_ms: u64,
}

impl PeerInfo {
    pub fn new(id: impl Into<String>, name: impl Into<String>, is_host: bool) -> Self {
        Self {
            id: id.into(),
            name: name.into(),
            is_host,
            last_seen_ms: now_ms(),
        }
    }

    /// Помечает участника как «только что активного».
    pub fn touch(&mut self) {
        self.last_seen_ms = now_ms();
    }
}

/// Сохранённый (закреплённый) сервер.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SavedServer {
    /// Имя сервера. Вместе с `epoch` детерминированно задаёт `TopicId`.
    pub name: String,
    /// `EndpointId` создателя сервера. Только он может кикать участников.
    #[serde(default)]
    pub owner_id: String,
    /// Номер эпохи комнаты.
    #[serde(default)]
    pub epoch: u64,
    /// Список забаненных `EndpointId`.
    #[serde(default)]
    pub banned_peers: Vec<String>,
    /// Последние известные онлайн-участники.
    #[serde(default)]
    pub last_known_peers: Vec<String>,
    /// История сообщений этого сервера.
    #[serde(default)]
    pub history: Vec<ChatMessage>,
}

impl SavedServer {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            owner_id: String::new(),
            epoch: 0,
            banned_peers: Vec::new(),
            last_known_peers: Vec::new(),
            history: Vec::new(),
        }
    }

    /// Является ли `peer_id` владельцем этого сервера.
    pub fn is_owner(&self, peer_id: &str) -> bool {
        !self.owner_id.is_empty() && self.owner_id == peer_id
    }
}

/// Сохранённый друг (для личных чатов).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SavedFriend {
    /// `EndpointId` друга.
    pub id: String,
    /// Отображаемое имя друга.
    pub nickname: String,
}

impl SavedFriend {
    pub fn new(id: impl Into<String>, nickname: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            nickname: nickname.into(),
        }
    }
}

/// Вид заявки: в друзья или на сервер.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RequestKind {
    /// Заявка в друзья.
    Friend,
    /// Заявка на вступление в конкретный сервер.
    Server { server_name: String },
}

/// Входящая заявка (в друзья или на сервер).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PendingRequest {
    pub id: String,
    pub kind: RequestKind,
    pub from_id: String,
    pub from_nick: String,
    pub timestamp_ms: u64,
}

impl PendingRequest {
    pub fn new(
        id: impl Into<String>,
        kind: RequestKind,
        from_id: impl Into<String>,
        from_nick: impl Into<String>,
    ) -> Self {
        Self {
            id: id.into(),
            kind,
            from_id: from_id.into(),
            from_nick: from_nick.into(),
            timestamp_ms: now_ms(),
        }
    }
}

/// Пакет, передаваемый через iroh-gossip (в комнатных топиках и Inbox-топиках).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum WirePacket {
    /// Обычное сообщение чата.
    Chat(ChatMessage),
    /// Запрос недостающих сообщений.
    SyncRequest { since_ms: u64 },
    /// Ответ на `SyncRequest`.
    SyncResponse(Vec<ChatMessage>),
    /// Кик участника.
    KickPeer {
        target_id: String,
        new_epoch: u64,
        owner_id: String,
    },
    /// Представление участника: свой `EndpointId` и ник.
    Hello { sender_id: String, nickname: String },
    /// Заявка в друзья или на сервер (через Inbox-топик).
    JoinRequest {
        request_id: String,
        kind: RequestKind,
        from_id: String,
        from_nick: String,
    },
    /// Принятие заявки.
    JoinAccepted {
        request_id: String,
        kind: RequestKind,
        from_id: String,
        from_nick: String,
        epoch: u64,
    },
    /// Отклонение заявки.
    JoinRejected {
        request_id: String,
        kind: RequestKind,
        from_id: String,
    },
    /// Уведомление комнаты о голосовом статусе участника.
    /// Рассылается в топик комнаты, чтобы все видели значок «в голосе».
    VoiceState { sender_id: String, in_voice: bool },
}

/// Пакет медиа-трафика (голос, будущий экран).
///
/// Передаётся через отдельный протокол iroh (`MEDIA_ALPN`), не через gossip.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum MediaPacket {
    /// Голосовой кадр: 20 мс моно 16 кГц i16 LE (640 байт).
    VoiceFrame {
        room_name: String,
        pcm16: Vec<u8>,
    },
    /// Кадр демонстрации экрана: JPEG-данные + размеры.
    ScreenFrame {
        room_name: String,
        width: u16,
        height: u16,
        jpeg_data: Vec<u8>,
    },
}

/// Вычисляет `TopicId` (32 байта) из имени сервера и эпохи.
pub fn topic_id_from_server_name(server_name: &str, epoch: u64) -> [u8; 32] {
    let trimmed = server_name.trim();
    let input = format!("{trimmed}:epoch:{epoch}");
    *blake3::hash(input.as_bytes()).as_bytes()
}

/// Вычисляет `TopicId` персонального Inbox-топика для `peer_id`.
pub fn inbox_topic_id(peer_id: &str) -> [u8; 32] {
    *blake3::hash(format!("inbox:{}", peer_id.trim()).as_bytes()).as_bytes()
}

/// Текущее время в миллисекундах с UNIX_EPOCH.
pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Генерирует случайный `id` (128 бит → 32 hex-символа).
pub fn new_id() -> String {
    use rand::RngCore;
    use std::fmt::Write;

    let mut bytes = [0u8; 16];
    rand::thread_rng().fill_bytes(&mut bytes);

    let mut s = String::with_capacity(32);
    for b in bytes {
        let _ = write!(&mut s, "{:02x}", b);
    }
    s
}

/// Кодирует байты в hex-строку (нижний регистр).
pub fn hex_encode(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        let _ = write!(&mut s, "{:02x}", b);
    }
    s
}

/// Декодирует hex-строку в байты.
pub fn hex_decode(s: &str) -> Result<Vec<u8>, String> {
    let s = s.trim();
    if s.len() % 2 != 0 {
        return Err(format!("нечётная длина hex-строки: {}", s.len()));
    }
    let mut out = Vec::with_capacity(s.len() / 2);
    let bytes = s.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        let hi = hex_val(bytes[i])?;
        let lo = hex_val(bytes[i + 1])?;
        out.push((hi << 4) | lo);
        i += 2;
    }
    Ok(out)
}

fn hex_val(b: u8) -> Result<u8, String> {
    match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        b'A'..=b'F' => Ok(b - b'A' + 10),
        _ => Err(format!("недопустимый hex-символ: '{}'", b as char)),
    }
}

/// Percent-кодирование для имён серверов в ссылках `p2p://`.
pub fn percent_encode(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for &b in input.as_bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{:02X}", b));
        }
    }
    out
}

/// Percent-декодирование.
pub fn percent_decode(input: &str) -> Result<String, String> {
    let bytes = input.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return Err("неполная percent-последовательность".into());
            }
            let hi = hex_val(bytes[i + 1])?;
            let lo = hex_val(bytes[i + 2])?;
            out.push((hi << 4) | lo);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).map_err(|e| format!("невалидный UTF-8: {e}"))
}

/// Разобранная ссылка-приглашение `p2p://`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InviteLink {
    Server { name: String, owner_id: String },
    Friend { endpoint_id: String },
}

impl InviteLink {
    pub fn parse(input: &str) -> Result<Self, String> {
        let s = input.trim();

        if let Some(rest) = s.strip_prefix("p2p://server/") {
            let (encoded_name, owner_id) = rest
                .split_once('/')
                .ok_or_else(|| "в ссылке на сервер нет owner_id".to_string())?;
            if owner_id.is_empty() {
                return Err("пустой owner_id в ссылке на сервер".into());
            }
            let name = percent_decode(encoded_name)?;
            if name.trim().is_empty() {
                return Err("пустое имя сервера в ссылке".into());
            }
            return Ok(InviteLink::Server {
                name,
                owner_id: owner_id.to_string(),
            });
        }

        if let Some(rest) = s.strip_prefix("p2p://friend/") {
            let endpoint_id = rest.trim();
            if endpoint_id.is_empty() {
                return Err("пустой endpoint_id в ссылке на друга".into());
            }
            return Ok(InviteLink::Friend {
                endpoint_id: endpoint_id.to_string(),
            });
        }

        Err("неизвестный формат ссылки (ожидается p2p://server/... или p2p://friend/...)".into())
    }

    pub fn format_server(name: &str, owner_id: &str) -> String {
        format!(
            "p2p://server/{}/{}",
            percent_encode(name.trim()),
            owner_id.trim()
        )
    }

    pub fn format_friend(endpoint_id: &str) -> String {
        format!("p2p://friend/{}", endpoint_id.trim())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn media_alpn_is_expected_bytes() {
        assert_eq!(MEDIA_ALPN, b"p2p-chat/media/1");
    }

    #[test]
    fn media_packet_voice_roundtrip() {
        let p = MediaPacket::VoiceFrame {
            room_name: "room-a".into(),
            pcm16: vec![1, 2, 3, 4],
        };
        let json = serde_json::to_string(&p).unwrap();
        let back: MediaPacket = serde_json::from_str(&json).unwrap();
        match back {
            MediaPacket::VoiceFrame { room_name, pcm16 } => {
                assert_eq!(room_name, "room-a");
                assert_eq!(pcm16, vec![1, 2, 3, 4]);
            }
            other => panic!("неожиданный вариант: {other:?}"),
        }
    }

    #[test]
    fn media_packet_screen_roundtrip() {
        let p = MediaPacket::ScreenFrame {
            room_name: "room-a".into(),
            width: 1920,
            height: 1080,
            jpeg_data: vec![0xFF, 0xD8, 0xFF],
        };
        let json = serde_json::to_string(&p).unwrap();
        let back: MediaPacket = serde_json::from_str(&json).unwrap();
        match back {
            MediaPacket::ScreenFrame {
                room_name,
                width,
                height,
                jpeg_data,
            } => {
                assert_eq!(room_name, "room-a");
                assert_eq!(width, 1920);
                assert_eq!(height, 1080);
                assert_eq!(jpeg_data, vec![0xFF, 0xD8, 0xFF]);
            }
            other => panic!("неожиданный вариант: {other:?}"),
        }
    }

    #[test]
    fn wire_packet_voice_state_roundtrip() {
        let p = WirePacket::VoiceState {
            sender_id: "peer-1".into(),
            in_voice: true,
        };
        let json = serde_json::to_string(&p).unwrap();
        let back: WirePacket = serde_json::from_str(&json).unwrap();
        match back {
            WirePacket::VoiceState { sender_id, in_voice } => {
                assert_eq!(sender_id, "peer-1");
                assert!(in_voice);
            }
            other => panic!("неожиданный вариант: {other:?}"),
        }
    }

    #[test]
    fn chat_message_json_roundtrip() {
        let m = ChatMessage::new("peer-1", "Alice", "привет", MessageKind::Text);
        let json = serde_json::to_string(&m).unwrap();
        let back: ChatMessage = serde_json::from_str(&json).unwrap();
        assert_eq!(m.id, back.id);
        assert_eq!(m.sender_id, back.sender_id);
        assert_eq!(m.content, back.content);
        assert_eq!(back.kind, MessageKind::Text);
    }

    #[test]
    fn topic_id_is_deterministic_and_trims() {
        let a = topic_id_from_server_name("my-server", 0);
        let b = topic_id_from_server_name("  my-server  ", 0);
        assert_eq!(a, b);
    }

    #[test]
    fn topic_id_differs_for_different_epochs() {
        let a = topic_id_from_server_name("my-server", 0);
        let b = topic_id_from_server_name("my-server", 1);
        assert_ne!(a, b);
    }

    #[test]
    fn inbox_topic_is_deterministic_and_trims() {
        let a = inbox_topic_id("peer-1");
        let b = inbox_topic_id("  peer-1  ");
        assert_eq!(a, b);
    }

    #[test]
    fn inbox_topic_differs_from_server_topic() {
        let a = inbox_topic_id("room");
        let b = topic_id_from_server_name("room", 0);
        assert_ne!(a, b);
    }

    #[test]
    fn wire_packet_roundtrip_hello() {
        let p = WirePacket::Hello {
            sender_id: "peer-42".into(),
            nickname: "Alice".into(),
        };
        let json = serde_json::to_string(&p).unwrap();
        let back: WirePacket = serde_json::from_str(&json).unwrap();
        assert!(matches!(back, WirePacket::Hello { .. }));
    }

    #[test]
    fn wire_packet_roundtrip_kick_peer() {
        let p = WirePacket::KickPeer {
            target_id: "peer-42".into(),
            new_epoch: 3,
            owner_id: "owner-1".into(),
        };
        let json = serde_json::to_string(&p).unwrap();
        let back: WirePacket = serde_json::from_str(&json).unwrap();
        match back {
            WirePacket::KickPeer { target_id, new_epoch, owner_id } => {
                assert_eq!(target_id, "peer-42");
                assert_eq!(new_epoch, 3);
                assert_eq!(owner_id, "owner-1");
            }
            other => panic!("неожиданный вариант: {other:?}"),
        }
    }

    #[test]
    fn wire_packet_roundtrip_join_request() {
        let p = WirePacket::JoinRequest {
            request_id: "req-1".into(),
            kind: RequestKind::Friend,
            from_id: "peer-1".into(),
            from_nick: "Alice".into(),
        };
        let json = serde_json::to_string(&p).unwrap();
        let back: WirePacket = serde_json::from_str(&json).unwrap();
        assert!(matches!(back, WirePacket::JoinRequest { .. }));
    }

    #[test]
    fn wire_packet_roundtrip_join_accepted() {
        let p = WirePacket::JoinAccepted {
            request_id: "req-1".into(),
            kind: RequestKind::Server { server_name: "room-a".into() },
            from_id: "owner-1".into(),
            from_nick: "Owner".into(),
            epoch: 0,
        };
        let json = serde_json::to_string(&p).unwrap();
        let back: WirePacket = serde_json::from_str(&json).unwrap();
        assert!(matches!(back, WirePacket::JoinAccepted { .. }));
    }

    #[test]
    fn request_kind_equality() {
        assert_eq!(RequestKind::Friend, RequestKind::Friend);
        assert_eq!(
            RequestKind::Server { server_name: "a".into() },
            RequestKind::Server { server_name: "a".into() }
        );
        assert_ne!(
            RequestKind::Server { server_name: "a".into() },
            RequestKind::Server { server_name: "b".into() }
        );
    }

    #[test]
    fn invite_link_server_roundtrip() {
        let link = InviteLink::format_server("Мой сервер / 1", "abc123");
        let parsed = InviteLink::parse(&link).unwrap();
        assert_eq!(
            parsed,
            InviteLink::Server {
                name: "Мой сервер / 1".into(),
                owner_id: "abc123".into(),
            }
        );
    }

    #[test]
    fn invite_link_friend_roundtrip() {
        let link = InviteLink::format_friend("endpoint-id-123");
        let parsed = InviteLink::parse(&link).unwrap();
        assert_eq!(
            parsed,
            InviteLink::Friend {
                endpoint_id: "endpoint-id-123".into(),
            }
        );
    }

    #[test]
    fn new_id_is_32_hex_chars() {
        let id = new_id();
        assert_eq!(id.len(), 32);
        assert!(id.chars().all(|c| c.is_ascii_hexdigit()));
    }

    #[test]
    fn hex_roundtrip() {
        let bytes = [0x00u8, 0x0f, 0xff, 0xab];
        let hex = hex_encode(&bytes);
        assert_eq!(hex, "000fffab");
        let decoded = hex_decode(&hex).unwrap();
        assert_eq!(decoded, bytes);
    }
}
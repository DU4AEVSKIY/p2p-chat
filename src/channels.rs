//! Каналы связи UI ↔ сеть.
//!
//! - UI → сеть: `UiCommand` через `mpsc::Sender`.
//! - Сеть → UI: `NetworkEvent` через `mpsc::Sender`.
//!
//! Все крипто-поля (`RoomCryptoKeys`, `encrypted_room_keys`) уже согласованы
//! с `crypto.rs` / `storage.rs` (шаги 1–2).

use tokio::sync::mpsc;

use crate::crypto::RoomCryptoKeys;
use crate::models::{
    ChatMessage, PendingRequest, PeerInfo, RequestKind,
};

pub type UiCommandTx = mpsc::Sender<UiCommand>;
pub type UiCommandRx = mpsc::Receiver<UiCommand>;
pub type NetworkEventTx = mpsc::Sender<NetworkEvent>;
pub type NetworkEventRx = mpsc::Receiver<NetworkEvent>;

/// Команды UI → сеть.
#[derive(Debug)]
pub enum UiCommand {
    /// Создать новую комнату (мы — owner).
    /// `room_keys` обязательны: сеть использует их для шифрования исходящих
    /// сообщений. Если `None` — сеть сгенерирует новые и пришлёт обратно
    /// через `RoomJoined` + `RoomKeysRotated` (см. network.rs).
    CreateRoom {
        server_name: String,
        nickname: String,
        owner_id: String,
        epoch: u64,
        banned_peers: Vec<String>,
        history: Vec<ChatMessage>,
        room_keys: Option<RoomCryptoKeys>,
    },
    /// Присоединиться к существующей комнате.
    /// `room_keys` — из `SavedServer.inner_room_key_hex` / `outer_room_key_hex`
    /// (или расшифрованные из `JoinAccepted.encrypted_room_keys`).
    JoinRoom {
        server_name: String,
        short_codes: Vec<String>,
        nickname: String,
        owner_id: String,
        epoch: u64,
        banned_peers: Vec<String>,
        history: Vec<ChatMessage>,
        room_keys: Option<RoomCryptoKeys>,
    },
    /// Покинуть комнату.
    LeaveRoom { server_name: String },
    /// Отправить сообщение.
    SendMessage {
        server_name: String,
        message: ChatMessage,
    },
    /// Отправить заявку (в друзья / на сервер).
    SendJoinRequest {
        target_id: String,
        kind: RequestKind,
        from_nick: String,
    },
    /// Ответить на входящую заявку.
    ///
    /// Для `RequestKind::Server` и `accept == true` — обязательно передать
    /// `room_keys`: owner зашифрует `inner_key || outer_key` (64 байта)
    /// через `double_encrypt` на X25519-shared-secret с приглашённым и положит
    /// результат в `JoinAccepted.encrypted_room_keys`.
    RespondToRequest {
        target_id: String,
        request_id: String,
        kind: RequestKind,
        accept: bool,
        from_nick: String,
        epoch: u64,
        room_keys: Option<RoomCryptoKeys>,
    },
    /// Сменить ник (разослать `PeerUpdated`).
    UpdateNickname { nickname: String },
    /// Кикнуть пира. После кика сеть **автоматически ротирует** ключи
    /// комнаты (генерирует новые `RoomCryptoKeys`, инкрементит `epoch`) и
    /// присылает `NetworkEvent::RoomKeysRotated`.
    KickPeer {
        server_name: String,
        target_id: String,
    },
    /// Войти в голосовой чат.
    JoinVoice { server_name: String },
    /// Выйти из голосового чата.
    LeaveVoice { server_name: String },
    Shutdown
}

/// События сеть → UI.
#[derive(Debug)]
pub enum NetworkEvent {
    /// Статусное сообщение.
    Status(String),
    /// Endpoint готов; `short_code` — короткий ID для инвайт-ссылок.
    Connected { short_code: String },
    /// Endpoint отключён.
    Disconnected,
    /// Успешно вошли в комнату.
    RoomJoined { server_name: String, short_code: String },
    /// Комнату покинули.
    RoomLeft { server_name: String },
    /// Кикнуты из комнаты.
    Kicked { server_name: String },
    /// Эпоха комнаты обновлена (без ротации ключей).
    EpochUpdated { server_name: String, epoch: u64 },
    /// **Новое.** Ключи комнаты ротированы (после `KickPeer`).
    /// App.rs должен сохранить их в storage (`set_room_crypto_keys`).
    RoomKeysRotated {
        server_name: String,
        epoch: u64,
        inner_room_key_hex: String,
        outer_room_key_hex: String,
    },
    /// В комнате появился пир.
    PeerJoined { server_name: String, peer: PeerInfo },
    /// Пир покинул комнату.
    PeerLeft { server_name: String, peer_id: String },
    /// Информация о пире обновилась.
    PeerUpdated { server_name: String, peer: PeerInfo },
    /// Получено сообщение (уже расшифрованное и проверенное).
    MessageReceived { server_name: String, message: ChatMessage },
    /// Ошибка.
    Error {
        server_name: Option<String>,
        message: String,
    },
    /// Входящая заявка.
    JoinRequestReceived(PendingRequest),
    /// Наша исходящая заявка принята.
    ///
    /// - `encrypted_room_keys: Some(_)` — только для `RequestKind::Server`.
    ///   Внутри — `double_encrypt(inner_key || outer_key, derive_dm_layers(shared))`,
    ///   64 байта после расшифровки. App.rs должен сохранить этот blob
    ///   (или расшифровать через сеть — network уже расшифровал свою копию
    ///   и подписался на серверный topic).
    JoinRequestAccepted {
        kind: RequestKind,
        from_id: String,
        from_nick: String,
        epoch: u64,
        encrypted_room_keys: Option<Vec<u8>>,
    },
    /// Наша исходящая заявка отклонена.
    JoinRequestRejected {
        kind: RequestKind,
        from_id: String,
    },
    /// Изменилось голосовое состояние пира.
    PeerVoiceState {
        server_name: String,
        peer_id: String,
        in_voice: bool,
    },
}

/// Создать пару каналов (UI ↔ сеть).
pub fn create_channels() -> (UiCommandTx, UiCommandRx, NetworkEventTx, NetworkEventRx) {
    let (ui_tx, ui_rx) = mpsc::channel(64);
    let (net_tx, net_rx) = mpsc::channel(128);
    (ui_tx, ui_rx, net_tx, net_rx)
}

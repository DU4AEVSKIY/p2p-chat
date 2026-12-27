//! Каналы связи между UI-потоком (eframe) и сетевым (tokio).
//!
//! Мульти-комнаты: сеть держит `HashMap<String, ActiveRoom>` и все
//! команды/события, касающиеся конкретной комнаты, носят `server_name`.
//! Глобальные события (`Status`, `Connected`, `Disconnected`) поля
//! `server_name` не имеют.
//!
//! Inbox-заявки: `SendJoinRequest` / `RespondToRequest` уходят в сеть,
//! сеть доставляет их в персональный Inbox-топик (`inbox_topic_id`).
//!
//! Голос: `JoinVoice` / `LeaveVoice` управляют членством в голосовом
//! чате комнаты; `PeerVoiceState` уведомляет UI, кто из участников
//! сейчас в голосе (для индикатора 🔊 в списке участников).

use tokio::sync::mpsc;

use crate::models::{ChatMessage, PeerInfo, PendingRequest, RequestKind};

/// Команда от UI к сетевому слою.
#[derive(Debug)]
pub enum UiCommand {
    /// Создать новую комнату по имени сервера.
    CreateRoom {
        server_name: String,
        nickname: String,
        owner_id: String,
        epoch: u64,
        banned_peers: Vec<String>,
        history: Vec<ChatMessage>,
    },

    /// Войти в существующую комнату по имени сервера и коротким кодам.
    JoinRoom {
        server_name: String,
        short_codes: Vec<String>,
        nickname: String,
        owner_id: String,
        epoch: u64,
        banned_peers: Vec<String>,
        history: Vec<ChatMessage>,
    },

    /// Покинуть комнату (осознанный выход).
    LeaveRoom { server_name: String },

    /// Отправить уже готовое сообщение в указанную комнату.
    SendMessage {
        server_name: String,
        message: ChatMessage,
    },

    /// Кикнуть участника. Разрешено только владельцу.
    KickPeer {
        server_name: String,
        target_id: String,
    },

    /// Сменить свой ник. Сеть рассылает `WirePacket::Hello` по всем
    /// активным комнатам.
    UpdateNickname { nickname: String },

    /// Отправить заявку в друзья или на сервер.
    SendJoinRequest {
        target_id: String,
        kind: RequestKind,
        from_nick: String,
    },

    /// Ответить на входящую заявку (принять или отклонить).
    RespondToRequest {
        target_id: String,
        request_id: String,
        kind: RequestKind,
        accept: bool,
        from_nick: String,
        epoch: u64,
    },

    /// Войти в голосовой чат комнаты: включить микрофон (`in_voice`),
    /// разослать `WirePacket::VoiceState { in_voice: true }` и начать
    /// слать кадры из `voice_rx` пирам через `MEDIA_ALPN`.
    JoinVoice { server_name: String },

    /// Выйти из голосового чата комнаты: выключить `in_voice`, разослать
    /// `WirePacket::VoiceState { in_voice: false }`, прекратить отправку
    /// кадров.
    LeaveVoice { server_name: String },

    /// Корректно завершить работу сетевого слоя.
    Shutdown,
}

/// Событие от сетевого слоя к UI.
#[derive(Debug)]
pub enum NetworkEvent {
    /// Глобальная строка статуса.
    Status(String),

    /// Локальный узел инициализирован. `short_code` = `endpoint.id().to_string()`.
    Connected { short_code: String },

    /// Сетевой слой полностью остановлен.
    Disconnected,

    /// Комната создана/присоединена.
    RoomJoined {
        server_name: String,
        short_code: String,
    },

    /// Комната покинута.
    RoomLeft { server_name: String },

    /// Нас кикнули. UI должен полностью удалить сервер из `Storage`.
    Kicked { server_name: String },

    /// Эпоха комнаты изменилась (после кика другого участника).
    EpochUpdated { server_name: String, epoch: u64 },

    /// В комнату вошёл новый участник.
    PeerJoined {
        server_name: String,
        peer: PeerInfo,
    },

    /// Участник покинул комнату.
    PeerLeft {
        server_name: String,
        peer_id: String,
    },

    /// Имя участника или его признак `is_host` обновились.
    PeerUpdated {
        server_name: String,
        peer: PeerInfo,
    },

    /// Получено сообщение чата.
    MessageReceived {
        server_name: String,
        message: ChatMessage,
    },

    /// Ошибка, которую стоит показать пользователю.
    Error {
        server_name: Option<String>,
        message: String,
    },

    /// Получена входящая заявка (в друзья или на сервер).
    JoinRequestReceived(PendingRequest),

    /// Наша исходящая заявка принята.
    JoinRequestAccepted {
        kind: RequestKind,
        from_id: String,
        from_nick: String,
        epoch: u64,
    },

    /// Наша исходящая заявка отклонена.
    JoinRequestRejected {
        kind: RequestKind,
        from_id: String,
    },

    /// Участник вошёл или вышел из голосового чата комнаты.
    /// UI обновляет индикатор 🔊 в списке участников.
    PeerVoiceState {
        server_name: String,
        peer_id: String,
        in_voice: bool,
    },
}

/// Отправляющая половина канала UI → сеть.
pub type UiCommandTx = mpsc::Sender<UiCommand>;
/// Принимающая половина канала UI → сеть.
pub type UiCommandRx = mpsc::Receiver<UiCommand>;

/// Отправляющая половина канала сеть → UI.
pub type NetworkEventTx = mpsc::Sender<NetworkEvent>;
/// Принимающая половина канала сеть → UI.
pub type NetworkEventRx = mpsc::Receiver<NetworkEvent>;

/// Размер буфера каналов по умолчанию.
pub const CHANNEL_CAPACITY: usize = 256;

/// Создаёт пару каналов: (UI → сеть) и (сеть → UI).
pub fn create_channels() -> (UiCommandTx, UiCommandRx, NetworkEventTx, NetworkEventRx) {
    let (ui_tx, ui_rx) = mpsc::channel(CHANNEL_CAPACITY);
    let (net_tx, net_rx) = mpsc::channel(CHANNEL_CAPACITY);
    (ui_tx, ui_rx, net_tx, net_rx)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::models::MessageKind;

    #[tokio::test]
    async fn ui_to_network_carries_create_room_with_metadata() {
        let (ui_tx, mut ui_rx, _net_tx, _net_rx) = create_channels();

        ui_tx
            .send(UiCommand::CreateRoom {
                server_name: "my-room".into(),
                nickname: "Alice".into(),
                owner_id: "owner-1".into(),
                epoch: 0,
                banned_peers: vec!["bad-1".into()],
                history: Vec::new(),
            })
            .await
            .unwrap();

        match ui_rx.recv().await {
            Some(UiCommand::CreateRoom {
                server_name,
                owner_id,
                epoch,
                banned_peers,
                ..
            }) => {
                assert_eq!(server_name, "my-room");
                assert_eq!(owner_id, "owner-1");
                assert_eq!(epoch, 0);
                assert_eq!(banned_peers, vec!["bad-1".to_string()]);
            }
            other => panic!("неожиданное сообщение: {:?}", other),
        }
    }

    #[tokio::test]
    async fn ui_to_network_carries_join_room_with_metadata() {
        let (ui_tx, mut ui_rx, _net_tx, _net_rx) = create_channels();

        ui_tx
            .send(UiCommand::JoinRoom {
                server_name: "room".into(),
                short_codes: vec!["abcd1234".into(), "efgh5678".into()],
                nickname: "Bob".into(),
                owner_id: "owner-1".into(),
                epoch: 2,
                banned_peers: vec!["bad-1".into()],
                history: Vec::new(),
            })
            .await
            .unwrap();

        match ui_rx.recv().await {
            Some(UiCommand::JoinRoom {
                server_name,
                short_codes,
                epoch,
                banned_peers,
                ..
            }) => {
                assert_eq!(server_name, "room");
                assert_eq!(short_codes.len(), 2);
                assert_eq!(epoch, 2);
                assert_eq!(banned_peers, vec!["bad-1".to_string()]);
            }
            other => panic!("неожиданное сообщение: {:?}", other),
        }
    }

    #[tokio::test]
    async fn ui_to_network_carries_send_message_with_server_name() {
        let (ui_tx, mut ui_rx, _net_tx, _net_rx) = create_channels();
        let msg = ChatMessage::new("peer-1", "Alice", "hi", MessageKind::Text);

        ui_tx
            .send(UiCommand::SendMessage {
                server_name: "room".into(),
                message: msg.clone(),
            })
            .await
            .unwrap();

        match ui_rx.recv().await {
            Some(UiCommand::SendMessage {
                server_name,
                message,
            }) => {
                assert_eq!(server_name, "room");
                assert_eq!(message.id, msg.id);
                assert_eq!(message.content, "hi");
            }
            other => panic!("неожиданное сообщение: {:?}", other),
        }
    }

    #[tokio::test]
    async fn ui_to_network_carries_update_nickname() {
        let (ui_tx, mut ui_rx, _net_tx, _net_rx) = create_channels();

        ui_tx
            .send(UiCommand::UpdateNickname {
                nickname: "NewNick".into(),
            })
            .await
            .unwrap();

        match ui_rx.recv().await {
            Some(UiCommand::UpdateNickname { nickname }) => {
                assert_eq!(nickname, "NewNick");
            }
            other => panic!("неожиданное сообщение: {:?}", other),
        }
    }

    #[tokio::test]
    async fn ui_to_network_carries_leave_room_with_server_name() {
        let (ui_tx, mut ui_rx, _net_tx, _net_rx) = create_channels();

        ui_tx
            .send(UiCommand::LeaveRoom {
                server_name: "room".into(),
            })
            .await
            .unwrap();

        match ui_rx.recv().await {
            Some(UiCommand::LeaveRoom { server_name }) => {
                assert_eq!(server_name, "room");
            }
            other => panic!("неожиданное сообщение: {:?}", other),
        }
    }

    #[tokio::test]
    async fn ui_to_network_carries_kick_peer() {
        let (ui_tx, mut ui_rx, _net_tx, _net_rx) = create_channels();

        ui_tx
            .send(UiCommand::KickPeer {
                server_name: "room".into(),
                target_id: "bad-1".into(),
            })
            .await
            .unwrap();

        match ui_rx.recv().await {
            Some(UiCommand::KickPeer {
                server_name,
                target_id,
            }) => {
                assert_eq!(server_name, "room");
                assert_eq!(target_id, "bad-1");
            }
            other => panic!("неожиданное сообщение: {:?}", other),
        }
    }

    #[tokio::test]
    async fn ui_to_network_carries_send_join_request_friend() {
        let (ui_tx, mut ui_rx, _net_tx, _net_rx) = create_channels();

        ui_tx
            .send(UiCommand::SendJoinRequest {
                target_id: "peer-2".into(),
                kind: RequestKind::Friend,
                from_nick: "Alice".into(),
            })
            .await
            .unwrap();

        match ui_rx.recv().await {
            Some(UiCommand::SendJoinRequest {
                target_id,
                kind,
                from_nick,
            }) => {
                assert_eq!(target_id, "peer-2");
                assert_eq!(kind, RequestKind::Friend);
                assert_eq!(from_nick, "Alice");
            }
            other => panic!("неожиданное сообщение: {:?}", other),
        }
    }

    #[tokio::test]
    async fn ui_to_network_carries_send_join_request_server() {
        let (ui_tx, mut ui_rx, _net_tx, _net_rx) = create_channels();

        ui_tx
            .send(UiCommand::SendJoinRequest {
                target_id: "owner-1".into(),
                kind: RequestKind::Server {
                    server_name: "room-a".into(),
                },
                from_nick: "Alice".into(),
            })
            .await
            .unwrap();

        match ui_rx.recv().await {
            Some(UiCommand::SendJoinRequest { kind, .. }) => {
                assert_eq!(
                    kind,
                    RequestKind::Server {
                        server_name: "room-a".into()
                    }
                );
            }
            other => panic!("неожиданное сообщение: {:?}", other),
        }
    }

    #[tokio::test]
    async fn ui_to_network_carries_respond_to_request_accept() {
        let (ui_tx, mut ui_rx, _net_tx, _net_rx) = create_channels();

        ui_tx
            .send(UiCommand::RespondToRequest {
                target_id: "peer-1".into(),
                request_id: "req-1".into(),
                kind: RequestKind::Friend,
                accept: true,
                from_nick: "Owner".into(),
                epoch: 0,
            })
            .await
            .unwrap();

        match ui_rx.recv().await {
            Some(UiCommand::RespondToRequest {
                target_id,
                request_id,
                kind,
                accept,
                from_nick,
                epoch,
            }) => {
                assert_eq!(target_id, "peer-1");
                assert_eq!(request_id, "req-1");
                assert_eq!(kind, RequestKind::Friend);
                assert!(accept);
                assert_eq!(from_nick, "Owner");
                assert_eq!(epoch, 0);
            }
            other => panic!("неожиданное сообщение: {:?}", other),
        }
    }

    #[tokio::test]
    async fn ui_to_network_carries_respond_to_request_reject() {
        let (ui_tx, mut ui_rx, _net_tx, _net_rx) = create_channels();

        ui_tx
            .send(UiCommand::RespondToRequest {
                target_id: "peer-1".into(),
                request_id: "req-1".into(),
                kind: RequestKind::Server {
                    server_name: "room-a".into(),
                },
                accept: false,
                from_nick: "Owner".into(),
                epoch: 3,
            })
            .await
            .unwrap();

        match ui_rx.recv().await {
            Some(UiCommand::RespondToRequest { accept, epoch, .. }) => {
                assert!(!accept);
                assert_eq!(epoch, 3);
            }
            other => panic!("неожиданное сообщение: {:?}", other),
        }
    }

    #[tokio::test]
    async fn ui_to_network_carries_join_voice() {
        let (ui_tx, mut ui_rx, _net_tx, _net_rx) = create_channels();

        ui_tx
            .send(UiCommand::JoinVoice {
                server_name: "room-a".into(),
            })
            .await
            .unwrap();

        match ui_rx.recv().await {
            Some(UiCommand::JoinVoice { server_name }) => {
                assert_eq!(server_name, "room-a");
            }
            other => panic!("неожиданное сообщение: {:?}", other),
        }
    }

    #[tokio::test]
    async fn ui_to_network_carries_leave_voice() {
        let (ui_tx, mut ui_rx, _net_tx, _net_rx) = create_channels();

        ui_tx
            .send(UiCommand::LeaveVoice {
                server_name: "room-a".into(),
            })
            .await
            .unwrap();

        match ui_rx.recv().await {
            Some(UiCommand::LeaveVoice { server_name }) => {
                assert_eq!(server_name, "room-a");
            }
            other => panic!("неожиданное сообщение: {:?}", other),
        }
    }

    #[tokio::test]
    async fn network_to_ui_carries_peer_updated() {
        let (_ui_tx, _ui_rx, net_tx, mut net_rx) = create_channels();

        let peer = PeerInfo::new("peer-1", "Alice", true);
        net_tx
            .send(NetworkEvent::PeerUpdated {
                server_name: "room".into(),
                peer: peer.clone(),
            })
            .await
            .unwrap();

        match net_rx.recv().await {
            Some(NetworkEvent::PeerUpdated { server_name, peer }) => {
                assert_eq!(server_name, "room");
                assert_eq!(peer.id, "peer-1");
                assert_eq!(peer.name, "Alice");
                assert!(peer.is_host);
            }
            other => panic!("неожиданное событие: {:?}", other),
        }
    }

    #[tokio::test]
    async fn network_to_ui_carries_kicked_event() {
        let (_ui_tx, _ui_rx, net_tx, mut net_rx) = create_channels();

        net_tx
            .send(NetworkEvent::Kicked {
                server_name: "room".into(),
            })
            .await
            .unwrap();

        match net_rx.recv().await {
            Some(NetworkEvent::Kicked { server_name }) => {
                assert_eq!(server_name, "room");
            }
            other => panic!("неожиданное событие: {:?}", other),
        }
    }

    #[tokio::test]
    async fn network_to_ui_carries_epoch_updated() {
        let (_ui_tx, _ui_rx, net_tx, mut net_rx) = create_channels();

        net_tx
            .send(NetworkEvent::EpochUpdated {
                server_name: "room".into(),
                epoch: 3,
            })
            .await
            .unwrap();

        match net_rx.recv().await {
            Some(NetworkEvent::EpochUpdated { server_name, epoch }) => {
                assert_eq!(server_name, "room");
                assert_eq!(epoch, 3);
            }
            other => panic!("неожиданное событие: {:?}", other),
        }
    }

    #[tokio::test]
    async fn network_to_ui_carries_peer_events_with_server_name() {
        let (_ui_tx, _ui_rx, net_tx, mut net_rx) = create_channels();

        let peer = PeerInfo::new("peer-1", "Peer", false);
        net_tx
            .send(NetworkEvent::PeerJoined {
                server_name: "room".into(),
                peer: peer.clone(),
            })
            .await
            .unwrap();

        match net_rx.recv().await {
            Some(NetworkEvent::PeerJoined { server_name, peer }) => {
                assert_eq!(server_name, "room");
                assert_eq!(peer.id, "peer-1");
            }
            other => panic!("неожиданное событие: {:?}", other),
        }

        net_tx
            .send(NetworkEvent::PeerLeft {
                server_name: "room".into(),
                peer_id: "peer-1".into(),
            })
            .await
            .unwrap();

        match net_rx.recv().await {
            Some(NetworkEvent::PeerLeft { server_name, peer_id }) => {
                assert_eq!(server_name, "room");
                assert_eq!(peer_id, "peer-1");
            }
            other => panic!("неожиданное событие: {:?}", other),
        }
    }

    #[tokio::test]
    async fn network_to_ui_carries_peer_voice_state() {
        let (_ui_tx, _ui_rx, net_tx, mut net_rx) = create_channels();

        net_tx
            .send(NetworkEvent::PeerVoiceState {
                server_name: "room-a".into(),
                peer_id: "peer-1".into(),
                in_voice: true,
            })
            .await
            .unwrap();

        match net_rx.recv().await {
            Some(NetworkEvent::PeerVoiceState {
                server_name,
                peer_id,
                in_voice,
            }) => {
                assert_eq!(server_name, "room-a");
                assert_eq!(peer_id, "peer-1");
                assert!(in_voice);
            }
            other => panic!("неожиданное событие: {:?}", other),
        }

        net_tx
            .send(NetworkEvent::PeerVoiceState {
                server_name: "room-a".into(),
                peer_id: "peer-1".into(),
                in_voice: false,
            })
            .await
            .unwrap();

        match net_rx.recv().await {
            Some(NetworkEvent::PeerVoiceState { in_voice, .. }) => {
                assert!(!in_voice);
            }
            other => panic!("неожиданное событие: {:?}", other),
        }
    }

    #[tokio::test]
    async fn network_to_ui_carries_join_request_received() {
        let (_ui_tx, _ui_rx, net_tx, mut net_rx) = create_channels();

        let req = PendingRequest::new("req-1", RequestKind::Friend, "peer-1", "Alice");
        net_tx
            .send(NetworkEvent::JoinRequestReceived(req.clone()))
            .await
            .unwrap();

        match net_rx.recv().await {
            Some(NetworkEvent::JoinRequestReceived(r)) => {
                assert_eq!(r.id, "req-1");
                assert_eq!(r.kind, RequestKind::Friend);
                assert_eq!(r.from_id, "peer-1");
                assert_eq!(r.from_nick, "Alice");
            }
            other => panic!("неожиданное событие: {:?}", other),
        }
    }

    #[tokio::test]
    async fn network_to_ui_carries_join_request_accepted() {
        let (_ui_tx, _ui_rx, net_tx, mut net_rx) = create_channels();

        net_tx
            .send(NetworkEvent::JoinRequestAccepted {
                kind: RequestKind::Server {
                    server_name: "room-a".into(),
                },
                from_id: "owner-1".into(),
                from_nick: "Owner".into(),
                epoch: 4,
            })
            .await
            .unwrap();

        match net_rx.recv().await {
            Some(NetworkEvent::JoinRequestAccepted {
                kind,
                from_id,
                from_nick,
                epoch,
            }) => {
                assert_eq!(
                    kind,
                    RequestKind::Server {
                        server_name: "room-a".into()
                    }
                );
                assert_eq!(from_id, "owner-1");
                assert_eq!(from_nick, "Owner");
                assert_eq!(epoch, 4);
            }
            other => panic!("неожиданное событие: {:?}", other),
        }
    }

    #[tokio::test]
    async fn network_to_ui_carries_join_request_rejected() {
        let (_ui_tx, _ui_rx, net_tx, mut net_rx) = create_channels();

        net_tx
            .send(NetworkEvent::JoinRequestRejected {
                kind: RequestKind::Friend,
                from_id: "owner-1".into(),
            })
            .await
            .unwrap();

        match net_rx.recv().await {
            Some(NetworkEvent::JoinRequestRejected { kind, from_id }) => {
                assert_eq!(kind, RequestKind::Friend);
                assert_eq!(from_id, "owner-1");
            }
            other => panic!("неожиданное событие: {:?}", other),
        }
    }

    #[tokio::test]
    async fn channel_closes_when_all_senders_dropped() {
        let (ui_tx, mut ui_rx, _net_tx, _net_rx) = create_channels();
        drop(ui_tx);
        assert!(ui_rx.recv().await.is_none());
    }
}
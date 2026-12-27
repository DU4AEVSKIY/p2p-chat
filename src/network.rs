//! Сетевой слой: iroh Endpoint + iroh-gossip + Router + mDNS + медиа-протокол.
//!
//! Мульти-комнаты + обмен никами (Hello) + криптографический кик +
//! персональный Inbox для заявок + голосовой чат через отдельный ALPN
//! (`MEDIA_ALPN`).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use futures_lite::StreamExt;
use iroh::endpoint::{presets, Connection};
use iroh::protocol::{AcceptError, ProtocolHandler, Router};
use iroh::{Endpoint, EndpointId, SecretKey};
use iroh_gossip::api::{Event, GossipReceiver, GossipSender, GossipTopic};
use iroh_gossip::net::Gossip;
use iroh_gossip::proto::TopicId;
use iroh_gossip::ALPN;
use iroh_mdns_address_lookup::MdnsAddressLookup;
use tokio::sync::{mpsc, Mutex};
use tokio::task::JoinHandle;
use tracing::{debug, error, info, warn};

use crate::audio::AudioHandle;
use crate::channels::{NetworkEvent, NetworkEventTx, UiCommand, UiCommandRx};
use crate::models::{
    inbox_topic_id, new_id, topic_id_from_server_name, ChatMessage, MediaPacket,
    PeerInfo, PendingRequest, RequestKind, WirePacket, MEDIA_ALPN,
};

/// Внутренние события от `receive_loop` к основному циклу.
#[derive(Debug)]
enum InternalEvent {
    Resubscribe { server_name: String, new_epoch: u64 },
    Kicked { server_name: String },
}

/// Разделяемое состояние комнаты.
#[derive(Debug)]
struct RoomState {
    owner_id: String,
    epoch: u64,
    banned_peers: Vec<String>,
    known_peers: Vec<String>,
    online_peers: Vec<String>,
    history: Vec<ChatMessage>,
    nickname: String,
    peer_names: HashMap<String, String>,
    hello_sent_to: HashSet<String>,
}

impl RoomState {
    fn new(
        owner_id: String,
        epoch: u64,
        banned_peers: Vec<String>,
        history: Vec<ChatMessage>,
        nickname: String,
    ) -> Self {
        Self {
            owner_id,
            epoch,
            banned_peers,
            known_peers: Vec::new(),
            online_peers: Vec::new(),
            history,
            nickname,
            peer_names: HashMap::new(),
            hello_sent_to: HashSet::new(),
        }
    }

    fn is_banned(&self, peer_id: &str) -> bool {
        self.banned_peers.iter().any(|b| b == peer_id)
    }

    fn add_banned(&mut self, peer_id: &str) {
        if !self.is_banned(peer_id) {
            self.banned_peers.push(peer_id.to_string());
        }
    }

    fn add_known(&mut self, peer_id: &str) {
        if !self.known_peers.iter().any(|p| p == peer_id) {
            self.known_peers.push(peer_id.to_string());
        }
    }

    fn add_online(&mut self, peer_id: &str) {
        if !self.online_peers.iter().any(|p| p == peer_id) {
            self.online_peers.push(peer_id.to_string());
        }
    }

    fn remove_online(&mut self, peer_id: &str) {
        self.online_peers.retain(|p| p != peer_id);
    }
}

struct ActiveRoom {
    sender: GossipSender,
    recv_task: JoinHandle<()>,
    state: Arc<Mutex<RoomState>>,
    server_name: String,
    topic_id: TopicId,
    local_id: EndpointId,
}

impl ActiveRoom {
    async fn broadcast_chat(&self, msg: &ChatMessage) -> Result<()> {
        {
            let mut st = self.state.lock().await;
            if !st.history.iter().any(|m| m.id == msg.id) {
                st.history.push(msg.clone());
            }
        }
        let packet = WirePacket::Chat(msg.clone());
        let bytes = serde_json::to_vec(&packet)
            .context("сериализация WirePacket::Chat")?;
        self.sender
            .broadcast(bytes.into())
            .await
            .context("GossipSender::broadcast")?;
        Ok(())
    }

    async fn broadcast_kick(
        &self,
        target_id: &str,
        new_epoch: u64,
        owner_id: &str,
    ) -> Result<()> {
        let packet = WirePacket::KickPeer {
            target_id: target_id.to_string(),
            new_epoch,
            owner_id: owner_id.to_string(),
        };
        let bytes = serde_json::to_vec(&packet)
            .context("сериализация WirePacket::KickPeer")?;
        self.sender
            .broadcast(bytes.into())
            .await
            .context("GossipSender::broadcast (kick)")?;
        Ok(())
    }

    async fn broadcast_hello(&self, local_id: &str, nickname: &str) -> Result<()> {
        let packet = WirePacket::Hello {
            sender_id: local_id.to_string(),
            nickname: nickname.to_string(),
        };
        let bytes = serde_json::to_vec(&packet)
            .context("сериализация WirePacket::Hello")?;
        self.sender
            .broadcast(bytes.into())
            .await
            .context("GossipSender::broadcast (hello)")?;
        Ok(())
    }

    async fn broadcast_voice_state(&self, local_id: &str, in_voice: bool) -> Result<()> {
        let packet = WirePacket::VoiceState {
            sender_id: local_id.to_string(),
            in_voice,
        };
        let bytes = serde_json::to_vec(&packet)
            .context("сериализация WirePacket::VoiceState")?;
        self.sender
            .broadcast(bytes.into())
            .await
            .context("GossipSender::broadcast (voice_state)")?;
        Ok(())
    }

    async fn leave(self) {
        self.recv_task.abort();
        drop(self.sender);
    }
}

/// Укорачивает длинный EndpointId для показа в системных сообщениях.
fn short_id_string(id: &str) -> String {
    if id.len() <= 12 {
        id.to_string()
    } else {
        format!("{}…{}", &id[..8], &id[id.len() - 4..])
    }
}

// ---------------------------------------------------------------------------
// Медиа-протокол (голос, будущий экран)
// ---------------------------------------------------------------------------

/// Обработчик входящих медиа-соединений по `MEDIA_ALPN`.
///
/// Читает QUIC-датаграммы, десериализует `MediaPacket` и для `VoiceFrame`
/// воспроизводит звук **только** если `room_name` совпадает с активной
/// голосовой комнатой (`active_voice_room`). Это защищает от случайного
/// воспроизведения кадров из чужих комнат/личек, если на один и тот же
/// узел приходят голосовые потоки из нескольких мест.
#[derive(Debug)]
struct MediaProtocol {
    audio_handle: Option<AudioHandle>,
    active_voice_room: Arc<Mutex<Option<String>>>,
}

impl ProtocolHandler for MediaProtocol {
    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
        loop {
            match connection.read_datagram().await {
                Ok(bytes) => {
                    match serde_json::from_slice::<MediaPacket>(&bytes) {
                        Ok(MediaPacket::VoiceFrame { room_name, pcm16 }) => {
                            let is_active = {
                                let guard = self.active_voice_room.lock().await;
                                guard.as_deref() == Some(room_name.as_str())
                            };
                            if !is_active {
                                debug!(
                                    "media: VoiceFrame для '{}' проигнорирован \
                                     (не активная голосовая комната)",
                                    room_name
                                );
                                continue;
                            }

                            debug!(
                                "media: получен VoiceFrame для '{}' ({} байт)",
                                room_name,
                                pcm16.len()
                            );
                            if let Some(handle) = &self.audio_handle {
                                handle.play_pcm16(&pcm16);
                            }
                        }
                        Ok(MediaPacket::ScreenFrame {
                            room_name,
                            width,
                            height,
                            jpeg_data,
                        }) => {
                            debug!(
                                "media: получен ScreenFrame для '{}' ({}x{}, {} байт JPEG) — пока игнорируем",
                                room_name,
                                width,
                                height,
                                jpeg_data.len()
                            );
                        }
                        Err(e) => {
                            warn!("media: не удалось десериализовать MediaPacket: {e:#}");
                        }
                    }
                }
                Err(e) => {
                    debug!("media: соединение закрыто или ошибка чтения: {e}");
                    break;
                }
            }
        }
        Ok(())
    }
}

/// Отправляет `MediaPacket` указанному пиру через `MEDIA_ALPN`.
///
/// Соединения кэшируются в `media_conns`: если уже есть живое
/// соединение с `peer_id` (`close_reason().is_none()`), используется оно.
/// Если нет — открывается новое и сохраняется в кэш.
///
/// Никаких `sleep`/`close` на каждый кадр: голос идёт на ~50 fps,
/// постоянное переподключение создавало бы лавину QUIC handshake'ов.
/// Если `send_datagram` вернул ошибку (соединение успело закрыться),
/// запись удаляется из кэша — на следующем кадре произойдёт
/// переподключение.
async fn send_media_packet(
    endpoint: &Endpoint,
    media_conns: &Arc<Mutex<HashMap<EndpointId, Connection>>>,
    peer_id: EndpointId,
    packet: &MediaPacket,
) -> Result<()> {
    // 1. Попытаться взять готовое соединение из кэша.
    let existing = {
        let guard = media_conns.lock().await;
        guard.get(&peer_id).cloned()
    };

    let conn = match existing {
        Some(c) if c.close_reason().is_none() => c,
        _ => {
            // 2. Открыть новое соединение и сохранить в кэш.
            let new_conn = endpoint
                .connect(peer_id, MEDIA_ALPN)
                .await
                .with_context(|| format!("connect media к {peer_id}"))?;
            let mut guard = media_conns.lock().await;
            guard.insert(peer_id, new_conn.clone());
            new_conn
        }
    };

    // 3. Сериализовать и отправить датаграммой.
    let bytes =
        serde_json::to_vec(packet).context("сериализация MediaPacket")?;

    if let Err(e) = conn.send_datagram(bytes.into()) {
        warn!("send_datagram (media) к {peer_id}: {e}");
        // Удаляем соединение из кэша — на следующем кадре переподключимся.
        let mut guard = media_conns.lock().await;
        guard.remove(&peer_id);
        return Err(anyhow::anyhow!("send_datagram: {e}"));
    }

    Ok(())
}

/// Закрывает все кэшированные медиа-соединения и очищает кэш.
///
/// Вызывается при `LeaveVoice`, `Shutdown`, `Kicked`, `LeaveRoom`
/// (если покидаем активную голосовую комнату).
async fn close_all_media_conns(
    media_conns: &Arc<Mutex<HashMap<EndpointId, Connection>>>,
) {
    let mut guard = media_conns.lock().await;
    for (_, conn) in guard.drain() {
        conn.close(0u32.into(), b"bye");
    }
}

// ---------------------------------------------------------------------------
// Inbox-топик (заявки в друзья/на серверы)
// ---------------------------------------------------------------------------

/// Отправляет `WirePacket` в Inbox-топик указанного пира.
///
/// Подписывается на `inbox_topic_id(target_id)` с bootstrap = target_id,
/// явно вызывает `join_peers`, ждёт ~800 мс (чтобы iroh-gossip успел
/// установить соединение), выполняет `broadcast`, затем отпускает подписку.
///
/// Запускается через `tokio::spawn`, чтобы не блокировать основной цикл
/// `select!`.
async fn send_to_peer_inbox(
    gossip: &Gossip,
    target_id: &str,
    packet: WirePacket,
) {
    let target = match target_id.trim().parse::<EndpointId>() {
        Ok(id) => id,
        Err(e) => {
            warn!(
                "send_to_peer_inbox: не удалось распарсить '{}': {e}",
                target_id
            );
            return;
        }
    };

    let topic_bytes = inbox_topic_id(target_id);
    let topic_id = TopicId::from_bytes(topic_bytes);

    let topic = match gossip.subscribe(topic_id, vec![target]).await {
        Ok(t) => t,
        Err(e) => {
            warn!(
                "send_to_peer_inbox: subscribe inbox '{}': {e:#}",
                target_id
            );
            return;
        }
    };

    let (sender, _receiver) = topic.split();

    if let Err(e) = sender.join_peers(vec![target]).await {
        warn!(
            "send_to_peer_inbox: join_peers '{}': {e:#}",
            target_id
        );
    }

    tokio::time::sleep(Duration::from_millis(800)).await;

    let bytes = match serde_json::to_vec(&packet) {
        Ok(b) => b,
        Err(e) => {
            warn!("send_to_peer_inbox: сериализация: {e:#}");
            return;
        }
    };

    if let Err(e) = sender.broadcast(bytes.into()).await {
        warn!(
            "send_to_peer_inbox: broadcast в inbox '{}': {e:#}",
            target_id
        );
    } else {
        debug!(
            "send_to_peer_inbox: пакет отправлен в inbox '{}'",
            target_id
        );
    }

    tokio::time::sleep(Duration::from_millis(500)).await;
    drop(sender);
}

/// Фоновая задача: слушает персональный Inbox-топик (`inbox_topic_id`).
async fn inbox_loop(
    gossip: &Gossip,
    local_id: EndpointId,
    net_tx: NetworkEventTx,
) {
    let local_id_str = local_id.to_string();
    let topic_bytes = inbox_topic_id(&local_id_str);
    let topic_id = TopicId::from_bytes(topic_bytes);

    let topic = match gossip.subscribe(topic_id, Vec::new()).await {
        Ok(t) => t,
        Err(e) => {
            error!("inbox_loop: subscribe inbox: {e:#}");
            return;
        }
    };

    let (_sender, mut receiver) = topic.split();

    info!("inbox_loop запущен для {}", local_id_str);

    while let Some(event_res) = receiver.next().await {
        match event_res {
            Ok(Event::Received(msg)) => {
                match serde_json::from_slice::<WirePacket>(&msg.content) {
                    Ok(WirePacket::JoinRequest {
                        request_id,
                        kind,
                        from_id,
                        from_nick,
                    }) => {
                        let req = PendingRequest::new(
                            request_id,
                            kind,
                            from_id,
                            from_nick,
                        );
                        if net_tx
                            .send(NetworkEvent::JoinRequestReceived(req))
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }

                    Ok(WirePacket::JoinAccepted {
                        kind,
                        from_id,
                        from_nick,
                        epoch,
                        ..
                    }) => {
                        if net_tx
                            .send(NetworkEvent::JoinRequestAccepted {
                                kind,
                                from_id,
                                from_nick,
                                epoch,
                            })
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }

                    Ok(WirePacket::JoinRejected {
                        kind, from_id, ..
                    }) => {
                        if net_tx
                            .send(NetworkEvent::JoinRequestRejected {
                                kind,
                                from_id,
                            })
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }

                    Ok(other) => {
                        debug!("inbox_loop: проигнорирован пакет {:?}", other);
                    }

                    Err(e) => {
                        warn!("inbox_loop: не удалось десериализовать: {e:#}");
                    }
                }
            }

            Ok(Event::Lagged) => {
                warn!("inbox_loop: receiver отстал");
            }

            Ok(_) => {}

            Err(e) => {
                error!("inbox_loop: ошибка GossipReceiver: {e:#}");
                break;
            }
        }
    }

    info!("inbox_loop завершён для {}", local_id_str);
}

// ---------------------------------------------------------------------------
// Точка входа
// ---------------------------------------------------------------------------

/// Точка входа сетевого слоя.
///
/// `secret_key` — 32 байта из `Storage::get_or_init_secret_key`.
/// `audio_handle` — опциональный хэндл аудио-движка (для воспроизведения
/// входящих голосовых кадров). `voice_rx` — канал, из которого приходят
/// готовые голосовые кадры от `cpal` (20 мс, 640 байт).
pub async fn run_network(
    secret_key: [u8; 32],
    mut ui_rx: UiCommandRx,
    net_tx: NetworkEventTx,
    audio_handle: Option<AudioHandle>,
    voice_rx: mpsc::Receiver<Vec<u8>>,
) {
    if let Err(e) =
        run_network_inner(secret_key, &mut ui_rx, &net_tx, audio_handle, voice_rx)
            .await
    {
        error!("сетевой слой упал: {e:#}");
        let _ = net_tx
            .send(NetworkEvent::Error {
                server_name: None,
                message: format!("сетевой слой: {e:#}"),
            })
            .await;
    }
}

async fn run_network_inner(
    secret_key: [u8; 32],
    ui_rx: &mut UiCommandRx,
    net_tx: &NetworkEventTx,
    audio_handle: Option<AudioHandle>,
    voice_rx: mpsc::Receiver<Vec<u8>>,
) -> Result<()> {
    net_tx
        .send(NetworkEvent::Status("инициализация iroh endpoint...".into()))
        .await
        .ok();

    let key = SecretKey::from_bytes(&secret_key);
    let endpoint = Endpoint::builder(presets::N0)
        .secret_key(key)
        .bind()
        .await
        .context("Endpoint::builder(presets::N0).secret_key(key).bind()")?;

    let mdns = MdnsAddressLookup::builder()
        .build(endpoint.id())
        .context("MdnsAddressLookup::build")?;
    endpoint
        .address_lookup()
        .context("endpoint.address_lookup()")?
        .add(mdns.clone());
    info!("mDNS address lookup добавлен");

    let local_id = endpoint.id();
    info!("локальный EndpointId: {local_id}");

    match tokio::time::timeout(Duration::from_secs(15), endpoint.online()).await {
        Ok(_) => info!("endpoint.online() завершён — адреса опубликованы"),
        Err(_) => warn!("endpoint.online() не завершился за 15с — продолжаем"),
    }

    let gossip = Gossip::builder().spawn(endpoint.clone());

    // --- Общее состояние голоса и медиа-соединений --------------------------
    let active_voice_room: Arc<Mutex<Option<String>>> =
        Arc::new(Mutex::new(None));
    let media_conns: Arc<Mutex<HashMap<EndpointId, Connection>>> =
        Arc::new(Mutex::new(HashMap::new()));

    // --- Медиа-протокол (голос, будущий экран) ------------------------------
    let media_protocol = MediaProtocol {
        audio_handle: audio_handle.clone(),
        active_voice_room: active_voice_room.clone(),
    };

    let router = Router::builder(endpoint.clone())
        .accept(ALPN, gossip.clone())
        .accept(MEDIA_ALPN, media_protocol)
        .spawn();

    net_tx
        .send(NetworkEvent::Connected {
            short_code: local_id.to_string(),
        })
        .await
        .ok();

    // --- Персональный Inbox: слушаем заявки и ответы ------------------------
    let inbox_gossip = gossip.clone();
    let inbox_net_tx = net_tx.clone();
    tokio::spawn(async move {
        inbox_loop(&inbox_gossip, local_id, inbox_net_tx).await;
    });

    let (internal_tx, mut internal_rx) = mpsc::channel::<InternalEvent>(32);

    let mut rooms: HashMap<String, ActiveRoom> = HashMap::new();
    let mut reconnect_interval = tokio::time::interval(Duration::from_secs(10));
    reconnect_interval
        .set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    // Канал голосовых кадров от cpal.
    let mut voice_rx = voice_rx;

    loop {
        tokio::select! {
            Some(cmd) = ui_rx.recv() => {
                match cmd {
                    UiCommand::CreateRoom {
                        server_name,
                        nickname,
                        owner_id,
                        epoch,
                        banned_peers,
                        history,
                    } => {
                        if let Some(room) = rooms.remove(&server_name) {
                            room.leave().await;
                        }

                        match create_room(
                            &gossip,
                            &server_name,
                            &nickname,
                            &owner_id,
                            epoch,
                            banned_peers,
                            history,
                            local_id,
                            internal_tx.clone(),
                            net_tx,
                        )
                        .await
                        {
                            Ok(room) => {
                                rooms.insert(server_name.clone(), room);
                                net_tx
                                    .send(NetworkEvent::RoomJoined {
                                        server_name,
                                        short_code: local_id.to_string(),
                                    })
                                    .await
                                    .ok();
                            }
                            Err(e) => {
                                error!(
                                    "не удалось создать комнату '{server_name}': {e:#}"
                                );
                                let _ = net_tx
                                    .send(NetworkEvent::Error {
                                        server_name: Some(server_name),
                                        message: format!(
                                            "не удалось создать комнату: {e:#}"
                                        ),
                                    })
                                    .await;
                            }
                        }
                    }

                    UiCommand::JoinRoom {
                        server_name,
                        short_codes,
                        nickname,
                        owner_id,
                        epoch,
                        banned_peers,
                        history,
                    } => {
                        if let Some(room) = rooms.remove(&server_name) {
                            room.leave().await;
                        }

                        match join_room(
                            &gossip,
                            &server_name,
                            &short_codes,
                            &nickname,
                            &owner_id,
                            epoch,
                            banned_peers,
                            history,
                            local_id,
                            internal_tx.clone(),
                            net_tx,
                        )
                        .await
                        {
                            Ok(room) => {
                                rooms.insert(server_name.clone(), room);
                                net_tx
                                    .send(NetworkEvent::RoomJoined {
                                        server_name,
                                        short_code: local_id.to_string(),
                                    })
                                    .await
                                    .ok();
                            }
                            Err(e) => {
                                error!(
                                    "не удалось войти в комнату '{server_name}': {e:#}"
                                );
                                let _ = net_tx
                                    .send(NetworkEvent::Error {
                                        server_name: Some(server_name),
                                        message: format!(
                                            "не удалось войти в комнату: {e:#}"
                                        ),
                                    })
                                    .await;
                            }
                        }
                    }

                    UiCommand::LeaveRoom { server_name } => {
                        // Если покидаем комнату, в голосе которой сидим —
                        // выключаем микрофон и рвём все медиа-соединения.
                        {
                            let mut guard = active_voice_room.lock().await;
                            if guard.as_deref() == Some(server_name.as_str()) {
                                *guard = None;
                                if let Some(handle) = &audio_handle {
                                    handle.flags().set_in_voice(false);
                                }
                                close_all_media_conns(&media_conns).await;
                            }
                        }

                        if let Some(room) = rooms.remove(&server_name) {
                            room.leave().await;
                            net_tx
                                .send(NetworkEvent::RoomLeft { server_name })
                                .await
                                .ok();
                        } else {
                            net_tx
                                .send(NetworkEvent::Status(format!(
                                    "комната '{server_name}' не активна"
                                )))
                                .await
                                .ok();
                        }
                    }

                    UiCommand::SendMessage { server_name, message } => {
                        if let Some(room) = rooms.get(&server_name) {
                            if let Err(e) = room.broadcast_chat(&message).await {
                                warn!(
                                    "ошибка отправки в '{server_name}': {e:#}"
                                );
                                let _ = net_tx
                                    .send(NetworkEvent::Error {
                                        server_name: Some(server_name),
                                        message: format!(
                                            "ошибка отправки: {e:#}"
                                        ),
                                    })
                                    .await;
                            }
                        } else {
                            net_tx
                                .send(NetworkEvent::Status(format!(
                                    "комната '{server_name}' не активна — сообщение не отправлено"
                                )))
                                .await
                                .ok();
                        }
                    }

                    UiCommand::KickPeer { server_name, target_id } => {
                        handle_kick_peer(
                            &mut rooms,
                            &gossip,
                            &server_name,
                            &target_id,
                            &local_id,
                            internal_tx.clone(),
                            net_tx,
                        )
                        .await;
                    }

                    UiCommand::UpdateNickname { nickname } => {
                        let local_id_str = local_id.to_string();
                        for (server_name, room) in rooms.iter() {
                            {
                                let mut st = room.state.lock().await;
                                st.nickname = nickname.clone();
                            }
                            if let Err(e) =
                                room.broadcast_hello(&local_id_str, &nickname).await
                            {
                                warn!(
                                    "не удалось разослать Hello для '{server_name}': {e:#}"
                                );
                            }
                        }
                        net_tx
                            .send(NetworkEvent::Status(format!(
                                "ник обновлён: {nickname}"
                            )))
                            .await
                            .ok();
                    }

                    UiCommand::SendJoinRequest {
                        target_id,
                        kind,
                        from_nick,
                    } => {
                        let request_id = new_id();
                        let from_id = local_id.to_string();
                        let packet = WirePacket::JoinRequest {
                            request_id,
                            kind,
                            from_id,
                            from_nick,
                        };
                        let gossip_clone = gossip.clone();
                        tokio::spawn(async move {
                            send_to_peer_inbox(&gossip_clone, &target_id, packet)
                                .await;
                        });
                    }

                    UiCommand::RespondToRequest {
                        target_id,
                        request_id,
                        kind,
                        accept,
                        from_nick,
                        epoch,
                    } => {
                        let from_id = local_id.to_string();
                        let packet = if accept {
                            WirePacket::JoinAccepted {
                                request_id,
                                kind,
                                from_id,
                                from_nick,
                                epoch,
                            }
                        } else {
                            WirePacket::JoinRejected {
                                request_id,
                                kind,
                                from_id,
                            }
                        };
                        let gossip_clone = gossip.clone();
                        tokio::spawn(async move {
                            send_to_peer_inbox(&gossip_clone, &target_id, packet)
                                .await;
                        });
                    }

                    UiCommand::JoinVoice { server_name } => {
                        if let Some(room) = rooms.get(&server_name) {
                            if let Some(handle) = &audio_handle {
                                handle.flags().set_in_voice(true);
                            }
                            if let Err(e) = room
                                .broadcast_voice_state(
                                    &local_id.to_string(),
                                    true,
                                )
                                .await
                            {
                                warn!(
                                    "не удалось разослать VoiceState(true): {e:#}"
                                );
                            }
                            {
                                let mut guard = active_voice_room.lock().await;
                                *guard = Some(server_name);
                            }
                            net_tx
                                .send(NetworkEvent::Status(
                                    "голосовой чат активен".into(),
                                ))
                                .await
                                .ok();
                        } else {
                            net_tx
                                .send(NetworkEvent::Status(format!(
                                    "комната '{server_name}' не активна — нельзя войти в голос"
                                )))
                                .await
                                .ok();
                        }
                    }

                    UiCommand::LeaveVoice { server_name } => {
                        if let Some(handle) = &audio_handle {
                            handle.flags().set_in_voice(false);
                        }
                        if let Some(room) = rooms.get(&server_name) {
                            if let Err(e) = room
                                .broadcast_voice_state(
                                    &local_id.to_string(),
                                    false,
                                )
                                .await
                            {
                                warn!(
                                    "не удалось разослать VoiceState(false): {e:#}"
                                );
                            }
                        }
                        {
                            let mut guard = active_voice_room.lock().await;
                            if guard.as_deref() == Some(server_name.as_str()) {
                                *guard = None;
                            }
                        }
                        close_all_media_conns(&media_conns).await;
                        net_tx
                            .send(NetworkEvent::Status(
                                "голосовой чат выключен".into(),
                            ))
                            .await
                            .ok();
                    }

                    UiCommand::Shutdown => {
                        info!("получен Shutdown");
                        if let Some(handle) = &audio_handle {
                            handle.flags().set_in_voice(false);
                        }
                        {
                            let mut guard = active_voice_room.lock().await;
                            *guard = None;
                        }
                        close_all_media_conns(&media_conns).await;

                        for (_, room) in rooms.drain() {
                            room.leave().await;
                        }
                        let _ = tokio::time::timeout(
                            Duration::from_secs(3),
                            router.shutdown(),
                        )
                        .await;
                        net_tx.send(NetworkEvent::Disconnected).await.ok();
                        break;
                    }
                }
            }

            Some(ev) = internal_rx.recv() => {
                match ev {
                    InternalEvent::Resubscribe { server_name, new_epoch } => {
                        if let Err(e) = resubscribe_room(
                            &mut rooms,
                            &gossip,
                            &server_name,
                            new_epoch,
                            internal_tx.clone(),
                            net_tx,
                        )
                        .await
                        {
                            error!(
                                "не удалось переподписаться на '{server_name}': {e:#}"
                            );
                        }
                    }
                    InternalEvent::Kicked { server_name } => {
                        {
                            let mut guard = active_voice_room.lock().await;
                            if guard.as_deref() == Some(server_name.as_str()) {
                                *guard = None;
                                if let Some(handle) = &audio_handle {
                                    handle.flags().set_in_voice(false);
                                }
                                close_all_media_conns(&media_conns).await;
                            }
                        }
                        if let Some(room) = rooms.remove(&server_name) {
                            room.leave().await;
                        }
                        net_tx
                            .send(NetworkEvent::Kicked { server_name })
                            .await
                            .ok();
                    }
                }
            }

            _ = reconnect_interval.tick() => {
                for (server_name, room) in rooms.iter() {
                    let peers_to_join: Vec<EndpointId> = {
                        let st = room.state.lock().await;
                        st.known_peers
                            .iter()
                            .filter(|p| {
                                !st.online_peers.contains(p)
                                    && !st.banned_peers.contains(p)
                            })
                            .filter_map(|p| p.parse::<EndpointId>().ok())
                            .collect()
                    };

                    if !peers_to_join.is_empty() {
                        debug!(
                            "автореконнект '{server_name}': join_peers для {} пиров",
                            peers_to_join.len()
                        );
                        if let Err(e) =
                            room.sender.join_peers(peers_to_join).await
                        {
                            warn!(
                                "join_peers для '{server_name}' завершился с ошибкой: {e:#}"
                            );
                        }
                    }
                }
            }

            Some(pcm16) = voice_rx.recv() => {
                // Кадр от cpal пришёл. Если мы в голосе какой-то комнаты —
                // рассылаем его каждому онлайн-пиру этой комнаты через
                // отдельный медиа-протокол (с кэшем соединений).
                let room_name_opt: Option<String> = {
                    let guard = active_voice_room.lock().await;
                    guard.clone()
                };

                if let Some(room_name) = room_name_opt {
                    if let Some(room) = rooms.get(&room_name) {
                        let online_peers: Vec<String> = {
                            let st = room.state.lock().await;
                            st.online_peers.clone()
                        };

                        let local_id_str = local_id.to_string();
                        for peer_id_str in online_peers {
                            if peer_id_str == local_id_str {
                                continue;
                            }
                            if let Ok(peer_endpoint_id) =
                                peer_id_str.parse::<EndpointId>()
                            {
                                let endpoint_clone = endpoint.clone();
                                let media_conns_clone = media_conns.clone();
                                let room_name_clone = room_name.clone();
                                let pcm16_clone = pcm16.clone();
                                tokio::spawn(async move {
                                    let packet = MediaPacket::VoiceFrame {
                                        room_name: room_name_clone,
                                        pcm16: pcm16_clone,
                                    };
                                    if let Err(e) = send_media_packet(
                                        &endpoint_clone,
                                        &media_conns_clone,
                                        peer_endpoint_id,
                                        &packet,
                                    )
                                    .await
                                    {
                                        debug!("send_media_packet: {e:#}");
                                    }
                                });
                            }
                        }
                    }
                }
            }
        }
    }

    Ok(())
}

async fn handle_kick_peer(
    rooms: &mut HashMap<String, ActiveRoom>,
    gossip: &Gossip,
    server_name: &str,
    target_id: &str,
    local_id: &EndpointId,
    internal_tx: mpsc::Sender<InternalEvent>,
    net_tx: &NetworkEventTx,
) {
    let new_epoch;
    let sys_msg;

    {
        let Some(room) = rooms.get(server_name) else {
            net_tx
                .send(NetworkEvent::Status(format!(
                    "комната '{server_name}' не активна — кик невозможен"
                )))
                .await
                .ok();
            return;
        };

        let (current_epoch, owner_id, target_name) = {
            let st = room.state.lock().await;
            let target_name = st
                .peer_names
                .get(target_id)
                .cloned()
                .unwrap_or_else(|| short_id_string(target_id));
            (st.epoch, st.owner_id.clone(), target_name)
        };

        if owner_id != local_id.to_string() {
            net_tx
                .send(NetworkEvent::Status(
                    "только владелец сервера может кикать участников".into(),
                ))
                .await
                .ok();
            return;
        }

        new_epoch = current_epoch + 1;

        if let Err(e) =
            room.broadcast_kick(target_id, new_epoch, &owner_id).await
        {
            warn!("не удалось разослать KickPeer: {e:#}");
            let _ = net_tx
                .send(NetworkEvent::Error {
                    server_name: Some(server_name.to_string()),
                    message: format!("не удалось разослать KickPeer: {e:#}"),
                })
                .await;
            return;
        }

        sys_msg = ChatMessage::system(format!(
            "{} был выгнан с сервера",
            target_name
        ));

        {
            let mut st = room.state.lock().await;
            st.add_banned(target_id);
            st.epoch = new_epoch;
            st.history.push(sys_msg.clone());
        }
    }

    let _ = net_tx
        .send(NetworkEvent::MessageReceived {
            server_name: server_name.to_string(),
            message: sys_msg,
        })
        .await;

    if let Err(e) = resubscribe_room(
        rooms,
        gossip,
        server_name,
        new_epoch,
        internal_tx,
        net_tx,
    )
    .await
    {
        error!("не удалось переподписаться после кика: {e:#}");
    } else {
        net_tx
            .send(NetworkEvent::EpochUpdated {
                server_name: server_name.to_string(),
                epoch: new_epoch,
            })
            .await
            .ok();
    }
}

async fn resubscribe_room(
    rooms: &mut HashMap<String, ActiveRoom>,
    gossip: &Gossip,
    server_name: &str,
    new_epoch: u64,
    internal_tx: mpsc::Sender<InternalEvent>,
    net_tx: &NetworkEventTx,
) -> Result<()> {
    let old_room = rooms.remove(server_name).ok_or_else(|| {
        anyhow::anyhow!("комната '{server_name}' не найдена для переподписки")
    })?;

    let local_id = old_room.local_id;

    let (owner_id, banned_peers, history, bootstrap, nickname) = {
        let st = old_room.state.lock().await;
        let bootstrap: Vec<EndpointId> = st
            .known_peers
            .iter()
            .filter(|p| !st.banned_peers.contains(p))
            .filter_map(|p| p.parse::<EndpointId>().ok())
            .collect();
        (
            st.owner_id.clone(),
            st.banned_peers.clone(),
            st.history.clone(),
            bootstrap,
            st.nickname.clone(),
        )
    };

    old_room.leave().await;

    let topic_bytes = topic_id_from_server_name(server_name, new_epoch);
    let topic_id = TopicId::from_bytes(topic_bytes);

    let topic = gossip
        .subscribe(topic_id, bootstrap.clone())
        .await
        .context("Gossip::subscribe (resubscribe)")?;

    let (sender, receiver) = topic.split();

    if !bootstrap.is_empty() {
        if let Err(e) = sender.join_peers(bootstrap).await {
            warn!("join_peers при переподписке: {e:#}");
        }
    }

    let hello = WirePacket::Hello {
        sender_id: local_id.to_string(),
        nickname: nickname.clone(),
    };
    if let Ok(bytes) = serde_json::to_vec(&hello) {
        let _ = sender.broadcast(bytes.into()).await;
    }

    let state = Arc::new(Mutex::new(RoomState::new(
        owner_id,
        new_epoch,
        banned_peers,
        history,
        nickname,
    )));

    let recv_task = tokio::spawn(receive_loop(
        receiver,
        sender.clone(),
        state.clone(),
        net_tx.clone(),
        internal_tx,
        server_name.to_string(),
        local_id,
    ));

    let new_room = ActiveRoom {
        sender,
        recv_task,
        state,
        server_name: server_name.to_string(),
        topic_id,
        local_id,
    };

    rooms.insert(server_name.to_string(), new_room);
    Ok(())
}

async fn create_room(
    gossip: &Gossip,
    server_name: &str,
    nickname: &str,
    owner_id: &str,
    epoch: u64,
    banned_peers: Vec<String>,
    history: Vec<ChatMessage>,
    local_id: EndpointId,
    internal_tx: mpsc::Sender<InternalEvent>,
    net_tx: &NetworkEventTx,
) -> Result<ActiveRoom> {
    let topic_bytes = topic_id_from_server_name(server_name, epoch);
    let topic_id = TopicId::from_bytes(topic_bytes);

    let topic = gossip
        .subscribe(topic_id, Vec::new())
        .await
        .context("Gossip::subscribe (create_room)")?;

    let (sender, receiver) = topic.split();

    let hello = WirePacket::Hello {
        sender_id: local_id.to_string(),
        nickname: nickname.to_string(),
    };
    if let Ok(bytes) = serde_json::to_vec(&hello) {
        let _ = sender.broadcast(bytes.into()).await;
    }

    let state = Arc::new(Mutex::new(RoomState::new(
        owner_id.to_string(),
        epoch,
        banned_peers,
        history,
        nickname.to_string(),
    )));

    let recv_task = tokio::spawn(receive_loop(
        receiver,
        sender.clone(),
        state.clone(),
        net_tx.clone(),
        internal_tx,
        server_name.to_string(),
        local_id,
    ));

    Ok(ActiveRoom {
        sender,
        recv_task,
        state,
        server_name: server_name.to_string(),
        topic_id,
        local_id,
    })
}

async fn join_room(
    gossip: &Gossip,
    server_name: &str,
    short_codes: &[String],
    nickname: &str,
    owner_id: &str,
    epoch: u64,
    banned_peers: Vec<String>,
    history: Vec<ChatMessage>,
    local_id: EndpointId,
    internal_tx: mpsc::Sender<InternalEvent>,
    net_tx: &NetworkEventTx,
) -> Result<ActiveRoom> {
    let topic_bytes = topic_id_from_server_name(server_name, epoch);
    let topic_id = TopicId::from_bytes(topic_bytes);

    let bootstrap: Vec<EndpointId> = short_codes
        .iter()
        .filter_map(|s| {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                return None;
            }
            match trimmed.parse::<EndpointId>() {
                Ok(id) => Some(id),
                Err(e) => {
                    warn!(
                        "не удалось распарсить EndpointId '{}': {e}",
                        trimmed
                    );
                    None
                }
            }
        })
        .filter(|id| *id != local_id)
        .collect();

    let topic = gossip
        .subscribe(topic_id, bootstrap.clone())
        .await
        .context("Gossip::subscribe (join_room)")?;

    let (sender, receiver) = topic.split();

    if !bootstrap.is_empty() {
        if let Err(e) = sender.join_peers(bootstrap).await {
            warn!("join_peers при входе: {e:#}");
        }
    }

    let hello = WirePacket::Hello {
        sender_id: local_id.to_string(),
        nickname: nickname.to_string(),
    };
    if let Ok(bytes) = serde_json::to_vec(&hello) {
        let _ = sender.broadcast(bytes.into()).await;
    }

    let state = Arc::new(Mutex::new(RoomState::new(
        owner_id.to_string(),
        epoch,
        banned_peers,
        history,
        nickname.to_string(),
    )));

    let recv_task = tokio::spawn(receive_loop(
        receiver,
        sender.clone(),
        state.clone(),
        net_tx.clone(),
        internal_tx,
        server_name.to_string(),
        local_id,
    ));

    Ok(ActiveRoom {
        sender,
        recv_task,
        state,
        server_name: server_name.to_string(),
        topic_id,
        local_id,
    })
}

async fn receive_loop(
    mut receiver: GossipReceiver,
    sender: GossipSender,
    state: Arc<Mutex<RoomState>>,
    net_tx: NetworkEventTx,
    internal_tx: mpsc::Sender<InternalEvent>,
    server_name: String,
    local_id: EndpointId,
) {
    info!("receive_loop запущен для '{server_name}'");
    let local_id_str = local_id.to_string();

    while let Some(event_res) = receiver.next().await {
        match event_res {
            Ok(Event::Received(msg)) => {
                match serde_json::from_slice::<WirePacket>(&msg.content) {
                    Ok(WirePacket::Chat(chat)) => {
                        let is_banned = {
                            let st = state.lock().await;
                            st.is_banned(&chat.sender_id)
                        };
                        if is_banned {
                            debug!(
                                "проигнорировано сообщение от забаненного {}",
                                chat.sender_id
                            );
                            continue;
                        }

                        let is_new = {
                            let mut st = state.lock().await;
                            if st.history.iter().any(|m| m.id == chat.id) {
                                false
                            } else {
                                st.history.push(chat.clone());
                                true
                            }
                        };

                        if is_new {
                            if net_tx
                                .send(NetworkEvent::MessageReceived {
                                    server_name: server_name.clone(),
                                    message: chat,
                                })
                                .await
                                .is_err()
                            {
                                break;
                            }
                        } else {
                            debug!("пропущен дубликат ChatMessage по id");
                        }
                    }

                    Ok(WirePacket::SyncRequest { since_ms }) => {
                        let msgs: Vec<ChatMessage> = {
                            let st = state.lock().await;
                            st.history
                                .iter()
                                .filter(|m| m.timestamp_ms > since_ms)
                                .cloned()
                                .collect()
                        };
                        if !msgs.is_empty() {
                            let packet = WirePacket::SyncResponse(msgs);
                            if let Ok(bytes) = serde_json::to_vec(&packet) {
                                let _ = sender.broadcast(bytes.into()).await;
                            }
                        }
                    }

                    Ok(WirePacket::SyncResponse(msgs)) => {
                        let mut new_msgs: Vec<ChatMessage> = Vec::new();
                        {
                            let mut st = state.lock().await;
                            for chat in msgs {
                                if st.is_banned(&chat.sender_id) {
                                    continue;
                                }
                                if !st.history.iter().any(|m| m.id == chat.id) {
                                    st.history.push(chat.clone());
                                    new_msgs.push(chat);
                                }
                            }
                        }
                        for chat in new_msgs {
                            if net_tx
                                .send(NetworkEvent::MessageReceived {
                                    server_name: server_name.clone(),
                                    message: chat,
                                })
                                .await
                                .is_err()
                            {
                                return;
                            }
                        }
                    }

                    Ok(WirePacket::Hello {
                        sender_id,
                        nickname,
                    }) => {
                        if sender_id == local_id_str {
                            continue;
                        }
                        let is_banned = {
                            let st = state.lock().await;
                            st.is_banned(&sender_id)
                        };
                        if is_banned {
                            debug!(
                                "проигнорирован Hello от забаненного {}",
                                sender_id
                            );
                            continue;
                        }

                        let (is_first_meet, should_reply, is_host, our_nick) = {
                            let mut st = state.lock().await;
                            let first =
                                !st.peer_names.contains_key(&sender_id);
                            st.peer_names
                                .insert(sender_id.clone(), nickname.clone());
                            let should =
                                !st.hello_sent_to.contains(&sender_id);
                            if should {
                                st.hello_sent_to.insert(sender_id.clone());
                            }
                            let is_host = st.owner_id == sender_id;
                            let our_nick = st.nickname.clone();
                            (first, should, is_host, our_nick)
                        };

                        if is_first_meet {
                            let sys = ChatMessage::system(format!(
                                "{} подключился к серверу",
                                nickname
                            ));
                            let is_new = {
                                let mut st = state.lock().await;
                                if !st.history.iter().any(|m| m.id == sys.id) {
                                    st.history.push(sys.clone());
                                    true
                                } else {
                                    false
                                }
                            };
                            if is_new {
                                if net_tx
                                    .send(NetworkEvent::MessageReceived {
                                        server_name: server_name.clone(),
                                        message: sys,
                                    })
                                    .await
                                    .is_err()
                                {
                                    return;
                                }
                            }
                        }

                        let peer = PeerInfo::new(
                            sender_id.clone(),
                            nickname.clone(),
                            is_host,
                        );
                        if net_tx
                            .send(NetworkEvent::PeerUpdated {
                                server_name: server_name.clone(),
                                peer,
                            })
                            .await
                            .is_err()
                        {
                            return;
                        }

                        if should_reply {
                            let hello = WirePacket::Hello {
                                sender_id: local_id_str.clone(),
                                nickname: our_nick,
                            };
                            if let Ok(bytes) = serde_json::to_vec(&hello) {
                                let _ = sender.broadcast(bytes.into()).await;
                            }
                        }
                    }

                    Ok(WirePacket::KickPeer {
                        target_id,
                        new_epoch,
                        owner_id,
                    }) => {
                        let is_owner = {
                            let st = state.lock().await;
                            st.owner_id == owner_id
                        };
                        if !is_owner {
                            warn!(
                                "KickPeer от не-владельца {owner_id} — игнорируем"
                            );
                            continue;
                        }

                        if target_id == local_id_str {
                            info!("нас кикнули из '{server_name}'");
                            let _ = internal_tx
                                .send(InternalEvent::Kicked {
                                    server_name: server_name.clone(),
                                })
                                .await;
                            return;
                        }

                        let target_name = {
                            let st = state.lock().await;
                            st.peer_names
                                .get(&target_id)
                                .cloned()
                                .unwrap_or_else(|| {
                                    short_id_string(&target_id)
                                })
                        };

                        let sys_msg = ChatMessage::system(format!(
                            "{} был выгнан с сервера",
                            target_name
                        ));

                        {
                            let mut st = state.lock().await;
                            st.add_banned(&target_id);
                            st.epoch = new_epoch;
                            st.history.push(sys_msg.clone());
                        }

                        let _ = net_tx
                            .send(NetworkEvent::MessageReceived {
                                server_name: server_name.clone(),
                                message: sys_msg,
                            })
                            .await;

                        let _ = internal_tx
                            .send(InternalEvent::Resubscribe {
                                server_name: server_name.clone(),
                                new_epoch,
                            })
                            .await;

                        let _ = net_tx
                            .send(NetworkEvent::EpochUpdated {
                                server_name: server_name.clone(),
                                epoch: new_epoch,
                            })
                            .await;
                    }

                    Ok(WirePacket::VoiceState {
                        sender_id,
                        in_voice,
                    }) => {
                        if sender_id == local_id_str {
                            continue;
                        }
                        let is_banned = {
                            let st = state.lock().await;
                            st.is_banned(&sender_id)
                        };
                        if is_banned {
                            debug!(
                                "проигнорирован VoiceState от забаненного {sender_id}"
                            );
                            continue;
                        }

                        if net_tx
                            .send(NetworkEvent::PeerVoiceState {
                                server_name: server_name.clone(),
                                peer_id: sender_id,
                                in_voice,
                            })
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }

                    Ok(_) => {
                        debug!(
                            "receive_loop('{server_name}'): проигнорирован не-комнатный WirePacket"
                        );
                    }

                    Err(e) => {
                        warn!("не удалось десериализовать WirePacket: {e:#}");
                    }
                }
            }

            Ok(Event::NeighborUp(peer_id)) => {
                let pid = peer_id.to_string();
                if pid == local_id_str {
                    continue;
                }

                let (is_banned, is_host) = {
                    let st = state.lock().await;
                    (st.is_banned(&pid), st.owner_id == pid)
                };
                if is_banned {
                    debug!("проигнорирован NeighborUp от забаненного {pid}");
                    continue;
                }

                {
                    let mut st = state.lock().await;
                    st.add_known(&pid);
                    st.add_online(&pid);
                }

                let peer = PeerInfo::new(pid.clone(), pid.clone(), is_host);
                if net_tx
                    .send(NetworkEvent::PeerJoined {
                        server_name: server_name.clone(),
                        peer,
                    })
                    .await
                    .is_err()
                {
                    break;
                }

                let (should_send_hello, our_nick) = {
                    let mut st = state.lock().await;
                    let should = !st.hello_sent_to.contains(&pid);
                    if should {
                        st.hello_sent_to.insert(pid.clone());
                    }
                    (should, st.nickname.clone())
                };
                if should_send_hello {
                    let hello = WirePacket::Hello {
                        sender_id: local_id_str.clone(),
                        nickname: our_nick,
                    };
                    if let Ok(bytes) = serde_json::to_vec(&hello) {
                        let _ = sender.broadcast(bytes.into()).await;
                    }
                }

                let since_ms = {
                    let st = state.lock().await;
                    st.history
                        .iter()
                        .map(|m| m.timestamp_ms)
                        .max()
                        .unwrap_or(0)
                };
                let packet = WirePacket::SyncRequest { since_ms };
                if let Ok(bytes) = serde_json::to_vec(&packet) {
                    let _ = sender.broadcast(bytes.into()).await;
                }
            }

            Ok(Event::NeighborDown(peer_id)) => {
                let pid = peer_id.to_string();
                let name = {
                    let mut st = state.lock().await;
                    st.remove_online(&pid);
                    let n = st
                        .peer_names
                        .remove(&pid)
                        .unwrap_or_else(|| short_id_string(&pid));
                    st.hello_sent_to.remove(&pid);
                    n
                };

                let sys_msg =
                    ChatMessage::system(format!("{} покинул сервер", name));
                {
                    let mut st = state.lock().await;
                    st.history.push(sys_msg.clone());
                }

                if net_tx
                    .send(NetworkEvent::MessageReceived {
                        server_name: server_name.clone(),
                        message: sys_msg,
                    })
                    .await
                    .is_err()
                {
                    break;
                }

                if net_tx
                    .send(NetworkEvent::PeerLeft {
                        server_name: server_name.clone(),
                        peer_id: pid,
                    })
                    .await
                    .is_err()
                {
                    break;
                }
            }

            Ok(Event::Lagged) => {
                warn!("gossip receiver отстал для '{server_name}'");
                let _ = net_tx
                    .send(NetworkEvent::Status(format!(
                        "сетевой слой отстал для '{server_name}'"
                    )))
                    .await;
            }

            Ok(_) => {
                // Event помечен #[non_exhaustive].
            }

            Err(e) => {
                error!(
                    "ошибка GossipReceiver для '{server_name}': {e:#}"
                );
                let _ = net_tx
                    .send(NetworkEvent::Error {
                        server_name: Some(server_name.clone()),
                        message: format!("ошибка приёма gossip: {e:#}"),
                    })
                    .await;
                break;
            }
        }
    }

    info!("receive_loop завершён для '{server_name}'");
}
    
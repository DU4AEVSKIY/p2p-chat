use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use futures_lite::StreamExt;
use iroh::endpoint::{presets, Connection};
use iroh::protocol::{AcceptError, ProtocolHandler, Router};
use iroh::{Endpoint, EndpointId, SecretKey};
use iroh_gossip::api::{Event, GossipReceiver, GossipSender};
use iroh_gossip::net::Gossip;
use iroh_gossip::proto::TopicId;
use iroh_gossip::ALPN;
use iroh_mdns_address_lookup::MdnsAddressLookup;
use tokio::sync::{mpsc, Mutex};
use tokio::task::JoinHandle;
use tracing::{debug, error, info, trace, warn};

use crate::audio::AudioHandle;
use crate::channels::{NetworkEvent, NetworkEventTx, UiCommand, UiCommandRx};
use crate::crypto::{
    derive_dm_shared_secret, double_decrypt, double_encrypt, sign_packet, verify_packet,
    RoomCryptoKeys,
};
use crate::models::{
    new_id, now_ms, topic_id_from_server_name, ChatMessage, InnerMediaPayload,
    InnerWirePayload, MediaPacket, PeerInfo, PendingRequest, RequestKind, WirePacket,
};

pub const MEDIA_ALPN: &[u8] = b"p2p-messenger/media/1";

const B3_DM_INNER: &str = "p2p-chat/dm/inner";
const B3_DM_OUTER: &str = "p2p-chat/dm/outer";

fn inbox_topic_id(peer_id: &str) -> [u8; 32] {
    let input = format!("p2p-messenger/inbox/v1/{}", peer_id.trim());
    *blake3::hash(input.as_bytes()).as_bytes()
}

#[derive(Debug)]
enum InternalEvent {
    Resubscribe {
        server_name: String,
        new_epoch: u64,
    },
    Kicked {
        server_name: String,
    },
}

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
    crypto: RoomCrypto,
    msg_counter: u32,
}

#[derive(Debug, Clone)]
enum RoomCrypto {
    Server(RoomCryptoKeys),
    Dm { inner: [u8; 32], outer: [u8; 32] },
    None,
}

impl RoomCrypto {
    fn inner(&self) -> Option<&[u8; 32]> {
        match self {
            RoomCrypto::Server(k) => Some(k.inner_key()),
            RoomCrypto::Dm { inner, .. } => Some(inner),
            RoomCrypto::None => None,
        }
    }

    fn outer(&self) -> Option<&[u8; 32]> {
        match self {
            RoomCrypto::Server(k) => Some(k.outer_key()),
            RoomCrypto::Dm { outer, .. } => Some(outer),
            RoomCrypto::None => None,
        }
    }
}

impl RoomState {
    fn new(
        owner_id: String,
        epoch: u64,
        banned_peers: Vec<String>,
        history: Vec<ChatMessage>,
        nickname: String,
        crypto: RoomCrypto,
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
            crypto,
            msg_counter: 0,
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
    secret_key: [u8; 32],
    is_dm: bool,
}

impl ActiveRoom {
    async fn seal_wire_payload(&self, payload: InnerWirePayload) -> Result<Vec<u8>> {
        let (inner, outer, epoch, msg_n) = {
            let mut st = self.state.lock().await;
            let inner = *st
                .crypto
                .inner()
                .ok_or_else(|| anyhow!("room crypto не инициализирован (inner)"))?;
            let outer = *st
                .crypto
                .outer()
                .ok_or_else(|| anyhow!("room crypto не инициализирован (outer)"))?;
            let n = st.msg_counter;
            st.msg_counter = st.msg_counter.wrapping_add(1);
            (inner, outer, st.epoch, n)
        };

        let plain = serde_json::to_vec(&payload).context("сериализация InnerWirePayload")?;
        let ciphertext =
            double_encrypt(&plain, &inner, &outer).context("double_encrypt (wire)")?;

        let local_str = self.local_id.to_string();
        let mut signed_data =
            Vec::with_capacity(local_str.len() + 8 + 4 + ciphertext.len());
        signed_data.extend_from_slice(local_str.as_bytes());
        signed_data.extend_from_slice(&epoch.to_le_bytes());
        signed_data.extend_from_slice(&msg_n.to_le_bytes());
        signed_data.extend_from_slice(&ciphertext);

        let signature = sign_packet(&self.secret_key, &signed_data);

        let envelope = WirePacket::EncryptedEnvelope {
            sender_id: local_str,
            epoch,
            ephemeral_pub: None,
            msg_n,
            ciphertext,
            signature,
        };
        serde_json::to_vec(&envelope).context("сериализация WirePacket::EncryptedEnvelope")
    }

    async fn broadcast_chat(&self, msg: &ChatMessage) -> Result<()> {
        {
            let mut st = self.state.lock().await;
            if !st.history.iter().any(|m| m.id == msg.id) {
                st.history.push(msg.clone());
            }
        }
        let payload = InnerWirePayload::Chat {
            message: msg.clone(),
        };
        let bytes = self.seal_wire_payload(payload).await?;
        self.sender
            .broadcast(bytes.into())
            .await
            .context("GossipSender::broadcast (chat)")?;
        Ok(())
    }

    async fn broadcast_kick(&self, target_id: &str, owner_id: &str) -> Result<()> {
        let payload = InnerWirePayload::Kick {
            target_id: target_id.to_string(),
            reason: Some(format!("kicked by {owner_id}")),
        };
        let bytes = self.seal_wire_payload(payload).await?;
        self.sender
            .broadcast(bytes.into())
            .await
            .context("GossipSender::broadcast (kick)")?;
        Ok(())
    }

    async fn broadcast_hello(&self, nickname: &str, is_host: bool) -> Result<()> {
        let payload = InnerWirePayload::Hello {
            name: nickname.to_string(),
            is_host,
        };
        let bytes = self.seal_wire_payload(payload).await?;
        self.sender
            .broadcast(bytes.into())
            .await
            .context("GossipSender::broadcast (hello)")?;
        Ok(())
    }

    async fn broadcast_voice_state(&self, local_id: &str, in_voice: bool) -> Result<()> {
        let payload = InnerWirePayload::VoiceState {
            peer_id: local_id.to_string(),
            in_voice,
        };
        let bytes = self.seal_wire_payload(payload).await?;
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

#[derive(Debug)]
struct MediaProtocol {
    audio_handle: Option<AudioHandle>,
    active_voice_room: Arc<Mutex<Option<String>>>,
    room_keys: Arc<Mutex<HashMap<String, RoomCrypto>>>,
}

impl ProtocolHandler for MediaProtocol {
    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
        loop {
            match connection.read_datagram().await {
                Ok(bytes) => match serde_json::from_slice::<MediaPacket>(&bytes) {
                    Ok(MediaPacket::EncryptedMedia {
                        room_name,
                        sender_id,
                        ciphertext,
                        signature,
                    }) => {
                        let mut signed_data = Vec::new();
                        signed_data.extend_from_slice(room_name.as_bytes());
                        signed_data.extend_from_slice(sender_id.as_bytes());
                        signed_data.extend_from_slice(&ciphertext);

                        let sender_id_parsed = match sender_id.parse::<EndpointId>() {
                            Ok(id) => id,
                            Err(e) => {
                                warn!("media: некорректный sender_id '{sender_id}': {e}");
                                continue;
                            }
                        };

                        if !verify_packet(&sender_id_parsed, &signed_data, &signature) {
                            warn!("media: неверная подпись от {sender_id} — отбрасываем");
                            continue;
                        }

                        let (inner, outer) = {
                            let keys = self.room_keys.lock().await;
                            match keys.get(&room_name) {
                                Some(RoomCrypto::Server(k)) => (*k.inner_key(), *k.outer_key()),
                                Some(RoomCrypto::Dm { inner, outer }) => (*inner, *outer),
                                _ => {
                                    debug!("media: нет ключей для '{room_name}' — отбрасываем");
                                    continue;
                                }
                            }
                        };

                        let plain = match double_decrypt(&ciphertext, &inner, &outer) {
                            Ok(p) => p,
                            Err(e) => {
                                warn!("media: double_decrypt ('{room_name}') ошибка: {e:#}");
                                continue;
                            }
                        };

                        let payload: InnerMediaPayload = match serde_json::from_slice(&plain) {
                            Ok(p) => p,
                            Err(e) => {
                                warn!("media: десериализация InnerMediaPayload: {e:#}");
                                continue;
                            }
                        };

                        match payload {
                            InnerMediaPayload::VoiceFrame {
                                room_name: rn,
                                pcm16,
                            } => {
                                let is_active = {
                                    let guard = self.active_voice_room.lock().await;
                                    guard.as_deref() == Some(rn.as_str())
                                };
                                if !is_active {
                                    continue;
                                }
                                if let Some(handle) = &self.audio_handle {
                                    handle.play_pcm16(&pcm16);
                                }
                            }
                            InnerMediaPayload::ScreenFrame { .. } => {}
                        }
                    }
                    Err(e) => {
                        warn!("media: ошибка разбора MediaPacket: {e:#}");
                    }
                },
                Err(e) => {
                    debug!("media: соединение закрыто: {e}");
                    break;
                }
            }
        }
        Ok(())
    }
}

#[allow(clippy::too_many_arguments)]
async fn send_media_packet(
    endpoint: &Endpoint,
    media_conns: &Arc<Mutex<HashMap<EndpointId, Connection>>>,
    peer_id: EndpointId,
    room_name: &str,
    payload: InnerMediaPayload,
    local_id: EndpointId,
    inner_key: &[u8; 32],
    outer_key: &[u8; 32],
    secret_key: &[u8; 32],
) -> Result<()> {
    let plain = serde_json::to_vec(&payload).context("сериализация InnerMediaPayload")?;
    let ciphertext =
        double_encrypt(&plain, inner_key, outer_key).context("double_encrypt (media)")?;

    let local_str = local_id.to_string();
    let mut signed_data = Vec::new();
    signed_data.extend_from_slice(room_name.as_bytes());
    signed_data.extend_from_slice(local_str.as_bytes());
    signed_data.extend_from_slice(&ciphertext);
    let signature = sign_packet(secret_key, &signed_data);

    let packet = MediaPacket::EncryptedMedia {
        room_name: room_name.to_string(),
        sender_id: local_str,
        ciphertext,
        signature,
    };

    let existing = {
        let guard = media_conns.lock().await;
        guard.get(&peer_id).cloned()
    };
    let conn = match existing {
        Some(c) if c.close_reason().is_none() => c,
        _ => {
            let new_conn = endpoint
                .connect(peer_id, MEDIA_ALPN)
                .await
                .with_context(|| format!("connect media к {peer_id}"))?;
            let mut guard = media_conns.lock().await;
            guard.insert(peer_id, new_conn.clone());
            new_conn
        }
    };

    let bytes = serde_json::to_vec(&packet).context("сериализация MediaPacket")?;
    if let Err(e) = conn.send_datagram(bytes.into()) {
        warn!("send_datagram (media) к {peer_id}: {e}");
        let mut guard = media_conns.lock().await;
        guard.remove(&peer_id);
        return Err(anyhow!("send_datagram: {e}"));
    }
    Ok(())
}

async fn close_all_media_conns(media_conns: &Arc<Mutex<HashMap<EndpointId, Connection>>>) {
    let mut guard = media_conns.lock().await;
    for (_peer, conn) in guard.drain() {
        conn.close(0u32.into(), b"bye");
    }
}

async fn send_to_peer_inbox(gossip: &Gossip, target_id: &str, packet: WirePacket) {
    let target = match target_id.trim().parse::<EndpointId>() {
        Ok(id) => id,
        Err(e) => {
            warn!("send_to_peer_inbox: не удалось распарсить '{target_id}': {e}");
            return;
        }
    };

    let topic_bytes = inbox_topic_id(target_id);
    let topic_id = TopicId::from_bytes(topic_bytes);

    let topic = match gossip.subscribe(topic_id, vec![target]).await {
        Ok(t) => t,
        Err(e) => {
            warn!("send_to_peer_inbox: subscribe inbox '{target_id}': {e:#}");
            return;
        }
    };

    let (sender, _receiver) = topic.split();
    let _ = sender.join_peers(vec![target]).await;
    tokio::time::sleep(Duration::from_millis(800)).await;

    if let Ok(bytes) = serde_json::to_vec(&packet) {
        let _ = sender.broadcast(bytes.into()).await;
    }

    tokio::time::sleep(Duration::from_millis(500)).await;
    drop(sender);
}

async fn inbox_loop(gossip: &Gossip, local_id: EndpointId, net_tx: NetworkEventTx) {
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
            Ok(Event::Received(msg)) => match serde_json::from_slice::<WirePacket>(&msg.content) {
                Ok(WirePacket::JoinRequest {
                    request_id,
                    kind,
                    from_id,
                    from_nick,
                    signature,
                }) => {
                    let Ok(from_parsed) = from_id.parse::<EndpointId>() else {
                        continue;
                    };
                    let mut signed = Vec::new();
                    signed.extend_from_slice(request_id.as_bytes());
                    signed.extend_from_slice(from_id.as_bytes());
                    signed.extend_from_slice(from_nick.as_bytes());
                    if let Ok(kind_bytes) = serde_json::to_vec(&kind) {
                        signed.extend_from_slice(&kind_bytes);
                    }
                    if !verify_packet(&from_parsed, &signed, &signature) {
                        warn!("inbox_loop: неверная подпись JoinRequest от {from_id}");
                        continue;
                    }

                    let req = PendingRequest {
                        id: request_id,
                        kind,
                        from_id,
                        from_nick,
                        received_at_ms: now_ms(),
                    };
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
                    encrypted_room_keys,
                    signature,
                    ..
                }) => {
                    let Ok(from_parsed) = from_id.parse::<EndpointId>() else {
                        continue;
                    };
                    let mut signed = Vec::new();
                    signed.extend_from_slice(from_id.as_bytes());
                    signed.extend_from_slice(from_nick.as_bytes());
                    signed.extend_from_slice(&epoch.to_le_bytes());
                    if let Ok(kind_bytes) = serde_json::to_vec(&kind) {
                        signed.extend_from_slice(&kind_bytes);
                    }
                    if let Some(ref er) = encrypted_room_keys {
                        signed.extend_from_slice(er);
                    }
                    if !verify_packet(&from_parsed, &signed, &signature) {
                        warn!("inbox_loop: неверная подпись JoinAccepted от {from_id}");
                        continue;
                    }

                    if net_tx
                        .send(NetworkEvent::JoinRequestAccepted {
                            kind,
                            from_id,
                            from_nick,
                            epoch,
                            encrypted_room_keys,
                        })
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
                Ok(WirePacket::JoinRejected {
                    kind,
                    from_id,
                    signature,
                    ..
                }) => {
                    let Ok(from_parsed) = from_id.parse::<EndpointId>() else {
                        continue;
                    };
                    let mut signed = Vec::new();
                    signed.extend_from_slice(from_id.as_bytes());
                    if let Ok(kind_bytes) = serde_json::to_vec(&kind) {
                        signed.extend_from_slice(&kind_bytes);
                    }
                    if !verify_packet(&from_parsed, &signed, &signature) {
                        warn!("inbox_loop: неверная подпись JoinRejected от {from_id}");
                        continue;
                    }

                    if net_tx
                        .send(NetworkEvent::JoinRequestRejected { kind, from_id })
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
                _ => {}
            },
            Ok(Event::Lagged) => warn!("inbox_loop: receiver отстал"),
            Ok(_) => {}
            Err(e) => {
                error!("inbox_loop: ошибка GossipReceiver: {e:#}");
                break;
            }
        }
    }
}

pub async fn run_network(
    secret_key: [u8; 32],
    mut ui_rx: UiCommandRx,
    net_tx: NetworkEventTx,
    audio_handle: Option<AudioHandle>,
    voice_rx: mpsc::Receiver<Vec<u8>>,
) {
    if let Err(e) =
        run_network_inner(secret_key, &mut ui_rx, &net_tx, audio_handle, voice_rx).await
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

    let local_id = endpoint.id();
    info!("локальный EndpointId: {local_id}");

    let _ = tokio::time::timeout(Duration::from_secs(15), endpoint.online()).await;

    let gossip = Gossip::builder().spawn(endpoint.clone());

    let active_voice_room: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let media_conns: Arc<Mutex<HashMap<EndpointId, Connection>>> =
        Arc::new(Mutex::new(HashMap::new()));
    let room_keys: Arc<Mutex<HashMap<String, RoomCrypto>>> =
        Arc::new(Mutex::new(HashMap::new()));

    let media_protocol = MediaProtocol {
        audio_handle: audio_handle.clone(),
        active_voice_room: active_voice_room.clone(),
        room_keys: room_keys.clone(),
    };

    let _router = Router::builder(endpoint.clone())
        .accept(ALPN, gossip.clone())
        .accept(MEDIA_ALPN, media_protocol)
        .spawn();

    net_tx
        .send(NetworkEvent::Connected {
            short_code: local_id.to_string(),
        })
        .await
        .ok();

    let inbox_gossip = gossip.clone();
    let inbox_net_tx = net_tx.clone();
    tokio::spawn(async move {
        inbox_loop(&inbox_gossip, local_id, inbox_net_tx).await;
    });

    let (internal_tx, mut internal_rx) = mpsc::channel::<InternalEvent>(32);
    let mut rooms: HashMap<String, ActiveRoom> = HashMap::new();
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
                        room_keys: keys_opt,
                    } => {
                        if let Some(room) = rooms.remove(&server_name) {
                            room.leave().await;
                        }
                        match create_room(
                            &gossip,
                            &room_keys,
                            &server_name,
                            &nickname,
                            &owner_id,
                            epoch,
                            banned_peers,
                            history,
                            keys_opt,
                            local_id,
                            secret_key,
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
                                error!("не удалось создать комнату '{server_name}': {e:#}");
                                let _ = net_tx
                                    .send(NetworkEvent::Error {
                                        server_name: Some(server_name),
                                        message: format!("не удалось создать комнату: {e:#}"),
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
                        room_keys: keys_opt,
                    } => {
                        if let Some(room) = rooms.remove(&server_name) {
                            room.leave().await;
                        }
                        match join_room(
                            &gossip,
                            &room_keys,
                            &server_name,
                            &short_codes,
                            &nickname,
                            &owner_id,
                            epoch,
                            banned_peers,
                            history,
                            keys_opt,
                            local_id,
                            secret_key,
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
                                error!("не удалось войти в комнату '{server_name}': {e:#}");
                                let _ = net_tx
                                    .send(NetworkEvent::Error {
                                        server_name: Some(server_name),
                                        message: format!("не удалось войти в комнату: {e:#}"),
                                    })
                                    .await;
                            }
                        }
                    }

                    UiCommand::LeaveRoom { server_name } => {
                        {
                            let mut guard = active_voice_room.lock().await;
                            if guard.as_deref() == Some(server_name.as_str()) {
                                *guard = None;
                                if let Some(room) = rooms.get(&server_name) {
                                    let _ = room
                                        .broadcast_voice_state(&local_id.to_string(), false)
                                        .await;
                                }
                                close_all_media_conns(&media_conns).await;
                            }
                        }
                        if let Some(room) = rooms.remove(&server_name) {
                            room.leave().await;
                        }
                        {
                            let mut map = room_keys.lock().await;
                            map.remove(&server_name);
                        }
                        net_tx
                            .send(NetworkEvent::RoomLeft { server_name })
                            .await
                            .ok();
                    }

                    UiCommand::SendMessage { server_name, message } => {
                        if let Some(room) = rooms.get(&server_name) {
                            if let Err(e) = room.broadcast_chat(&message).await {
                                warn!("ошибка отправки в '{server_name}': {e:#}");
                                let _ = net_tx
                                    .send(NetworkEvent::Error {
                                        server_name: Some(server_name),
                                        message: format!("ошибка отправки: {e:#}"),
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

                    UiCommand::KickPeer {
                        server_name,
                        target_id,
                    } => {
                        handle_kick_peer(
                            &mut rooms,
                            &gossip,
                            &room_keys,
                            &server_name,
                            &target_id,
                            &local_id,
                            secret_key,
                            internal_tx.clone(),
                            net_tx,
                        )
                        .await;
                    }

                    UiCommand::UpdateNickname { nickname } => {
                        let local_id_str = local_id.to_string();
                        for (server_name, room) in rooms.iter() {
                            let is_host = {
                                let mut st = room.state.lock().await;
                                st.nickname = nickname.clone();
                                st.owner_id == local_id_str
                            };
                            if let Err(e) = room.broadcast_hello(&nickname, is_host).await {
                                warn!("не удалось разослать Hello для '{server_name}': {e:#}");
                            }
                        }
                        net_tx
                            .send(NetworkEvent::Status(format!("ник обновлён: {nickname}")))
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
                        let mut signed = Vec::new();
                        signed.extend_from_slice(request_id.as_bytes());
                        signed.extend_from_slice(from_id.as_bytes());
                        signed.extend_from_slice(from_nick.as_bytes());
                        if let Ok(kind_bytes) = serde_json::to_vec(&kind) {
                            signed.extend_from_slice(&kind_bytes);
                        }
                        let signature = sign_packet(&secret_key, &signed);
                        let packet = WirePacket::JoinRequest {
                            request_id,
                            kind,
                            from_id,
                            from_nick,
                            signature,
                        };
                        let gossip_clone = gossip.clone();
                        tokio::spawn(async move {
                            send_to_peer_inbox(&gossip_clone, &target_id, packet).await;
                        });
                    }

                    UiCommand::RespondToRequest {
                        target_id,
                        request_id,
                        kind,
                        accept,
                        from_nick,
                        epoch,
                        room_keys: keys_opt,
                    } => {
                        let from_id = local_id.to_string();
                        let packet = if accept {
                            let encrypted_room_keys = match &kind {
                                RequestKind::Server { server_name } => {
                                    let keys = keys_opt.ok_or_else(|| {
                                        anyhow!(
                                            "RespondToRequest: нет room_keys для сервера '{server_name}'"
                                        )
                                    })?;
                                    let mut combined = Vec::with_capacity(64);
                                    combined.extend_from_slice(keys.inner_key());
                                    combined.extend_from_slice(keys.outer_key());

                                    let target_parsed: EndpointId =
                                        target_id.parse().context("парсинг target_id")?;
                                    let shared =
                                        derive_dm_shared_secret(&secret_key, &target_parsed)
                                            .context("derive_dm_shared_secret")?;
                                    let dm_inner: [u8; 32] =
                                        blake3::derive_key(B3_DM_INNER, &shared);
                                    let dm_outer: [u8; 32] =
                                        blake3::derive_key(B3_DM_OUTER, &shared);

                                    Some(
                                        double_encrypt(&combined, &dm_inner, &dm_outer)
                                            .context("double_encrypt (room_keys)")?,
                                    )
                                }
                                RequestKind::Friend => None,
                            };

                            let mut signed = Vec::new();
                            signed.extend_from_slice(from_id.as_bytes());
                            signed.extend_from_slice(from_nick.as_bytes());
                            signed.extend_from_slice(&epoch.to_le_bytes());
                            if let Ok(kind_bytes) = serde_json::to_vec(&kind) {
                                signed.extend_from_slice(&kind_bytes);
                            }
                            if let Some(ref er) = encrypted_room_keys {
                                signed.extend_from_slice(er);
                            }
                            let signature = sign_packet(&secret_key, &signed);

                            WirePacket::JoinAccepted {
                                request_id,
                                kind,
                                from_id,
                                from_nick,
                                epoch,
                                encrypted_room_keys,
                                signature,
                            }
                        } else {
                            let mut signed = Vec::new();
                            signed.extend_from_slice(from_id.as_bytes());
                            if let Ok(kind_bytes) = serde_json::to_vec(&kind) {
                                signed.extend_from_slice(&kind_bytes);
                            }
                            let signature = sign_packet(&secret_key, &signed);
                            WirePacket::JoinRejected {
                                request_id,
                                kind,
                                from_id,
                                signature,
                            }
                        };

                        let gossip_clone = gossip.clone();
                        tokio::spawn(async move {
                            send_to_peer_inbox(&gossip_clone, &target_id, packet).await;
                        });
                    }
                    UiCommand::JoinVoice { server_name } => {
                        let prev = {
                            let mut guard = active_voice_room.lock().await;
                            let prev = guard.clone();
                            *guard = Some(server_name.clone());
                            prev
                        };
                        if let Some(prev_room) = prev {
                            if prev_room != server_name {
                                if let Some(r) = rooms.get(&prev_room) {
                                    let _ = r
                                        .broadcast_voice_state(&local_id.to_string(), false)
                                        .await;
                                }
                                close_all_media_conns(&media_conns).await;
                            }
                        }

                        if let Some(room) = rooms.get(&server_name) {
                            let _ = room
                                .broadcast_voice_state(&local_id.to_string(), true)
                                .await;
                            net_tx
                                .send(NetworkEvent::Status(format!(
                                    "голосовой чат '{server_name}': включён"
                                )))
                                .await
                                .ok();
                        }
                    }

                    UiCommand::LeaveVoice { server_name } => {
                        {
                            let mut guard = active_voice_room.lock().await;
                            if guard.as_deref() == Some(server_name.as_str()) {
                                *guard = None;
                            }
                        }
                        if let Some(room) = rooms.get(&server_name) {
                            let _ = room
                                .broadcast_voice_state(&local_id.to_string(), false)
                                .await;
                        }
                        close_all_media_conns(&media_conns).await;
                        net_tx
                            .send(NetworkEvent::Status(format!(
                                "голосовой чат '{server_name}': выключен"
                            )))
                            .await
                            .ok();
                    }

                    UiCommand::Shutdown => {
                        info!("Shutdown: закрываем все комнаты и endpoint");
                        for (_, room) in rooms.drain() {
                            room.leave().await;
                        }
                        close_all_media_conns(&media_conns).await;
                        break;
                    }
                }
            }

            Some(evt) = internal_rx.recv() => {
                match evt {
                    InternalEvent::Resubscribe {
                        server_name,
                        new_epoch,
                    } => {
                        let Some(old_room) = rooms.remove(&server_name) else {
                            continue;
                        };
                        let (
                            nickname,
                            owner_id,
                            epoch,
                            banned,
                            history,
                            known,
                            crypto,
                            is_dm,
                            topic_id,
                        ) = {
                            let st = old_room.state.lock().await;
                            (
                                st.nickname.clone(),
                                st.owner_id.clone(),
                                st.epoch.max(new_epoch),
                                st.banned_peers.clone(),
                                st.history.clone(),
                                st.known_peers.clone(),
                                st.crypto.clone(),
                                old_room.is_dm,
                                old_room.topic_id,
                            )
                        };
                        old_room.leave().await;
                        if let Ok(new_room) = spawn_room(
                            &gossip,
                            &room_keys,
                            &server_name,
                            &nickname,
                            &owner_id,
                            epoch,
                            banned,
                            history,
                            known,
                            crypto,
                            topic_id,
                            local_id,
                            secret_key,
                            internal_tx.clone(),
                            net_tx,
                            is_dm,
                        )
                        .await
                        {
                            let is_host = owner_id == local_id.to_string();
                            let _ = new_room.broadcast_hello(&nickname, is_host).await;
                            rooms.insert(server_name, new_room);
                        }
                    }
                    InternalEvent::Kicked { server_name } => {
                        if let Some(room) = rooms.remove(&server_name) {
                            room.leave().await;
                        }
                        let _ = net_tx.send(NetworkEvent::Kicked { server_name }).await;
                    }
                }
            }

            Some(pcm16) = voice_rx.recv() => {
                let active_room = {
                    let guard = active_voice_room.lock().await;
                    guard.clone()
                };
                let Some(room_name) = active_room else {
                    continue;
                };
                let Some(room) = rooms.get(&room_name) else {
                    continue;
                };
                let (peers, inner, outer) = {
                    let st = room.state.lock().await;
                    let peers: Vec<EndpointId> = st
                        .online_peers
                        .iter()
                        .filter_map(|s| s.parse::<EndpointId>().ok())
                        .filter(|id| id != &local_id)
                        .collect();
                    let (Some(i), Some(o)) = (st.crypto.inner(), st.crypto.outer()) else {
                        continue;
                    };
                    (peers, *i, *o)
                };

                if peers.is_empty() {
                    trace!("voice_rx: нет онлайн-пиров в '{room_name}'");
                    continue;
                }

                let payload = InnerMediaPayload::VoiceFrame {
                    room_name: room_name.clone(),
                    pcm16,
                };

                for peer in peers {
                    let _ = send_media_packet(
                        &endpoint,
                        &media_conns,
                        peer,
                        &room_name,
                        payload.clone(),
                        local_id,
                        &inner,
                        &outer,
                        &secret_key,
                    )
                    .await;
                }
            }
        }
    }

    Ok(())
}
fn compute_crypto(
    server_name: &str,
    keys_opt: Option<RoomCryptoKeys>,
    secret_key: [u8; 32],
    local_id: EndpointId,
) -> Result<(RoomCrypto, TopicId)> {
    if server_name.starts_with("dm:") {
        let local_str = local_id.to_string();
        let peer_id = parse_dm_peer(server_name, &local_str)
            .ok_or_else(|| anyhow!("не удалось определить DM-пира из '{server_name}'"))?;
        let shared = derive_dm_shared_secret(&secret_key, &peer_id)
            .with_context(|| format!("derive_dm_shared_secret для '{server_name}'"))?;
        let inner: [u8; 32] = blake3::derive_key(B3_DM_INNER, &shared);
        let outer: [u8; 32] = blake3::derive_key(B3_DM_OUTER, &shared);
        let topic_id = topic_id_from_server_name(server_name, 0);
        Ok((RoomCrypto::Dm { inner, outer }, topic_id))
    } else {
        let keys = keys_opt
            .ok_or_else(|| anyhow!("нет RoomCryptoKeys для сервера '{server_name}'"))?;
        let topic_id = keys.secret_topic_id();
        Ok((RoomCrypto::Server(keys), topic_id))
    }
}

fn parse_dm_peer(server_name: &str, local_id: &str) -> Option<EndpointId> {
    let mut parts = server_name.splitn(3, ':');
    if parts.next()? != "dm" {
        return None;
    }
    let a = parts.next()?;
    let b = parts.next()?;
    let other = if a == local_id {
        b
    } else if b == local_id {
        a
    } else {
        return None;
    };
    other.parse().ok()
}

#[allow(clippy::too_many_arguments)]
async fn spawn_room(
    gossip: &Gossip,
    room_keys: &Arc<Mutex<HashMap<String, RoomCrypto>>>,
    server_name: &str,
    nickname: &str,
    owner_id: &str,
    epoch: u64,
    banned_peers: Vec<String>,
    history: Vec<ChatMessage>,
    known_peers: Vec<String>,
    crypto: RoomCrypto,
    topic_id: TopicId,
    local_id: EndpointId,
    secret_key: [u8; 32],
    internal_tx: mpsc::Sender<InternalEvent>,
    net_tx: &NetworkEventTx,
    is_dm: bool,
) -> Result<ActiveRoom> {
    {
        let mut map = room_keys.lock().await;
        map.insert(server_name.to_string(), crypto.clone());
    }

    let bootstrap_peers: Vec<EndpointId> = known_peers
        .iter()
        .filter_map(|s| s.parse::<EndpointId>().ok())
        .filter(|id| id != &local_id)
        .collect();

    let topic = gossip
        .subscribe(topic_id, bootstrap_peers)
        .await
        .with_context(|| format!("gossip.subscribe('{server_name}')"))?;
    let (sender, receiver) = topic.split();

    let state = Arc::new(Mutex::new(RoomState::new(
        owner_id.to_string(),
        epoch,
        banned_peers,
        history,
        nickname.to_string(),
        crypto,
    )));

    {
        let mut st = state.lock().await;
        for p in &known_peers {
            st.add_known(p);
        }
        st.add_known(&local_id.to_string());
    }

    let local_id_str = local_id.to_string();
    let server_name_owned = server_name.to_string();

    let recv_task = tokio::spawn({
        let state = state.clone();
        let server_name_cl = server_name_owned.clone();
        let internal_tx = internal_tx.clone();
        let net_tx = net_tx.clone();
        async move {
            receive_loop(
                receiver,
                state,
                server_name_cl,
                local_id_str,
                internal_tx,
                net_tx,
            )
            .await;
        }
    });

    Ok(ActiveRoom {
        sender,
        recv_task,
        state,
        server_name: server_name_owned,
        topic_id,
        local_id,
        secret_key,
        is_dm,
    })
}
#[allow(clippy::too_many_arguments)]
async fn create_room(
    gossip: &Gossip,
    room_keys: &Arc<Mutex<HashMap<String, RoomCrypto>>>,
    server_name: &str,
    nickname: &str,
    owner_id: &str,
    epoch: u64,
    banned_peers: Vec<String>,
    history: Vec<ChatMessage>,
    keys_opt: Option<RoomCryptoKeys>,
    local_id: EndpointId,
    secret_key: [u8; 32],
    internal_tx: mpsc::Sender<InternalEvent>,
    net_tx: &NetworkEventTx,
) -> Result<ActiveRoom> {
    let is_dm = server_name.starts_with("dm:");
    let (crypto, topic_id) = compute_crypto(server_name, keys_opt, secret_key, local_id)?;

    let room = spawn_room(
        gossip,
        room_keys,
        server_name,
        nickname,
        owner_id,
        epoch,
        banned_peers,
        history,
        Vec::new(),
        crypto,
        topic_id,
        local_id,
        secret_key,
        internal_tx,
        net_tx,
        is_dm,
    )
    .await?;

    let is_host = owner_id == local_id.to_string();
    if let Err(e) = room.broadcast_hello(nickname, is_host).await {
        warn!("create_room('{server_name}'): broadcast_hello: {e:#}");
    }

    Ok(room)
}

#[allow(clippy::too_many_arguments)]
async fn join_room(
    gossip: &Gossip,
    room_keys: &Arc<Mutex<HashMap<String, RoomCrypto>>>,
    server_name: &str,
    short_codes: &[String],
    nickname: &str,
    owner_id: &str,
    epoch: u64,
    banned_peers: Vec<String>,
    history: Vec<ChatMessage>,
    keys_opt: Option<RoomCryptoKeys>,
    local_id: EndpointId,
    secret_key: [u8; 32],
    internal_tx: mpsc::Sender<InternalEvent>,
    net_tx: &NetworkEventTx,
) -> Result<ActiveRoom> {
    let is_dm = server_name.starts_with("dm:");
    let (crypto, topic_id) = compute_crypto(server_name, keys_opt, secret_key, local_id)?;

    let room = spawn_room(
        gossip,
        room_keys,
        server_name,
        nickname,
        owner_id,
        epoch,
        banned_peers,
        history,
        short_codes.to_vec(),
        crypto,
        topic_id,
        local_id,
        secret_key,
        internal_tx,
        net_tx,
        is_dm,
    )
    .await?;

    let is_host = owner_id == local_id.to_string();
    if let Err(e) = room.broadcast_hello(nickname, is_host).await {
        warn!("join_room('{server_name}'): broadcast_hello: {e:#}");
    }

    Ok(room)
}

#[allow(clippy::too_many_arguments)]
async fn handle_kick_peer(
    rooms: &mut HashMap<String, ActiveRoom>,
    gossip: &Gossip,
    room_keys: &Arc<Mutex<HashMap<String, RoomCrypto>>>,
    server_name: &str,
    target_id: &str,
    local_id: &EndpointId,
    secret_key: [u8; 32],
    internal_tx: mpsc::Sender<InternalEvent>,
    net_tx: &NetworkEventTx,
) {
    let local_id_str = local_id.to_string();

    let Some(room) = rooms.get(server_name) else {
        warn!("handle_kick_peer('{server_name}'): комнаты нет");
        return;
    };

    let is_owner = {
        let st = room.state.lock().await;
        st.owner_id == local_id_str
    };
    if !is_owner {
        net_tx
            .send(NetworkEvent::Error {
                server_name: Some(server_name.to_string()),
                message: "только владелец может кикать".to_string(),
            })
            .await
            .ok();
        return;
    }

    let (new_epoch, nickname, banned, history, remaining_peers) = {
        let st = room.state.lock().await;
        let new_epoch = st.epoch.wrapping_add(1);
        let remaining: Vec<String> = st
            .online_peers
            .iter()
            .filter(|p| p.as_str() != target_id && p.as_str() != local_id_str)
            .cloned()
            .collect();
        (
            new_epoch,
            st.nickname.clone(),
            st.banned_peers.clone(),
            st.history.clone(),
            remaining,
        )
    };

    let _ = room.broadcast_kick(target_id, &local_id_str).await;

    let new_keys = RoomCryptoKeys::generate();
    let inner_hex = new_keys.inner_hex();
    let outer_hex = new_keys.outer_hex();

    for peer_str in &remaining_peers {
        let Ok(peer_ep) = peer_str.parse::<EndpointId>() else {
            continue;
        };
        let Ok(shared) = derive_dm_shared_secret(&secret_key, &peer_ep) else {
            continue;
        };
        let dm_inner: [u8; 32] = blake3::derive_key(B3_DM_INNER, &shared);
        let dm_outer: [u8; 32] = blake3::derive_key(B3_DM_OUTER, &shared);

        let mut combined = Vec::with_capacity(64);
        combined.extend_from_slice(new_keys.inner_key());
        combined.extend_from_slice(new_keys.outer_key());

        let Ok(encrypted) = double_encrypt(&combined, &dm_inner, &dm_outer) else {
            continue;
        };

        let kind = RequestKind::Server {
            server_name: server_name.to_string(),
        };
        let mut signed = Vec::new();
        signed.extend_from_slice(local_id_str.as_bytes());
        signed.extend_from_slice(nickname.as_bytes());
        signed.extend_from_slice(&new_epoch.to_le_bytes());
        if let Ok(kind_bytes) = serde_json::to_vec(&kind) {
            signed.extend_from_slice(&kind_bytes);
        }
        signed.extend_from_slice(&encrypted);
        let signature = sign_packet(&secret_key, &signed);

        let packet = WirePacket::JoinAccepted {
            request_id: format!("rotate-{new_epoch}"),
            kind,
            from_id: local_id_str.clone(),
            from_nick: nickname.clone(),
            epoch: new_epoch,
            encrypted_room_keys: Some(encrypted),
            signature,
        };

        let gossip_cl = gossip.clone();
        let peer_owned = peer_str.clone();
        tokio::spawn(async move {
            send_to_peer_inbox(&gossip_cl, &peer_owned, packet).await;
        });
    }

    if let Some(old_room) = rooms.remove(server_name) {
        old_room.leave().await;
    }

    {
        let mut map = room_keys.lock().await;
        map.insert(
            server_name.to_string(),
            RoomCrypto::Server(new_keys.clone()),
        );
    }

    net_tx
        .send(NetworkEvent::RoomKeysRotated {
            server_name: server_name.to_string(),
            epoch: new_epoch,
            inner_room_key_hex: inner_hex,
            outer_room_key_hex: outer_hex,
        })
        .await
        .ok();

    let mut new_banned = banned;
    if !new_banned.iter().any(|b| b == target_id) {
        new_banned.push(target_id.to_string());
    }

    if let Ok(new_room) = join_room(
        gossip,
        room_keys,
        server_name,
        &remaining_peers,
        &nickname,
        &local_id_str,
        new_epoch,
        new_banned,
        history,
        Some(new_keys),
        *local_id,
        secret_key,
        internal_tx,
        net_tx,
    )
    .await
    {
        rooms.insert(server_name.to_string(), new_room);
    }
}
async fn receive_loop(
    mut receiver: GossipReceiver,
    state: Arc<Mutex<RoomState>>,
    server_name: String,
    local_id_str: String,
    internal_tx: mpsc::Sender<InternalEvent>,
    net_tx: NetworkEventTx,
) {
    while let Some(event_res) = receiver.next().await {
        match event_res {
            Ok(Event::Received(msg)) => {
                let Ok(packet) = serde_json::from_slice::<WirePacket>(&msg.content) else {
                    continue;
                };

                if let WirePacket::EncryptedEnvelope {
                    sender_id,
                    epoch,
                    msg_n,
                    ciphertext,
                    signature,
                    ..
                } = packet
                {
                    let Ok(sender_parsed) = sender_id.parse::<EndpointId>() else {
                        continue;
                    };

                    let mut signed = Vec::new();
                    signed.extend_from_slice(sender_id.as_bytes());
                    signed.extend_from_slice(&epoch.to_le_bytes());
                    signed.extend_from_slice(&msg_n.to_le_bytes());
                    signed.extend_from_slice(&ciphertext);
                    if !verify_packet(&sender_parsed, &signed, &signature) {
                        warn!("receive_loop('{server_name}'): неверная подпись от {sender_id}");
                        continue;
                    }

                    let (inner, outer) = {
                        let st = state.lock().await;
                        match (st.crypto.inner(), st.crypto.outer()) {
                            (Some(i), Some(o)) => (*i, *o),
                            _ => continue,
                        }
                    };

                    let Ok(plain) = double_decrypt(&ciphertext, &inner, &outer) else {
                        warn!("receive_loop('{server_name}'): double_decrypt от {sender_id}");
                        continue;
                    };

                    let Ok(payload) = serde_json::from_slice::<InnerWirePayload>(&plain) else {
                        continue;
                    };

                    apply_inner_payload(
                        payload,
                        &state,
                        &server_name,
                        &sender_id,
                        &local_id_str,
                        &internal_tx,
                        &net_tx,
                    )
                    .await;
                }
            }
            Ok(Event::NeighborDown(peer)) => {
                let peer_str = peer.to_string();
                {
                    let mut st = state.lock().await;
                    st.remove_online(&peer_str);
                }
                let _ = net_tx
                    .send(NetworkEvent::PeerLeft {
                        server_name: server_name.clone(),
                        peer_id: peer_str,
                    })
                    .await;
            }
            Ok(_) => {}
            Err(e) => {
                error!("receive_loop('{server_name}'): ошибка GossipReceiver: {e:#}");
                break;
            }
        }
    }
}

async fn apply_inner_payload(
    payload: InnerWirePayload,
    state: &Arc<Mutex<RoomState>>,
    server_name: &str,
    sender_id: &str,
    local_id_str: &str,
    internal_tx: &mpsc::Sender<InternalEvent>,
    net_tx: &NetworkEventTx,
) {
    match payload {
        InnerWirePayload::Hello { name, is_host } => {
            let is_new = {
                let mut st = state.lock().await;
                let is_new = !st.peer_names.contains_key(sender_id);
                st.peer_names.insert(sender_id.to_string(), name.clone());
                st.add_known(sender_id);
                st.add_online(sender_id);
                is_new
            };
            let peer = PeerInfo {
                id: sender_id.to_string(),
                name,
                is_host,
            };
            if is_new {
                let _ = net_tx
                    .send(NetworkEvent::PeerJoined {
                        server_name: server_name.to_string(),
                        peer,
                    })
                    .await;
            } else {
                let _ = net_tx
                    .send(NetworkEvent::PeerUpdated {
                        server_name: server_name.to_string(),
                        peer,
                    })
                    .await;
            }
        }
        InnerWirePayload::Chat { message } => {
            let is_new = {
                let mut st = state.lock().await;
                if st.history.iter().any(|m| m.id == message.id) {
                    false
                } else {
                    st.history.push(message.clone());
                    true
                }
            };
            if is_new {
                let _ = net_tx
                    .send(NetworkEvent::MessageReceived {
                        server_name: server_name.to_string(),
                        message,
                    })
                    .await;
            }
        }
        InnerWirePayload::HistorySync { messages } => {
            let mut st = state.lock().await;
            for m in messages {
                if !st.history.iter().any(|x| x.id == m.id) {
                    st.history.push(m);
                }
            }
        }
        InnerWirePayload::Kick { target_id, .. } => {
            if target_id == local_id_str {
                let _ = internal_tx
                    .send(InternalEvent::Kicked {
                        server_name: server_name.to_string(),
                    })
                    .await;
            } else {
                {
                    let mut st = state.lock().await;
                    st.add_banned(&target_id);
                    st.remove_online(&target_id);
                }
                let _ = net_tx
                    .send(NetworkEvent::PeerLeft {
                        server_name: server_name.to_string(),
                        peer_id: target_id,
                    })
                    .await;
            }
        }
        InnerWirePayload::VoiceState { peer_id, in_voice } => {
            let _ = net_tx
                .send(NetworkEvent::PeerVoiceState {
                    server_name: server_name.to_string(),
                    peer_id,
                    in_voice,
                })
                .await;
        }
    }
}

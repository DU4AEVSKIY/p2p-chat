//! UI-слой на eframe/egui 0.38.1 — минималистичная мульти-комнатная версия
//! с голосовым чатом.
//!
//! Компоновка:
//! - Верхняя панель: только Ник (с ✓) и строка статуса.
//! - Левая панель: «Серверы» и «Друзья» с кнопками [+] для раскрытия
//!   мини-форм и компактными блоками входящих заявок внизу.
//! - Центральная панель: чат + кнопки голоса (Join/Leave Voice, Mute,
//!   Deafen) + индикатор 🔊 у участников в голосе.

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use anyhow::Context;
use eframe::egui;
use tokio::sync::mpsc;
use tracing::warn;

use crate::audio::{list_input_devices, AudioHandle};
use crate::channels::{NetworkEvent, NetworkEventRx, UiCommand, UiCommandTx};
use crate::models::{
    ChatMessage, InviteLink, MessageKind, PeerInfo, PendingRequest, RequestKind,
    SavedFriend, SavedServer,
};
use crate::storage::Storage;

pub struct MessengerApp {
    // --- Каналы -------------------------------------------------------------
    ui_tx: UiCommandTx,
    net_rx: NetworkEventRx,

    // --- Хранилище ----------------------------------------------------------
    storage: Storage,

    // --- Аудио --------------------------------------------------------------
    audio_handle: Option<AudioHandle>,

    // --- Поля ввода ---------------------------------------------------------
    nickname: String,
    server_name_input: String,
    server_link_input: String,
    friend_link_input: String,
    input_text: String,

    // --- Раскрываемые мини-формы [+] ---------------------------------------
    show_server_add_form: bool,
    server_add_tab_create: bool,
    show_friend_add_form: bool,

    // --- Состояние ----------------------------------------------------------
    local_short_code: Option<String>,
    selected_server: Option<String>,

    messages: HashMap<String, Vec<ChatMessage>>,
    peers: HashMap<String, Vec<PeerInfo>>,
    active_servers: HashSet<String>,
    requested_servers: HashSet<String>,

    // --- Голос --------------------------------------------------------------
    /// Комната, в голосовом чате которой мы сейчас (Some), либо None.
    voice_room: Option<String>,
    /// Кто из участников сейчас в голосе (по комнатам).
    voice_peers: HashMap<String, HashSet<String>>,

    auto_connect_done: bool,
    status: String,

    copy_short_code_on_next_frame: bool,
    scroll_to_bottom: bool,
        // --- Настройки (модальное окно ⚙) ---------------------------------------
    show_settings: bool,
    dark_theme: bool,
    /// Тема уже применена к `egui::Context` (делается один раз на первом кадре).
    theme_applied: bool,
    /// Кэш списка доступных устройств ввода (заполняется при открытии окна).
    available_inputs: Vec<String>,
    /// Выбранное устройство ввода (None = по умолчанию).
    selected_input: Option<String>,
}

impl MessengerApp {
    pub fn new(
        ui_tx: UiCommandTx,
        net_rx: NetworkEventRx,
        audio_handle: Option<AudioHandle>,
    ) -> anyhow::Result<Self> {
        let mut storage =
            Storage::open_default().context("открытие messenger_data.json")?;
        let nickname = storage
            .get_or_init_nickname()
            .context("инициализация ника")?;
            let dark_theme = storage.dark_theme();
            let selected_input = storage.input_device();


        Ok(Self {
            ui_tx,
            net_rx,
            storage,
            audio_handle,
            nickname,
            server_name_input: String::new(),
            server_link_input: String::new(),
            friend_link_input: String::new(),
            input_text: String::new(),
            show_server_add_form: false,
            server_add_tab_create: true,
            show_friend_add_form: false,
            local_short_code: None,
            selected_server: None,
            messages: HashMap::new(),
            peers: HashMap::new(),
            active_servers: HashSet::new(),
            requested_servers: HashSet::new(),
            voice_room: None,
            voice_peers: HashMap::new(),
            auto_connect_done: false,
            status: "готов к подключению".to_string(),
            copy_short_code_on_next_frame: false,
            scroll_to_bottom: false,
            show_settings: false,
            dark_theme,
            theme_applied: false,
            available_inputs: Vec::new(),
            selected_input,

        })
    }

    fn drain_network_events(&mut self) {
        loop {
            match self.net_rx.try_recv() {
                Ok(event) => self.handle_event(event),
                Err(mpsc::error::TryRecvError::Empty) => break,
                Err(mpsc::error::TryRecvError::Disconnected) => {
                    self.status = "сетевой слой отключён".to_string();
                    break;
                }
            }
        }
    }

    fn handle_event(&mut self, event: NetworkEvent) {
        match event {
            NetworkEvent::Status(s) => {
                self.status = s;
            }
            NetworkEvent::Connected { short_code } => {
                self.local_short_code = Some(short_code);
                self.status = "endpoint готов, адреса опубликованы".to_string();
                if !self.auto_connect_done {
                    self.auto_connect_done = true;
                    self.auto_connect_all();
                }
            }
            NetworkEvent::Disconnected => {
                self.status = "отключено".to_string();
            }
            NetworkEvent::RoomJoined {
                server_name,
                short_code,
            } => {
                if self.local_short_code.is_none() {
                    self.local_short_code = Some(short_code);
                }
                self.active_servers.insert(server_name.clone());
                self.requested_servers.insert(server_name.clone());
                if self.selected_server.is_none() {
                    self.selected_server = Some(server_name);
                    self.scroll_to_bottom = true;
                }
                self.status = "в сети".to_string();
            }
            NetworkEvent::RoomLeft { server_name } => {
                self.active_servers.remove(&server_name);
                self.requested_servers.remove(&server_name);
                self.peers.remove(&server_name);
                self.voice_peers.remove(&server_name);

                // Если мы были в голосе этой комнаты — выходим.
                if self.voice_room.as_deref() == Some(server_name.as_str()) {
                    self.voice_room = None;
                    if let Some(handle) = &self.audio_handle {
                        handle.flags().set_in_voice(false);
                    }
                    let _ = self.ui_tx.try_send(UiCommand::LeaveVoice {
                        server_name: server_name.clone(),
                    });
                }

                if self.selected_server.as_deref() == Some(server_name.as_str()) {
                    self.selected_server = None;
                }
                if self.storage.find_server(&server_name).is_some() {
                    self.status = format!("сервер '{}' отключён", server_name);
                }
            }
            NetworkEvent::Kicked { server_name } => {
                let _ = self.storage.remove_server(&server_name);
                self.messages.remove(&server_name);
                self.peers.remove(&server_name);
                self.active_servers.remove(&server_name);
                self.requested_servers.remove(&server_name);
                self.voice_peers.remove(&server_name);

                if self.voice_room.as_deref() == Some(server_name.as_str()) {
                    self.voice_room = None;
                    if let Some(handle) = &self.audio_handle {
                        handle.flags().set_in_voice(false);
                    }
                    let _ = self.ui_tx.try_send(UiCommand::LeaveVoice {
                        server_name: server_name.clone(),
                    });
                }

                if self.selected_server.as_deref() == Some(server_name.as_str()) {
                    self.selected_server = None;
                }
                self.status = format!("Вас выгнали с сервера '{}'", server_name);
            }
            NetworkEvent::EpochUpdated { server_name, epoch } => {
                if let Err(e) = self.storage.set_epoch(&server_name, epoch) {
                    warn!("не удалось обновить epoch '{}': {e:#}", server_name);
                } else {
                    self.status =
                        format!("эпоха '{}' обновлена до {}", server_name, epoch);
                }
            }
            NetworkEvent::PeerJoined { server_name, peer } => {
                let list = self.peers.entry(server_name.clone()).or_default();
                if !list.iter().any(|p| p.id == peer.id) {
                    list.push(peer.clone());
                }
                if let Err(e) =
                    self.storage.add_last_known_peer(&server_name, &peer.id)
                {
                    warn!("не удалось сохранить пира '{}': {e:#}", peer.id);
                }
            }
            NetworkEvent::PeerLeft { server_name, peer_id } => {
                if let Some(list) = self.peers.get_mut(&server_name) {
                    list.retain(|p| p.id != peer_id);
                }
                if let Some(vp) = self.voice_peers.get_mut(&server_name) {
                    vp.remove(&peer_id);
                }
            }
            NetworkEvent::PeerUpdated { server_name, peer } => {
                let list = self.peers.entry(server_name).or_default();
                if let Some(existing) = list.iter_mut().find(|p| p.id == peer.id) {
                    *existing = peer.clone();
                } else {
                    list.push(peer.clone());
                }

                let should_update = self
                    .storage
                    .find_friend(&peer.id)
                    .map(|f| f.nickname != peer.name)
                    .unwrap_or(false);
                if should_update {
                    let _ = self.storage.add_friend(&peer.id, &peer.name);
                }
            }
            NetworkEvent::MessageReceived {
                server_name,
                message,
            } => {
                let list = self.messages.entry(server_name.clone()).or_default();
                if !list.iter().any(|m| m.id == message.id) {
                    list.push(message.clone());
                    list.sort_by_key(|m| m.timestamp_ms);
                    if self.selected_server.as_deref()
                        == Some(server_name.as_str())
                    {
                        self.scroll_to_bottom = true;
                    }
                }
                if let Err(e) =
                    self.storage.add_messages(&server_name, &[message])
                {
                    warn!("не удалось сохранить сообщение: {e:#}");
                }
            }
            NetworkEvent::Error {
                server_name,
                message,
            } => match server_name {
                Some(s) => {
                    let list = self.messages.entry(s.clone()).or_default();
                    list.push(ChatMessage::system(format!("Ошибка: {message}")));
                    self.status = format!("ошибка на '{}': {message}", s);
                }
                None => {
                    self.status = format!("ошибка: {message}");
                }
            },
            NetworkEvent::JoinRequestReceived(req) => {
                match self.storage.add_pending_request(req.clone()) {
                    Ok(true) => {
                        self.status = format!(
                            "новая заявка от {}",
                            req.from_nick
                        );
                    }
                    Ok(false) => {
                        self.status = format!(
                            "заявка от {} (уже в списке)",
                            req.from_nick
                        );
                    }
                    Err(e) => {
                        warn!("не удалось сохранить заявку: {e:#}");
                    }
                }
            }
            NetworkEvent::JoinRequestAccepted {
                kind,
                from_id,
                from_nick,
                epoch,
            } => match kind {
                RequestKind::Friend => {
                    let _ = self.storage.add_friend(&from_id, &from_nick);
                    if let Some(my_id) = self.local_short_code.clone() {
                        let dm_name = dm_room_name(&my_id, &from_id);
                        let _ = self.storage.ensure_server(&dm_name);
                        let _ =
                            self.storage.add_last_known_peer(&dm_name, &from_id);
                        self.connect_to_server_internal(&dm_name);
                        self.selected_server = Some(dm_name);
                    }
                    self.status = format!(
                        "{} принял заявку в друзья",
                        from_nick
                    );
                }
                RequestKind::Server { server_name } => {
                    let _ = self.storage.ensure_server(&server_name);
                    let _ = self.storage.set_owner(&server_name, &from_id);
                    let _ = self.storage.set_epoch(&server_name, epoch);
                    let _ = self
                        .storage
                        .add_last_known_peer(&server_name, &from_id);
                    self.connect_to_server_internal(&server_name);
                    self.selected_server = Some(server_name.clone());
                    self.status = format!(
                        "доступ к серверу '{}' получен",
                        server_name
                    );
                }
            },
            NetworkEvent::JoinRequestRejected { kind, from_id } => {
                let what = match kind {
                    RequestKind::Friend => "в друзья".to_string(),
                    RequestKind::Server { server_name } => {
                        format!("на сервер '{}'", server_name)
                    }
                };
                self.status = format!(
                    "заявка {} от {} отклонена",
                    what,
                    short_id(&from_id)
                );
            }
            NetworkEvent::PeerVoiceState {
                server_name,
                peer_id,
                in_voice,
            } => {
                let set = self.voice_peers.entry(server_name).or_default();
                if in_voice {
                    set.insert(peer_id);
                } else {
                    set.remove(&peer_id);
                }
            }
        }
    }

    fn send_command(&self, cmd: UiCommand) {
        if let Err(e) = self.ui_tx.try_send(cmd) {
            warn!("не удалось отправить команду: {e}");
        }
    }

    fn ensure_nickname_saved(&mut self) {
        let trimmed = self.nickname.trim().to_string();
        if trimmed.is_empty() {
            return;
        }
        if let Err(e) = self.storage.set_nickname(&trimmed) {
            warn!("не удалось сохранить ник: {e:#}");
        }
    }

    fn handle_nickname_apply(&mut self) {
        let trimmed = self.nickname.trim().to_string();
        if trimmed.is_empty() {
            self.status = "ник не может быть пустым".to_string();
            return;
        }
        let old = self.storage.nickname().to_string();
        if trimmed == old {
            return;
        }

        if let Err(e) = self.storage.set_nickname(&trimmed) {
            self.status = format!("ошибка сохранения ника: {e:#}");
            return;
        }
        self.nickname = trimmed.clone();

        if !self.active_servers.is_empty() {
            let _ = self.ui_tx.try_send(UiCommand::UpdateNickname {
                nickname: trimmed.clone(),
            });
        }
        self.status = format!("ник обновлён: {}", trimmed);
    }

    fn auto_connect_all(&mut self) {
        let server_names: Vec<String> = self
            .storage
            .servers()
            .iter()
            .filter(|s| !s.name.starts_with("dm:"))
            .map(|s| s.name.clone())
            .collect();
        for name in server_names {
            self.connect_to_server_internal(&name);
        }

        let Some(my_id) = self.local_short_code.clone() else {
            return;
        };
        let friend_ids: Vec<String> = self
            .storage
            .friends()
            .iter()
            .map(|f| f.id.clone())
            .collect();
        for friend_id in friend_ids {
            let dm_name = dm_room_name(&my_id, &friend_id);
            let _ = self.storage.ensure_server(&dm_name);
            let _ = self.storage.add_last_known_peer(&dm_name, &friend_id);
            self.connect_to_server_internal(&dm_name);
        }
    }

    fn connect_to_server_internal(&mut self, name: &str) {
        if self.requested_servers.contains(name) {
            return;
        }

        let server = match self.storage.find_server(name).cloned() {
            Some(s) => s,
            None => return,
        };
        let history = self.storage.history(name);

        self.messages.insert(name.to_string(), history.clone());
        self.peers.entry(name.to_string()).or_default();
        self.requested_servers.insert(name.to_string());

        if server.last_known_peers.is_empty() {
            self.send_command(UiCommand::CreateRoom {
                server_name: name.to_string(),
                nickname: self.nickname.clone(),
                owner_id: server.owner_id,
                epoch: server.epoch,
                banned_peers: server.banned_peers,
                history,
            });
        } else {
            self.send_command(UiCommand::JoinRoom {
                server_name: name.to_string(),
                short_codes: server.last_known_peers,
                nickname: self.nickname.clone(),
                owner_id: server.owner_id,
                epoch: server.epoch,
                banned_peers: server.banned_peers,
                history,
            });
        }
    }

    fn handle_create(&mut self) {
        let name = self.server_name_input.trim().to_string();
        if name.is_empty() {
            self.status = "введите имя сервера".to_string();
            return;
        }

        let Some(code) = self.local_short_code.clone() else {
            self.status =
                "сеть ещё инициализируется — подождите пару секунд..."
                    .to_string();
            return;
        };

        if self.active_servers.contains(&name)
            || self.requested_servers.contains(&name)
        {
            self.selected_server = Some(name.clone());
            self.scroll_to_bottom = true;
            self.status = format!("сервер '{}' уже активен", name);
            return;
        }

        self.ensure_nickname_saved();

        let existed = self.storage.find_server(&name).is_some();
        if !existed {
            if let Err(e) = self.storage.ensure_server(&name) {
                self.status = format!("ошибка хранилища: {e:#}");
                return;
            }
            if let Err(e) = self.storage.set_owner(&name, &code) {
                self.status = format!("ошибка сохранения owner: {e:#}");
                return;
            }
        }

        let server = match self.storage.find_server(&name).cloned() {
            Some(s) => s,
            None => {
                self.status = "сервер не найден в хранилище".to_string();
                return;
            }
        };
        let history = self.storage.history(&name);

        self.messages.insert(name.clone(), history.clone());
        self.peers.entry(name.clone()).or_default();
        self.selected_server = Some(name.clone());
        self.requested_servers.insert(name.clone());
        self.scroll_to_bottom = true;
        self.status = format!("создание комнаты '{}'...", name);
        self.copy_short_code_on_next_frame = true;

        if server.last_known_peers.is_empty() {
            self.send_command(UiCommand::CreateRoom {
                server_name: name,
                nickname: self.nickname.clone(),
                owner_id: server.owner_id,
                epoch: server.epoch,
                banned_peers: server.banned_peers,
                history,
            });
        } else {
            self.send_command(UiCommand::JoinRoom {
                server_name: name,
                short_codes: server.last_known_peers,
                nickname: self.nickname.clone(),
                owner_id: server.owner_id,
                epoch: server.epoch,
                banned_peers: server.banned_peers,
                history,
            });
        }
    }

    fn handle_send_server_request(&mut self) {
        let input = self.server_link_input.trim().to_string();
        if input.is_empty() {
            self.status = "вставьте ссылку p2p://server/...".to_string();
            return;
        }
        if self.nickname.trim().is_empty() {
            self.status = "сначала задайте ник".to_string();
            return;
        }

        match InviteLink::parse(&input) {
            Ok(InviteLink::Server { name, owner_id }) => {
                if owner_id == self.local_short_code.clone().unwrap_or_default()
                {
                    self.status =
                        "это ссылка на ваш собственный сервер".to_string();
                    return;
                }

                self.ensure_nickname_saved();
                self.send_command(UiCommand::SendJoinRequest {
                    target_id: owner_id.clone(),
                    kind: RequestKind::Server {
                        server_name: name.clone(),
                    },
                    from_nick: self.nickname.clone(),
                });
                self.status = format!(
                    "заявка на сервер '{}' отправлена владельцу {}",
                    name,
                    short_id(&owner_id)
                );
                self.server_link_input.clear();
            }
            Ok(InviteLink::Friend { .. }) => {
                self.status =
                    "это ссылка в друзья, а не на сервер".to_string();
            }
            Err(e) => {
                self.status = format!("неверная ссылка: {e}");
            }
        }
    }

    fn handle_send_friend_request(&mut self) {
        let input = self.friend_link_input.trim().to_string();
        if input.is_empty() {
            self.status = "вставьте ссылку p2p://friend/...".to_string();
            return;
        }
        if self.nickname.trim().is_empty() {
            self.status = "сначала задайте ник".to_string();
            return;
        }

        let Some(my_id) = self.local_short_code.clone() else {
            self.status =
                "сеть ещё инициализируется — подождите пару секунд..."
                    .to_string();
            return;
        };

        match InviteLink::parse(&input) {
            Ok(InviteLink::Friend { endpoint_id }) => {
                if endpoint_id == my_id {
                    self.status = "нельзя добавить себя в друзья".to_string();
                    return;
                }

                self.ensure_nickname_saved();
                self.send_command(UiCommand::SendJoinRequest {
                    target_id: endpoint_id.clone(),
                    kind: RequestKind::Friend,
                    from_nick: self.nickname.clone(),
                });
                self.status = format!(
                    "заявка в друзья отправлена {}",
                    short_id(&endpoint_id)
                );
                self.friend_link_input.clear();
            }
            Ok(InviteLink::Server { .. }) => {
                self.status =
                    "это ссылка на сервер, а не в друзья".to_string();
            }
            Err(e) => {
                self.status = format!("неверная ссылка: {e}");
            }
        }
    }

    fn handle_respond_request(&mut self, req: PendingRequest, accept: bool) {
        let PendingRequest {
            id,
            kind,
            from_id,
            from_nick,
            ..
        } = req;

        let _ = self.storage.remove_pending_request(&id);

        let my_id = self.local_short_code.clone().unwrap_or_default();
        let epoch_for_reply;

        if accept {
            match &kind {
                RequestKind::Friend => {
                    epoch_for_reply = 0;
                    let _ = self.storage.add_friend(&from_id, &from_nick);
                    if !my_id.is_empty() {
                        let dm_name = dm_room_name(&my_id, &from_id);
                        let _ = self.storage.ensure_server(&dm_name);
                        let _ = self
                            .storage
                            .add_last_known_peer(&dm_name, &from_id);
                        self.connect_to_server_internal(&dm_name);
                        self.selected_server = Some(dm_name);
                    }
                }
                RequestKind::Server { server_name } => {
                    let _ = self.storage.ensure_server(server_name);
                    let _ = self
                        .storage
                        .add_last_known_peer(server_name, &from_id);
                    epoch_for_reply = self.storage.epoch(server_name);
                    if !self.active_servers.contains(server_name)
                        && !self.requested_servers.contains(server_name)
                    {
                        self.connect_to_server_internal(server_name);
                    }
                }
            }
        } else {
            epoch_for_reply = match &kind {
                RequestKind::Server { server_name } => {
                    self.storage.epoch(server_name)
                }
                RequestKind::Friend => 0,
            };
        }

        self.send_command(UiCommand::RespondToRequest {
            target_id: from_id,
            request_id: id,
            kind,
            accept,
            from_nick: self.nickname.clone(),
            epoch: epoch_for_reply,
        });

        if accept {
            self.status = format!("заявка от {} принята", from_nick);
        } else {
            self.status = format!("заявка от {} отклонена", from_nick);
        }
    }

    fn handle_leave_server(&mut self, server_name: &str) {
        // Если мы в голосе этой комнаты — сначала выходим из голоса.
        if self.voice_room.as_deref() == Some(server_name) {
            self.voice_room = None;
            self.voice_peers.remove(server_name);
            if let Some(handle) = &self.audio_handle {
                handle.flags().set_in_voice(false);
            }
            self.send_command(UiCommand::LeaveVoice {
                server_name: server_name.to_string(),
            });
        }

        self.send_command(UiCommand::LeaveRoom {
            server_name: server_name.to_string(),
        });
        let _ = self.storage.remove_server(server_name);
        self.messages.remove(server_name);
        self.peers.remove(server_name);
        self.active_servers.remove(server_name);
        self.requested_servers.remove(server_name);
        if self.selected_server.as_deref() == Some(server_name) {
            self.selected_server = None;
        }
        self.status = format!("покинут сервер '{}'", server_name);
    }

    fn handle_remove_friend(&mut self, friend_id: &str) {
        let _ = self.storage.remove_friend(friend_id);

        if let Some(my_id) = self.local_short_code.clone() {
            let dm_name = dm_room_name(&my_id, friend_id);

            // Если мы в голосе этой лички — выходим.
            if self.voice_room.as_deref() == Some(dm_name.as_str()) {
                self.voice_room = None;
                self.voice_peers.remove(&dm_name);
                if let Some(handle) = &self.audio_handle {
                    handle.flags().set_in_voice(false);
                }
                self.send_command(UiCommand::LeaveVoice {
                    server_name: dm_name.clone(),
                });
            }

            self.send_command(UiCommand::LeaveRoom {
                server_name: dm_name.clone(),
            });
            let _ = self.storage.remove_server(&dm_name);
            self.messages.remove(&dm_name);
            self.peers.remove(&dm_name);
            self.active_servers.remove(&dm_name);
            self.requested_servers.remove(&dm_name);
            if self.selected_server.as_deref() == Some(dm_name.as_str()) {
                self.selected_server = None;
            }
        }

        self.status = format!("друг {} удалён", short_id(friend_id));
    }

    fn handle_kick(&mut self, server_name: &str, target_id: &str) {
        let is_owner = self
            .local_short_code
            .as_ref()
            .map(|code| self.storage.owner_id(server_name) == *code)
            .unwrap_or(false);
        if !is_owner {
            self.status = "только владелец может кикать".to_string();
            return;
        }
        self.send_command(UiCommand::KickPeer {
            server_name: server_name.to_string(),
            target_id: target_id.to_string(),
        });
        self.status = format!("кик {} с '{}'", short_id(target_id), server_name);
    }

    fn handle_send_message(&mut self, server_name: &str, text: &str) {
        let trimmed = text.trim();
        if trimmed.is_empty() {
            return;
        }

        let msg = ChatMessage::new(
            self.local_short_code
                .clone()
                .unwrap_or_else(|| "local".into()),
            self.nickname.clone(),
            trimmed.to_string(),
            MessageKind::Text,
        );

        let cmd = UiCommand::SendMessage {
            server_name: server_name.to_string(),
            message: msg.clone(),
        };

        match self.ui_tx.try_send(cmd) {
            Ok(()) => {
                let list = self
                    .messages
                    .entry(server_name.to_string())
                    .or_default();
                list.push(msg.clone());
                list.sort_by_key(|m| m.timestamp_ms);
                if let Err(e) = self.storage.add_messages(server_name, &[msg]) {
                    warn!("не удалось сохранить сообщение: {e:#}");
                }
                self.scroll_to_bottom = true;
            }
            Err(e) => {
                self.status = format!("не удалось отправить: {e}");
            }
        }
    }

    fn select_server(&mut self, name: String) {
        self.selected_server = Some(name.clone());
        self.scroll_to_bottom = true;

        if !self.active_servers.contains(&name)
            && !self.requested_servers.contains(&name)
        {
            self.connect_to_server_internal(&name);
        }
    }

    // --- Управление голосом ------------------------------------------------

    /// Войти в голосовой чат комнаты. Если уже в голосе другой — выходим
    /// из неё, затем входим в новую.
    fn handle_join_voice(&mut self, server_name: &str) {
        if let Some(current) = self.voice_room.clone() {
            if current != server_name {
                self.send_command(UiCommand::LeaveVoice {
                    server_name: current,
                });
                self.voice_room = None;
            }
        }
        self.voice_room = Some(server_name.to_string());
        self.send_command(UiCommand::JoinVoice {
            server_name: server_name.to_string(),
        });
    }

    /// Выйти из текущего голосового чата.
    fn handle_leave_voice(&mut self) {
        if let Some(room) = self.voice_room.take() {
            if let Some(handle) = &self.audio_handle {
                handle.flags().set_in_voice(false);
            }
            self.send_command(UiCommand::LeaveVoice {
                server_name: room,
            });
        }
    }

    /// Переключить mute микрофона.
    fn toggle_mic_mute(&self) {
        if let Some(handle) = &self.audio_handle {
            let f = handle.flags();
            f.set_mic_muted(!f.is_mic_muted());
        }
    }

    /// Переключить deafen (приём звука).
    fn toggle_deafen(&self) {
        if let Some(handle) = &self.audio_handle {
            let f = handle.flags();
            f.set_deafened(!f.is_deafened());
        }
    }
}/// Имя личной комнаты для двоих: `dm:<min>:<max>`.
fn dm_room_name(a: &str, b: &str) -> String {
    let (lo, hi) = if a < b { (a, b) } else { (b, a) };
    format!("dm:{}:{}", lo, hi)
}

/// Укорачивает длинный ID для показа в UI.
fn short_id(id: &str) -> String {
    if id.len() <= 12 {
        id.to_string()
    } else {
        format!("{}…{}", &id[..8], &id[id.len() - 4..])
    }
}

/// Имя для отображения пира: если `name == id` (Hello ещё не пришёл) —
/// показываем укороченный EndpointId, иначе — ник из Hello.
fn peer_display_name(peer: &PeerInfo) -> String {
    if peer.name == peer.id {
        short_id(&peer.id)
    } else {
        peer.name.clone()
    }
}

/// Форматирует `timestamp_ms` в HH:MM (UTC).
fn format_time_hhmm(timestamp_ms: u64) -> String {
    let total_seconds = timestamp_ms / 1000;
    let hours = (total_seconds / 3600) % 24;
    let minutes = (total_seconds / 60) % 60;
    format!("{:02}:{:02}", hours, minutes)
}

impl MessengerApp {
        fn draw_top_panel(&mut self, ui: &mut egui::Ui) {
        let mut nickname_apply_clicked = false;
        let mut open_settings_clicked = false;

        egui::Panel::top("top_panel").show(ui, |ui| {
            ui.add_space(4.0);

            ui.horizontal(|ui| {
                ui.label("Ник:");
                let response = ui.add(
                    egui::TextEdit::singleline(&mut self.nickname)
                        .desired_width(180.0)
                        .hint_text("ваш ник")
                        .id_salt("nickname_input_top"),
                );
                let enter_pressed = response.lost_focus()
                    && ui.input(|i| i.key_pressed(egui::Key::Enter));
                if ui.small_button("✓").clicked() || enter_pressed {
                    nickname_apply_clicked = true;
                }

                ui.separator();

                if ui.button("⚙ Настройки").clicked() {
                    open_settings_clicked = true;
                }
            });

            ui.add_space(2.0);

            ui.horizontal(|ui| {
                ui.label(
                    egui::RichText::new(&self.status)
                        .italics()
                        .color(egui::Color32::GRAY),
                );
            });

            ui.add_space(4.0);
        });

        if nickname_apply_clicked {
            self.handle_nickname_apply();
        }
        if open_settings_clicked {
            self.show_settings = true;
            // Обновляем список устройств ввода при открытии окна.
            self.available_inputs = list_input_devices();
        }
    }

    fn draw_servers_panel(&mut self, ui: &mut egui::Ui) {
        let my_id = self.local_short_code.clone();
        let servers_snapshot: Vec<SavedServer> =
            self.storage.servers().iter().cloned().collect();
        let friends_snapshot: Vec<SavedFriend> =
            self.storage.friends().iter().cloned().collect();
        let server_requests: Vec<PendingRequest> =
            self.storage.server_requests();
        let friend_requests: Vec<PendingRequest> =
            self.storage.friend_requests();
        let online_counts: HashMap<String, usize> = self
            .peers
            .iter()
            .map(|(k, v)| (k.clone(), v.len()))
            .collect();
        let active_snapshot: HashSet<String> = self.active_servers.clone();
        let selected_snapshot: Option<String> = self.selected_server.clone();

        let mut selected_clicked: Option<String> = None;
        let mut leave_clicked: Option<String> = None;
        let mut friend_clicked: Option<String> = None;
        let mut remove_friend_clicked: Option<String> = None;

        let mut toggle_server_form = false;
        let mut toggle_friend_form = false;
        let mut switch_tab_create = false;
        let mut switch_tab_join = false;
        let mut create_clicked = false;
        let mut send_server_request_clicked = false;
        let mut send_friend_request_clicked = false;
        let mut copy_my_friend_link = false;

        let mut respond_accept: Option<PendingRequest> = None;
        let mut respond_reject: Option<PendingRequest> = None;

        let my_id_for_copy = my_id.clone();

        egui::Panel::left("servers_panel")
            .resizable(true)
            .default_size(240.0)
            .show(ui, |ui| {
                // ======================= СЕРВЕРЫ =======================
                ui.horizontal(|ui| {
                    ui.heading("Серверы");
                    if ui.small_button("+").clicked() {
                        toggle_server_form = true;
                    }
                });
                ui.separator();

                // --- Мини-форма серверов (раскрывается по [+]) ----------
                if self.show_server_add_form {
                    ui.horizontal(|ui| {
                        if ui
                            .selectable_label(
                                self.server_add_tab_create,
                                "Создать",
                            )
                            .clicked()
                        {
                            switch_tab_create = true;
                        }
                        if ui
                            .selectable_label(
                                !self.server_add_tab_create,
                                "Войти по ссылке",
                            )
                            .clicked()
                        {
                            switch_tab_join = true;
                        }
                    });

                    if self.server_add_tab_create {
                        ui.horizontal(|ui| {
                            ui.add(
                                egui::TextEdit::singleline(
                                    &mut self.server_name_input,
                                )
                                .desired_width(130.0)
                                .hint_text("имя")
                                .id_salt("server_name_input_left"),
                            );
                            if ui.button("Создать").clicked() {
                                create_clicked = true;
                            }
                        });
                    } else {
                        ui.add(
                            egui::TextEdit::singleline(
                                &mut self.server_link_input,
                            )
                            .desired_width(210.0)
                            .hint_text("p2p://server/...")
                            .id_salt("server_link_input_left"),
                        );
                        if ui.button("Отправить заявку").clicked() {
                            send_server_request_clicked = true;
                        }
                    }
                    ui.separator();
                }

                // --- Список серверов -----------------------------------
                let normal_servers: Vec<&SavedServer> = servers_snapshot
                    .iter()
                    .filter(|s| !s.name.starts_with("dm:"))
                    .collect();

                if normal_servers.is_empty() {
                    ui.label(
                        egui::RichText::new("пока нет серверов")
                            .italics()
                            .color(egui::Color32::GRAY),
                    );
                } else {
                    egui::ScrollArea::vertical()
                        .id_salt("servers_scroll")
                        .auto_shrink([false, false])
                        .max_height(180.0)
                        .show(ui, |ui| {
                            for server in normal_servers {
                                let is_selected = selected_snapshot.as_deref()
                                    == Some(server.name.as_str());
                                let is_active =
                                    active_snapshot.contains(&server.name);
                                let online = online_counts
                                    .get(&server.name)
                                    .copied()
                                    .unwrap_or(0);
                                let display_online =
                                    if is_active { online + 1 } else { online };

                                ui.horizontal(|ui| {
                                    let (dot, dot_color) = if is_active {
                                        ("●", egui::Color32::LIGHT_GREEN)
                                    } else {
                                        ("○", egui::Color32::DARK_GRAY)
                                    };
                                    ui.label(
                                        egui::RichText::new(dot).color(dot_color),
                                    );

                                    if ui
                                        .selectable_label(
                                            is_selected,
                                            &server.name,
                                        )
                                        .clicked()
                                    {
                                        selected_clicked =
                                            Some(server.name.clone());
                                    }

                                    ui.label(
                                        egui::RichText::new(format!(
                                            "({})",
                                            display_online
                                        ))
                                        .small()
                                        .color(egui::Color32::GRAY),
                                    );

                                    if ui.small_button("✖").clicked() {
                                        leave_clicked =
                                            Some(server.name.clone());
                                    }
                                });
                            }
                        });
                }

                // --- Заявки на сервер ----------------------------------
                if !server_requests.is_empty() {
                    ui.separator();
                    ui.label(
                        egui::RichText::new(format!(
                            "Заявки на сервер ({})",
                            server_requests.len()
                        ))
                        .small()
                        .color(egui::Color32::GRAY),
                    );
                    for req in &server_requests {
                        let server_name = match &req.kind {
                            RequestKind::Server { server_name } => {
                                server_name.clone()
                            }
                            _ => String::new(),
                        };
                        ui.horizontal(|ui| {
                            ui.label(
                                egui::RichText::new(format!(
                                    "{} → {}",
                                    req.from_nick, server_name
                                ))
                                .small(),
                            );
                            if ui.small_button("✓").clicked() {
                                respond_accept = Some(req.clone());
                            }
                            if ui.small_button("✖").clicked() {
                                respond_reject = Some(req.clone());
                            }
                        });
                    }
                }

                ui.separator();
                ui.separator();

                // ======================= ДРУЗЬЯ ========================
                ui.horizontal(|ui| {
                    ui.heading("Друзья");
                    if ui.small_button("+").clicked() {
                        toggle_friend_form = true;
                    }
                });
                ui.separator();

                // --- Мини-форма друзей ---------------------------------
                if self.show_friend_add_form {
                    if ui.button("Моя ссылка в друзья").clicked() {
                        copy_my_friend_link = true;
                    }
                    ui.add(
                        egui::TextEdit::singleline(&mut self.friend_link_input)
                            .desired_width(210.0)
                            .hint_text("p2p://friend/...")
                            .id_salt("friend_link_input_left"),
                    );
                    if ui.button("Добавить").clicked() {
                        send_friend_request_clicked = true;
                    }
                    ui.separator();
                }

                // --- Список друзей -------------------------------------
                if friends_snapshot.is_empty() {
                    ui.label(
                        egui::RichText::new("пока нет друзей")
                            .italics()
                            .color(egui::Color32::GRAY),
                    );
                } else {
                    egui::ScrollArea::vertical()
                        .id_salt("friends_scroll")
                        .auto_shrink([false, false])
                        .max_height(180.0)
                        .show(ui, |ui| {
                            for friend in &friends_snapshot {
                                let dm_name = my_id
                                    .as_deref()
                                    .map(|m| dm_room_name(m, &friend.id));
                                let is_active = dm_name
                                    .as_ref()
                                    .map(|n| active_snapshot.contains(n))
                                    .unwrap_or(false);
                                let is_selected = dm_name
                                    .as_ref()
                                    .map(|n| {
                                        selected_snapshot.as_deref()
                                            == Some(n.as_str())
                                    })
                                    .unwrap_or(false);

                                ui.horizontal(|ui| {
                                    let (dot, dot_color) = if is_active {
                                        ("●", egui::Color32::LIGHT_GREEN)
                                    } else {
                                        ("○", egui::Color32::DARK_GRAY)
                                    };
                                    ui.label(
                                        egui::RichText::new(dot).color(dot_color),
                                    );

                                    let display = if friend.nickname.is_empty() {
                                        short_id(&friend.id)
                                    } else {
                                        friend.nickname.clone()
                                    };

                                    if ui
                                        .selectable_label(is_selected, &display)
                                        .clicked()
                                    {
                                        if let Some(ref n) = dm_name {
                                            friend_clicked = Some(n.clone());
                                        }
                                    }

                                    if ui.small_button("✖").clicked() {
                                        remove_friend_clicked =
                                            Some(friend.id.clone());
                                    }
                                });
                            }
                        });
                }

                // --- Заявки в друзья -----------------------------------
                if !friend_requests.is_empty() {
                    ui.separator();
                    ui.label(
                        egui::RichText::new(format!(
                            "Заявки в друзья ({})",
                            friend_requests.len()
                        ))
                        .small()
                        .color(egui::Color32::GRAY),
                    );
                    for req in &friend_requests {
                        ui.horizontal(|ui| {
                            ui.label(
                                egui::RichText::new(&req.from_nick).small(),
                            );
                            if ui.small_button("✓").clicked() {
                                respond_accept = Some(req.clone());
                            }
                            if ui.small_button("✖").clicked() {
                                respond_reject = Some(req.clone());
                            }
                        });
                    }
                }
            });

        // --- Применение действий ------------------------------------------
        if toggle_server_form {
            self.show_server_add_form = !self.show_server_add_form;
        }
        if toggle_friend_form {
            self.show_friend_add_form = !self.show_friend_add_form;
        }
        if switch_tab_create {
            self.server_add_tab_create = true;
        }
        if switch_tab_join {
            self.server_add_tab_create = false;
        }
        if create_clicked {
            self.handle_create();
        }
        if send_server_request_clicked {
            self.handle_send_server_request();
        }
        if send_friend_request_clicked {
            self.handle_send_friend_request();
        }
        if copy_my_friend_link {
            if let Some(code) = my_id_for_copy.clone() {
                let link = InviteLink::format_friend(&code);
                ui.ctx().copy_text(link);
                self.status =
                    "ссылка в друзья скопирована в буфер обмена".to_string();
            }
        }
        if let Some(req) = respond_accept {
            self.handle_respond_request(req, true);
        }
        if let Some(req) = respond_reject {
            self.handle_respond_request(req, false);
        }
        if let Some(name) = selected_clicked {
            self.select_server(name);
        }
        if let Some(name) = leave_clicked {
            self.handle_leave_server(&name);
        }
        if let Some(dm_name) = friend_clicked {
            self.select_server(dm_name);
        }
        if let Some(friend_id) = remove_friend_clicked {
            self.handle_remove_friend(&friend_id);
        }
    }

    fn draw_central_panel(&mut self, ui: &mut egui::Ui) {
        let mut kick_action: Option<String> = None;
        let mut join_voice_clicked = false;
        let mut leave_voice_clicked = false;
        let mut mute_clicked = false;
        let mut deafen_clicked = false;

        egui::CentralPanel::default().show(ui, |ui| {
            let Some(selected) = self.selected_server.clone() else {
                ui.centered_and_justified(|ui| {
                    ui.label(
                        egui::RichText::new(
                            "Выберите сервер слева или создайте/присоединитесь через [+]",
                        )
                        .italics()
                        .color(egui::Color32::GRAY),
                    );
                });
                return;
            };

            let is_dm = selected.starts_with("dm:");
            let is_active = self.active_servers.contains(&selected);
            let local_code_snapshot = self.local_short_code.clone();
            let owner_id = self.storage.owner_id(&selected);
            let is_owner = !is_dm
                && local_code_snapshot.as_deref() == Some(owner_id.as_str());
            let in_voice_this_room =
                self.voice_room.as_deref() == Some(selected.as_str());
            let voice_peers_snapshot: HashSet<String> = self
                .voice_peers
                .get(&selected)
                .cloned()
                .unwrap_or_default();

            // --- Заголовок + «Пригласить» + кнопки голоса ------------------
            ui.horizontal(|ui| {
                let title = if is_dm {
                    format!("Личный чат: {}", short_id(&selected))
                } else {
                    format!("Сервер: {}", selected)
                };
                ui.label(
                    egui::RichText::new(title)
                        .strong()
                        .color(egui::Color32::LIGHT_BLUE),
                );

                if is_active {
                    ui.label(
                        egui::RichText::new("подключён")
                            .small()
                            .color(egui::Color32::LIGHT_GREEN),
                    );
                } else {
                    ui.label(
                        egui::RichText::new("подключение...")
                            .small()
                            .color(egui::Color32::YELLOW),
                    );
                }

                if !is_dm && is_active && !owner_id.is_empty() {
                    ui.separator();
                    if ui.button("Пригласить").clicked() {
                        let link =
                            InviteLink::format_server(&selected, &owner_id);
                        ui.ctx().copy_text(link);
                        self.status = format!(
                            "приглашение на '{}' скопировано в буфер",
                            selected
                        );
                    }
                }

                if is_active {
                    ui.separator();
                    if in_voice_this_room {
                        if ui.button("Выйти из голоса").clicked() {
                            leave_voice_clicked = true;
                        }
                        if let Some(handle) = &self.audio_handle {
                            let muted = handle.flags().is_mic_muted();
                            let label = if muted {
                                "🔇 Микрофон"
                            } else {
                                "🎤 Микрофон"
                            };
                            if ui.button(label).clicked() {
                                mute_clicked = true;
                            }
                            let deafened = handle.flags().is_deafened();
                            let dlabel = if deafened {
                                "🔇 Звук"
                            } else {
                                "🔊 Звук"
                            };
                            if ui.button(dlabel).clicked() {
                                deafen_clicked = true;
                            }
                        }
                    } else if ui.button("Войти в голос").clicked() {
                        join_voice_clicked = true;
                    }
                }
            });

            // --- Участники (только для серверов) ---------------------------
            if is_active && !is_dm {
                let peers_snapshot: Vec<PeerInfo> = self
                    .peers
                    .get(&selected)
                    .cloned()
                    .unwrap_or_default();

                egui::ScrollArea::vertical()
                    .id_salt("peers_scroll")
                    .max_height(100.0)
                    .auto_shrink([false, true])
                    .show(ui, |ui| {
                        ui.horizontal_wrapped(|ui| {
                            ui.label(
                                egui::RichText::new("Участники:")
                                    .small()
                                    .color(egui::Color32::GRAY),
                            );

                            // 1. Сначала всегда показываем себя.
                            ui.horizontal(|ui| {
                                if is_owner {
                                    ui.label("👑");
                                }
                                if in_voice_this_room {
                                    ui.label("🔊");
                                }
                                ui.label(
                                    egui::RichText::new(&self.nickname).small(),
                                );
                                ui.label(
                                    egui::RichText::new("(вы)")
                                        .small()
                                        .color(egui::Color32::LIGHT_GREEN),
                                );
                            });

                            // 2. Остальные пиры.
                            for peer in &peers_snapshot {
                                let is_self = local_code_snapshot
                                    .as_deref()
                                    == Some(peer.id.as_str());
                                if is_self {
                                    continue;
                                }
                                let is_host = peer.is_host || owner_id == peer.id;
                                let display_name = peer_display_name(peer);
                                let peer_in_voice =
                                    voice_peers_snapshot.contains(&peer.id);

                                ui.horizontal(|ui| {
                                    if is_host {
                                        ui.label("👑");
                                    }
                                    if peer_in_voice {
                                        ui.label("🔊");
                                    }
                                    ui.label(
                                        egui::RichText::new(&display_name).small(),
                                    );
                                    if is_owner {
                                        if ui.small_button("Кик").clicked() {
                                            kick_action = Some(peer.id.clone());
                                        }
                                    }
                                });
                            }
                        });
                    });
                ui.separator();
            }

            // --- Лог чата ---------------------------------------------------
            let messages =
                self.messages.get(&selected).cloned().unwrap_or_default();
            let should_scroll = self.scroll_to_bottom;
            let available_height = ui.available_height() - 40.0;

            egui::ScrollArea::vertical()
                .id_salt("chat_scroll")
                .stick_to_bottom(true)
                .max_height(available_height.max(100.0))
                .auto_shrink([false, false])
                .show(ui, |ui| {
                    for msg in &messages {
                        self.draw_message(ui, msg);
                    }
                    if should_scroll {
                        ui.scroll_to_cursor(Some(egui::Align::BOTTOM));
                    }
                });
            self.scroll_to_bottom = false;

            ui.separator();

            // --- Поле ввода + кнопка «Отправить» ---------------------------
            ui.horizontal(|ui| {
                let text_edit = egui::TextEdit::singleline(&mut self.input_text)
                    .desired_width(ui.available_width() - 90.0)
                    .hint_text(if is_active {
                        "введите сообщение..."
                    } else {
                        "сначала подключитесь к серверу"
                    })
                    .id_salt("chat_input");
                let response = ui.add_enabled(is_active, text_edit);

                let can_send = is_active && !self.input_text.trim().is_empty();
                let enter_pressed = response.lost_focus()
                    && ui.input(|i| i.key_pressed(egui::Key::Enter));
                let send_clicked = ui
                    .add_enabled(can_send, egui::Button::new("Отправить"))
                    .clicked();

                if (send_clicked || enter_pressed) && can_send {
                    let text = std::mem::take(&mut self.input_text);
                    if let Some(server) = self.selected_server.clone() {
                        self.handle_send_message(&server, &text);
                    }
                }

                if is_active && (send_clicked || enter_pressed) {
                    response.request_focus();
                }
            });
        });

        // --- Применение действий --------------------------------------------
        if let Some(peer_id) = kick_action {
            if let Some(server) = self.selected_server.clone() {
                self.handle_kick(&server, &peer_id);
            }
        }
        if join_voice_clicked {
            if let Some(server) = self.selected_server.clone() {
                self.handle_join_voice(&server);
            }
        }
        if leave_voice_clicked {
            self.handle_leave_voice();
        }
        if mute_clicked {
            self.toggle_mic_mute();
        }
        if deafen_clicked {
            self.toggle_deafen();
        }
    }

    fn draw_message(&self, ui: &mut egui::Ui, msg: &ChatMessage) {
        match msg.kind {
            MessageKind::System => {
                ui.label(
                    egui::RichText::new(format!("— {} —", msg.content))
                        .italics()
                        .color(egui::Color32::GRAY),
                );
            }
            MessageKind::Text => {
                ui.horizontal_wrapped(|ui| {
                    ui.label(
                        egui::RichText::new(format_time_hhmm(msg.timestamp_ms))
                            .small()
                            .color(egui::Color32::DARK_GRAY),
                    );
                    ui.label(
                        egui::RichText::new(format!("{}:", msg.sender_name))
                            .strong()
                            .color(egui::Color32::LIGHT_BLUE),
                    );
                    ui.label(&msg.content);
                });
            }
        }
        ui.add_space(2.0);
}
    fn draw_settings_window(&mut self, ctx: &egui::Context) {
        if !self.show_settings {
            return;
        }

        let mut open = self.show_settings;

        egui::Window::new("Настройки")
            .open(&mut open)
            .resizable(false)
            .collapsible(false)
            .default_width(420.0)
            .anchor(egui::Align2::CENTER_CENTER, [0.0, 0.0])
            .show(ctx, |ui| {
                self.draw_settings_body(ui);
            });

        let was_open = self.show_settings;
        self.show_settings = open;

        // При закрытии окна настроек выключаем режим «Прослушать себя».
        if was_open && !self.show_settings {
            if let Some(handle) = &self.audio_handle {
                handle.set_self_monitor(false);
            }
        }
    }

    fn draw_settings_body(&mut self, ui: &mut egui::Ui) {
        // ======================= 1. Внешний вид =========================
        ui.heading("Внешний вид");
        ui.add_space(4.0);

        let mut new_dark = self.dark_theme;
        ui.horizontal(|ui| {
            ui.radio_value(&mut new_dark, true, "Тёмная тема");
            ui.radio_value(&mut new_dark, false, "Светлая тема");
        });
        if new_dark != self.dark_theme {
            self.dark_theme = new_dark;
            if new_dark {
                ui.ctx().set_visuals(egui::Visuals::dark());
            } else {
                ui.ctx().set_visuals(egui::Visuals::light());
            }
            self.theme_applied = true;
            if let Err(e) = self.storage.set_dark_theme(new_dark) {
                warn!("не удалось сохранить тему: {e:#}");
            }
        }

        ui.add_space(8.0);
        ui.separator();

        // ======================= 2. Аудио ===============================
        ui.heading("Аудио");
        ui.add_space(4.0);

        // --- Выбор микрофона ------------------------------------------
        ui.horizontal(|ui| {
            ui.label("Микрофон:");
            let selected_label = self
                .selected_input
                .clone()
                .unwrap_or_else(|| "По умолчанию".to_string());

            egui::ComboBox::from_id_salt("mic_device_combo")
                .selected_text(selected_label)
                .width(260.0)
                .show_ui(ui, |ui| {
                    // Пункт «По умолчанию».
                    let default_selected = self.selected_input.is_none();
                    if ui
                        .selectable_label(default_selected, "По умолчанию")
                        .clicked()
                        && !default_selected
                    {
                        self.selected_input = None;
                        if let Err(e) = self.storage.set_input_device(None) {
                            warn!("не удалось сохранить устройство: {e:#}");
                        }
                        if let Some(handle) = &self.audio_handle {
                            handle.restart_capture(None);
                        }
                    }

                    // Список доступных устройств.
                    let inputs = self.available_inputs.clone();
                    for dev in &inputs {
                        let selected = self.selected_input.as_deref()
                            == Some(dev.as_str());
                        if ui.selectable_label(selected, dev).clicked() && !selected {
                            self.selected_input = Some(dev.clone());
                            if let Err(e) =
                                self.storage.set_input_device(Some(dev.clone()))
                            {
                                warn!("не удалось сохранить устройство: {e:#}");
                            }
                            if let Some(handle) = &self.audio_handle {
                                handle.restart_capture(Some(dev.clone()));
                            }
                        }
                    }
                });
        });

        ui.add_space(6.0);

        // --- Громкость собеседников (0%–200%) -------------------------
        let mut vol = self
            .audio_handle
            .as_ref()
            .map(|h| h.flags().output_volume())
            .unwrap_or_else(|| self.storage.output_volume());

        ui.horizontal(|ui| {
            ui.label("Громкость собеседников:");
            if ui
                .add(
                    egui::Slider::new(&mut vol, 0.0..=2.0)
                        .custom_formatter(|v, _| format!("{:.0}%", v * 100.0))
                        .show_value(true),
                )
                .changed()
            {
                if let Some(handle) = &self.audio_handle {
                    handle.set_output_volume(vol);
                }
                if let Err(e) = self.storage.set_output_volume(vol) {
                    warn!("не удалось сохранить громкость: {e:#}");
                }
            }
        });

        ui.add_space(6.0);
        // --- Усиление микрофона (50%–500%) ----------------------------
        let mut gain = self
            .audio_handle
            .as_ref()
            .map(|h| h.flags().mic_gain())
            .unwrap_or_else(|| self.storage.mic_gain());

        ui.horizontal(|ui| {
            ui.label("Усиление микрофона:");
            if ui
                .add(
                    egui::Slider::new(&mut gain, 0.5..=7.0)
                        .custom_formatter(|v, _| format!("{:.0}%", v * 100.0))
                        .show_value(true),
                )
                .changed()
            {
                if let Some(handle) = &self.audio_handle {
                    handle.set_mic_gain(gain);
                }
                if let Err(e) = self.storage.set_mic_gain(gain) {
                    warn!("не удалось сохранить усиление: {e:#}");
                }
            }
        });

        ui.add_space(6.0);

        // --- Подавление эха -------------------------------------------
        let mut echo_cancel = self
            .audio_handle
            .as_ref()
            .map(|h| h.flags().is_echo_cancel())
            .unwrap_or_else(|| self.storage.echo_cancel());

        if ui
            .checkbox(&mut echo_cancel, "Подавление эха (для работы без наушников)")
            .changed()
        {
            if let Some(handle) = &self.audio_handle {
                handle.set_echo_cancel(echo_cancel);
            }
            if let Err(e) = self.storage.set_echo_cancel(echo_cancel) {
                warn!("не удалось сохранить echo_cancel: {e:#}");
            }
        }

        // --- Порог шумоподавления (Noise Gate) ------------------------
        let mut gate = self
            .audio_handle
            .as_ref()
            .map(|h| h.flags().noise_gate())
            .unwrap_or_else(|| self.storage.noise_gate());

        ui.horizontal(|ui| {
            ui.label("Шумоподавление (Noise Gate):");
            if ui
                .add(
                    egui::Slider::new(&mut gate, 0.0..=0.2)
                        .custom_formatter(|v, _| format!("{:.3}", v))
                        .show_value(true),
                )
                .changed()
            {
                if let Some(handle) = &self.audio_handle {
                    handle.set_noise_gate(gate);
                }
                if let Err(e) = self.storage.set_noise_gate(gate) {
                    warn!("не удалось сохранить noise gate: {e:#}");
                }
            }
        });

        ui.add_space(8.0);
        ui.separator();

        // ======================= 3. Проверка микрофона ==================
        ui.heading("Проверка микрофона");
        ui.add_space(4.0);

        let level = self
            .audio_handle
            .as_ref()
            .map(|h| h.mic_level())
            .unwrap_or(0.0)
            .clamp(0.0, 1.0);

        ui.add(
            egui::ProgressBar::new(level)
                .desired_width(380.0)
                .text(if level < 0.01 {
                    "тишина".to_string()
                } else {
                    format!("{:.0}%", level * 100.0)
                }),
        );

        ui.add_space(6.0);

        let is_self_monitor = self
            .audio_handle
            .as_ref()
            .map(|h| h.flags().is_self_monitor())
            .unwrap_or(false);

        let btn_label = if is_self_monitor {
            "Остановить тест"
        } else {
            "Прослушать себя (Эхо-тест)"
        };

        ui.horizontal(|ui| {
            if ui.button(btn_label).clicked() {
                if let Some(handle) = &self.audio_handle {
                    handle.set_self_monitor(!is_self_monitor);
                } else {
                    self.status =
                        "аудио-движок не инициализирован — тест недоступен"
                            .to_string();
                }
            }
        });

        ui.add_space(2.0);

        ui.label(
            egui::RichText::new(
                "Во время теста ваши кадры с микрофона воспроизводятся локально. \
                 Отключается автоматически при закрытии окна настроек.",
            )
            .small()
            .color(egui::Color32::GRAY),
        );
    }
}
impl eframe::App for MessengerApp {
    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        // 1. Вычитываем все накопленные сетевые события.
        self.drain_network_events();

        // 2. Первичная установка темы (один раз на первом кадре).
        if !self.theme_applied {
            if self.dark_theme {
                ui.ctx().set_visuals(egui::Visuals::dark());
            } else {
                ui.ctx().set_visuals(egui::Visuals::light());
            }
            self.theme_applied = true;
        }

        // 3. Автоматическое копирование short_code (после handle_create).
        if self.copy_short_code_on_next_frame {
            if let Some(code) = self.local_short_code.clone() {
                ui.ctx().copy_text(code);
                self.status =
                    "короткий код скопирован в буфер обмена".to_string();
            }
            self.copy_short_code_on_next_frame = false;
        }

        // 4. Панели в правильном порядке.
        self.draw_top_panel(ui);
        self.draw_servers_panel(ui);
        self.draw_central_panel(ui);

        // 5. Модальное окно настроек (поверх всего).
        self.draw_settings_window(ui.ctx());

        // 6. Периодическая перерисовка.
        ui.ctx()
            .request_repaint_after(Duration::from_millis(100));
    }

    fn on_exit(&mut self) {
        let _ = self.ui_tx.try_send(UiCommand::Shutdown);
    }
}
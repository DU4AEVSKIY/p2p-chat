//! Double E2EE: два независимых контура AEAD (ChaCha20-Poly1305 +
//! AES-256-GCM), храповик с PFS (X25519 ECDH), подписи Ed25519 и
//! Safety Number.
//!
//! Все ключи, кроме публичных, затираются через `zeroize` при удалении
//! или после использования.

use std::collections::HashMap;

use aes_gcm::aead::{Aead, KeyInit};
use aes_gcm::{Aes256Gcm, Nonce as AesNonce};
use chacha20poly1305::{ChaCha20Poly1305, Nonce as ChaChaNonce};
use ed25519_dalek::{Signature, Signer, SigningKey, Verifier, VerifyingKey};
use iroh::EndpointId;
use rand::RngCore;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha512};
use x25519_dalek::{PublicKey, StaticSecret};
use zeroize::{Zeroize, ZeroizeOnDrop};

use crate::models::topic_id_from_server_name;
use iroh_gossip::proto::TopicId;

// ---------------------------------------------------------------------------
// Конвертация ключей Ed25519 → X25519 (RFC 7748)
// ---------------------------------------------------------------------------

/// Преобразует 32-байтный Ed25519 secret key в X25519 `StaticSecret`
/// по RFC 7748: SHA-512 от seed → первые 32 байта с clamping.
pub fn ed25519_secret_to_x25519(secret: &[u8; 32]) -> StaticSecret {
    let mut hasher = Sha512::new();
    hasher.update(secret);
    let hash = hasher.finalize();
    let mut scalar = [0u8; 32];
    scalar.copy_from_slice(&hash[..32]);

    // Clamping по RFC 7748.
    scalar[0] &= 248;
    scalar[31] &= 127;
    scalar[31] |= 64;

    StaticSecret::from(scalar)
}

/// Преобразует `EndpointId` (Ed25519 public key) в X25519 `PublicKey`
/// через ту же конвертацию (public key → Montgomery form).
pub fn endpoint_to_x25519_public(id: &EndpointId) -> anyhow::Result<PublicKey> {
    // EndpointId в iroh — это Ed25519 public key (32 байта).
    let bytes = id.as_bytes();
    if bytes.len() != 32 {
        return Err(anyhow::anyhow!(
            "EndpointId не 32 байта: {}",
            bytes.len()
        ));
    }
    let mut arr = [0u8; 32];
    arr.copy_from_slice(bytes);
    let ed_pub = VerifyingKey::from_bytes(&arr)?;
    let montgomery = ed_pub.to_montgomery();
    Ok(PublicKey::from(montgomery.to_bytes()))
}

// ---------------------------------------------------------------------------
// Двойное AEAD-шифрование
// ---------------------------------------------------------------------------

const NONCE_LEN: usize = 12;

/// Шифрует `plaintext` двумя независимыми AEAD-слоями:
/// 1. Внутренний: ChaCha20-Poly1305 с `inner_key` и случайным nonce1.
/// 2. Внешний: AES-256-GCM с `outer_key` и случайным nonce2.
///
/// Формат результата:
/// `[nonce2 (12) || nonce1 (12) || ciphertext_outer]`
///
/// Внутренний слой уже содержит тег Poly1305, внешний — тег GCM.
pub fn double_encrypt(
    plaintext: &[u8],
    inner_key: &[u8; 32],
    outer_key: &[u8; 32],
) -> anyhow::Result<Vec<u8>> {
    let mut nonce1 = [0u8; NONCE_LEN];
    let mut nonce2 = [0u8; NONCE_LEN];
    rand::thread_rng().fill_bytes(&mut nonce1);
    rand::thread_rng().fill_bytes(&mut nonce2);

    // Слой 1: ChaCha20-Poly1305.
    let chacha = ChaCha20Poly1305::new(inner_key.into());
    let ct1 = chacha
        .encrypt(ChaChaNonce::from_slice(&nonce1), plaintext)
        .map_err(|e| anyhow::anyhow!("chacha encrypt: {e}"))?;

    // Слой 2: AES-256-GCM.
    let aes = Aes256Gcm::new(outer_key.into());
    let ct2 = aes
        .encrypt(AesNonce::from_slice(&nonce2), ct1.as_slice())
        .map_err(|e| anyhow::anyhow!("aes encrypt: {e}"))?;

    let mut out = Vec::with_capacity(NONCE_LEN * 2 + ct2.len());
    out.extend_from_slice(&nonce2);
    out.extend_from_slice(&nonce1);
    out.extend_from_slice(&ct2);
    Ok(out)
}

/// Расшифровывает результат `double_encrypt` в обратном порядке:
/// сначала AES-256-GCM, затем ChaCha20-Poly1305.
pub fn double_decrypt(
    ciphertext: &[u8],
    inner_key: &[u8; 32],
    outer_key: &[u8; 32],
) -> anyhow::Result<Vec<u8>> {
    if ciphertext.len() < NONCE_LEN * 2 + 16 {
        return Err(anyhow::anyhow!("ciphertext слишком короткий"));
    }

    let nonce2 = &ciphertext[..NONCE_LEN];
    let nonce1 = &ciphertext[NONCE_LEN..NONCE_LEN * 2];
    let ct2 = &ciphertext[NONCE_LEN * 2..];

    // Слой 2: AES-256-GCM.
    let aes = Aes256Gcm::new(outer_key.into());
    let ct1 = aes
        .decrypt(AesNonce::from_slice(nonce2), ct2)
        .map_err(|e| anyhow::anyhow!("aes decrypt: {e}"))?;

    // Слой 1: ChaCha20-Poly1305.
    let chacha = ChaCha20Poly1305::new(inner_key.into());
    let pt = chacha
        .decrypt(ChaChaNonce::from_slice(nonce1), ct1.as_slice())
        .map_err(|e| anyhow::anyhow!("chacha decrypt: {e}"))?;

    Ok(pt)
}

// ---------------------------------------------------------------------------
// Double Ratchet с PFS
// ---------------------------------------------------------------------------

const RATCHET_INFO_ROOT: &str = "p2p-messenger/ratchet/root/v1";
const RATCHET_INFO_SEND: &str = "p2p-messenger/ratchet/send/v1";
const RATCHET_INFO_RECV: &str = "p2p-messenger/ratchet/recv/v1";
const RATCHET_INFO_MSG_INNER: &str = "p2p-messenger/msg/inner/v1";
const RATCHET_INFO_MSG_OUTER: &str = "p2p-messenger/msg/outer/v1";

/// Состояние двойного храповика (Double Ratchet).
///
/// Хранит корневой ключ, цепочки отправки/приёма, DH-ключи и кэш
/// пропущенных ключей для сообщений, пришедших не по порядку.
///
/// Сериализуется в Storage (через `serde`), приватные ключи хранятся
/// в байтах и затираются при удалении состояния.
#[derive(Serialize, Deserialize)]
pub struct DoubleRatchetState {
    root_key: [u8; 32],
    send_chain_key: [u8; 32],
    recv_chain_key: [u8; 32],
    dh_self_secret: [u8; 32],
    dh_self_public: [u8; 32],
    dh_remote_public: Option<[u8; 32]>,
    send_n: u32,
    recv_n: u32,
    /// Кэш пропущенных ключей: (remote_public, msg_n) -> inner_key.
    /// Позволяет расшифровать сообщения, пришедшие не по порядку.
    skipped_keys: HashMap<(String, u32), [u8; 32]>,
}

impl Zeroize for DoubleRatchetState {
    fn zeroize(&mut self) {
        self.root_key.zeroize();
        self.send_chain_key.zeroize();
        self.recv_chain_key.zeroize();
        self.dh_self_secret.zeroize();
        self.dh_self_public.zeroize();
        if let Some(mut rp) = self.dh_remote_public.take() {
            rp.zeroize();
        }
        for (_, mut k) in self.skipped_keys.drain() {
            k.zeroize();
        }
    }
}

impl Drop for DoubleRatchetState {
    fn drop(&mut self) {
        self.zeroize();
    }
}

impl DoubleRatchetState {
    /// Создаёт новое состояние из общего секрета (например, после
    /// X25519 DH или из общего пароля).
    pub fn new(shared_secret: [u8; 32]) -> Self {
        let mut rng = rand::thread_rng();
        let mut self_secret = [0u8; 32];
        rng.fill_bytes(&mut self_secret);
        let static_secret = StaticSecret::from(self_secret);
        let self_public = PublicKey::from(&static_secret).to_bytes();

        let chain_key = blake3::derive_key(RATCHET_INFO_SEND, &root_key);
        let send_chain_key = chain_key;
        let recv_chain_key = chain_key;

        Self {
            root_key,
            send_chain_key,
            recv_chain_key,
            dh_self_secret: self_secret,
            dh_self_public: self_public,
            dh_remote_public: None,
            send_n: 0,
            recv_n: 0,
            skipped_keys: HashMap::new(),
        }
    }

    /// Выполняет DH-шаг храповика при получении нового эфемерного
    /// публичного ключа от собеседника.
    fn dh_ratchet(&mut self, remote_public: [u8; 32]) {
    let their_pub = PublicKey::from(remote_public);
    let our_secret = StaticSecret::from(self.dh_self_secret);
    let shared = our_secret.diffie_hellman(&their_pub);

    let mut root_input = Vec::with_capacity(64);
    root_input.extend_from_slice(&self.root_key);
    root_input.extend_from_slice(shared.as_bytes());
    self.root_key = blake3::derive_key(RATCHET_INFO_ROOT, &root_input);
    root_input.zeroize();

    let chain_key = blake3::derive_key(RATCHET_INFO_SEND, &self.root_key);
    self.send_chain_key = chain_key;
    self.recv_chain_key = chain_key;
    self.send_n = 0;
    self.recv_n = 0;
    self.dh_remote_public = Some(remote_public);
}

    /// Выводит одноразовые ключи для сообщения из цепочки отправки
    /// (или приёма) и увеличивает счётчик.
    fn next_message_keys(chain_key: &mut [u8; 32], n: &mut u32) -> ([u8; 32], [u8; 32]) {
        let inner = blake3::derive_key(RATCHET_INFO_MSG_INNER, chain_key);
        let outer = blake3::derive_key(RATCHET_INFO_MSG_OUTER, chain_key);
        *chain_key = blake3::derive_key("p2p-messenger/ratchet/chain/next", chain_key);
        *n += 1;
        (inner, outer)
    }

    /// Шифрует сообщение и возвращает `(ciphertext, ephemeral_public)`.
    ///
    /// Если `dh_remote_public` ещё не установлен (первое сообщение),
    /// используется начальная цепочка `send_chain_key`.
    pub fn encrypt_message(&mut self, plaintext: &[u8]) -> anyhow::Result<(Vec<u8>, [u8; 32], u32)> {
    let n = self.send_n;
    let (mut inner_key, mut outer_key) =
        Self::next_message_keys(&mut self.send_chain_key, &mut self.send_n);
    let ciphertext = double_encrypt(plaintext, &inner_key, &outer_key)?;
    inner_key.zeroize();
    outer_key.zeroize();
    Ok((ciphertext, self.dh_self_public, n))
}

    /// Расшифровывает сообщение.
    ///
    /// `remote_public` — эфемерный публичный ключ отправителя из пакета.
    /// Если он отличается от сохранённого, выполняется DH-шаг.
    /// Если сообщение пришло не по порядку (n < recv_n), ключ ищется
    /// в `skipped_keys`.
    pub fn decrypt_message(
        &mut self,
        ciphertext: &[u8],
        remote_public: [u8; 32],
        msg_n: u32,
    ) -> anyhow::Result<Vec<u8>> {
        // 1. Если remote public изменился — выполняем DH-шаг.
        if self.dh_remote_public.is_none() {
    self.dh_remote_public = Some(remote_public);
} else if self.dh_remote_public != Some(remote_public) {
    self.dh_ratchet(remote_public);
}

        // 2. Если сообщение пришло не по порядку — ищем в skipped_keys.
        if msg_n < self.recv_n {
            let key_str = crate::models::hex_encode(&remote_public);
            if let Some(mut inner_key) = self.skipped_keys.remove(&(key_str, msg_n)) {
                let outer_key = blake3::derive_key(RATCHET_INFO_MSG_OUTER, &inner_key);
                let pt = double_decrypt(ciphertext, &inner_key, &outer_key)?;
                inner_key.zeroize();
                return Ok(pt);
            }
            return Err(anyhow::anyhow!(
                "пропущенный ключ для n={msg_n} не найден"
            ));
        }

        // 3. Сохраняем ключи для пропущенных сообщений (если msg_n > recv_n).
        let key_str = crate::models::hex_encode(&remote_public);
        while self.recv_n < msg_n {
            let (mut inner, mut outer) =
                Self::next_message_keys(&mut self.recv_chain_key, &mut self.recv_n);
            self.skipped_keys.insert((key_str.clone(), self.recv_n - 1), inner);
            inner.zeroize();
            outer.zeroize();
        }

        // 4. Выводим ключи для текущего сообщения.
        let (mut inner_key, mut outer_key) =
            Self::next_message_keys(&mut self.recv_chain_key, &mut self.recv_n);

        let pt = double_decrypt(ciphertext, &inner_key, &outer_key)?;

        inner_key.zeroize();
        outer_key.zeroize();

        Ok(pt)
    }
}// ---------------------------------------------------------------------------
// Ключи серверов
// ---------------------------------------------------------------------------

/// Пара независимых ключей для шифрования комнаты (сервера).
///
/// `secret_topic_id()` вычисляется от `inner_room_key`, поэтому
/// комнату нельзя найти по имени — только зная ключ.
#[derive(Clone, Zeroize, ZeroizeOnDrop)]
pub struct RoomCryptoKeys {
    inner_room_key: [u8; 32],
    outer_room_key: [u8; 32],
}

impl RoomCryptoKeys {
    /// Создаёт новую пару ключей из случайных 32 байт.
    pub fn generate() -> Self {
        let mut inner = [0u8; 32];
        let mut outer = [0u8; 32];
        rand::thread_rng().fill_bytes(&mut inner);
        rand::thread_rng().fill_bytes(&mut outer);
        Self {
            inner_room_key: inner,
            outer_room_key: outer,
        }
    }

    /// Восстанавливает ключи из байт (например, из Storage).
    pub fn from_bytes(inner: [u8; 32], outer: [u8; 32]) -> Self {
        Self {
            inner_room_key: inner,
            outer_room_key: outer,
        }
    }

    pub fn inner_key(&self) -> &[u8; 32] {
        &self.inner_room_key
    }

    pub fn outer_key(&self) -> &[u8; 32] {
        &self.outer_room_key
    }

    /// Вычисляет `TopicId` комнаты, не раскрывая имя сервера.
    /// Использует `inner_room_key` как ключевой материал для blake3.
    pub fn secret_topic_id(&self) -> TopicId {
        let bytes = blake3::derive_key("p2p-messenger/room/topic/v1", &self.inner_room_key);
        TopicId::from_bytes(bytes)
    }
}

// ---------------------------------------------------------------------------
// Цифровые подписи Ed25519
// ---------------------------------------------------------------------------

/// Подписывает `payload` ключом `signing_key`.
pub fn sign_packet(signing_key: &SigningKey, payload: &[u8]) -> Vec<u8> {
    let signature: Signature = signing_key.sign(payload);
    signature.to_bytes().to_vec()
}

/// Проверяет подпись `signature` для `payload` публичным ключом
/// `verifying_key`. Возвращает `Ok(())` при успехе.
pub fn verify_packet(
    verifying_key: &VerifyingKey,
    payload: &[u8],
    signature: &[u8],
) -> anyhow::Result<()> {
    if signature.len() != 64 {
        return Err(anyhow::anyhow!(
            "неверная длина подписи: {}",
            signature.len()
        ));
    }
    let mut sig_bytes = [0u8; 64];
    sig_bytes.copy_from_slice(signature);
    let sig = Signature::from_bytes(&sig_bytes);
    verifying_key
        .verify(payload, &sig)
        .map_err(|e| anyhow::anyhow!("подпись не прошла проверку: {e}"))
}


// Ключи серверов
// ---------------------------------------------------------------------------

/// Пара независимых ключей для шифрования комнаты (сервера).
#[derive(Clone, Zeroize, ZeroizeOnDrop)]
pub struct RoomCryptoKeys {
    inner_room_key: [u8; 32],
    outer_room_key: [u8; 32],
}

impl RoomCryptoKeys {
    /// Создаёт новую пару ключей из случайных 32 байт.
    pub fn generate() -> Self {
        let mut inner = [0u8; 32];
        let mut outer = [0u8; 32];
        rand::thread_rng().fill_bytes(&mut inner);
        rand::thread_rng().fill_bytes(&mut outer);
        Self {
            inner_room_key: inner,
            outer_room_key: outer,
        }
    }

    /// Восстанавливает ключи из байт (например, из Storage).
    pub fn from_bytes(inner: [u8; 32], outer: [u8; 32]) -> Self {
        Self {
            inner_room_key: inner,
            outer_room_key: outer,
        }
    }

    pub fn inner_key(&self) -> &[u8; 32] {
        &self.inner_room_key
    }

    pub fn outer_key(&self) -> &[u8; 32] {
        &self.outer_room_key
    }

    /// Вычисляет `TopicId` комнаты, не раскрывая имя сервера.
    pub fn secret_topic_id(&self) -> TopicId {
        let bytes = blake3::derive_key(
            "p2p-messenger/room/topic/v1",
            &self.inner_room_key,
        );
        TopicId::from_bytes(bytes)
    }
}

// ---------------------------------------------------------------------------
// Общий секрет для личных чатов (X25519 DH)
// ---------------------------------------------------------------------------

/// Выводит общий секрет для DM-чата через X25519 DH.
///
/// `my_secret` — 32-байтный seed Ed25519 (из Storage).
/// `peer_id` — `EndpointId` собеседника (его Ed25519 public key).
///
/// Обе стороны получают одинаковый 32-байтный секрет, потому что
/// `ed25519_secret_to_x25519` и `endpoint_to_x25519_public` согласованы
/// по RFC 7748 (X25519 pub = secret × G, pub_montgomery = pub.to_montgomery()).
pub fn derive_dm_shared_secret(
    my_secret: &[u8; 32],
    peer_id: &EndpointId,
) -> anyhow::Result<[u8; 32]> {
    let my_x25519 = ed25519_secret_to_x25519(my_secret);
    let peer_x25519 = endpoint_to_x25519_public(peer_id)?;
    let shared = my_x25519.diffie_hellman(&peer_x25519);
    Ok(*shared.as_bytes())
}

// ---------------------------------------------------------------------------
// Цифровые подписи Ed25519
// ---------------------------------------------------------------------------

/// Подписывает `payload` ключом `secret` (32-байтный seed Ed25519).
pub fn sign_packet(secret: &[u8; 32], payload: &[u8]) -> Vec<u8> {
    let signing_key = SigningKey::from_bytes(secret);
    let signature = signing_key.sign(payload);
    signature.to_bytes().to_vec()
}

/// Проверяет подпись `sig` для `payload` публичным ключом `peer_id`.
///
/// Возвращает `true`, если подпись валидна.
pub fn verify_packet(peer_id: &EndpointId, payload: &[u8], sig: &[u8]) -> bool {
    if sig.len() != 64 {
        return false;
    }
    let pub_bytes = peer_id.as_bytes();
    if pub_bytes.len() != 32 {
        return false;
    }
    let mut pk = [0u8; 32];
    pk.copy_from_slice(pub_bytes);

    let verifying_key = match VerifyingKey::from_bytes(&pk) {
        Ok(v) => v,
        Err(_) => return false,
    };

    let mut sig_bytes = [0u8; 64];
    sig_bytes.copy_from_slice(sig);
    let signature = Signature::from_bytes(&sig_bytes);

    verifying_key.verify(payload, &signature).is_ok()
}

// ---------------------------------------------------------------------------
// Safety Number (12-значный код сверки)
// ---------------------------------------------------------------------------

/// Вычисляет 12-значный Safety Number из двух `EndpointId`.
///
/// Идентификаторы сортируются (чтобы обе стороны получили одинаковый
/// код), затем хэшируются через blake3. Первые 6 байт хэша
/// преобразуются в 12 десятичных цифр.
pub fn safety_number(my_id: &EndpointId, peer_id: &EndpointId) -> String {
    let a = my_id.as_bytes();
    let b = peer_id.as_bytes();
    let (lo, hi) = if a <= b { (a, b) } else { (b, a) };

    let mut hasher = blake3::Hasher::new();
    hasher.update(b"p2p-messenger/safety-number/v1");
    hasher.update(lo);
    hasher.update(hi);
    let hash = hasher.finalize();

    let bytes = hash.as_bytes();
    let mut digits = String::with_capacity(12);
    for &byte in &bytes[..6] {
        digits.push_str(&format!("{:02}", byte % 100));
    }
    digits
}

// ---------------------------------------------------------------------------
// Дополнительный метод DoubleRatchetState::rotate_dh
// ---------------------------------------------------------------------------

impl DoubleRatchetState {
    /// Инициирует DH-шаг храповика со стороны отправителя.
    ///
    /// Генерирует новую пару DH-ключей, обновляет `root_key`, `send_chain_key`
    /// и `recv_chain_key` (unified), сбрасывает счётчики. Возвращает новый
    /// `dh_self_public`, который нужно включить в следующее сообщение, чтобы
    /// собеседник выполнил свой DH-шаг.
    pub fn rotate_dh(&mut self) -> [u8; 32] {
        let mut new_secret = [0u8; 32];
        rand::thread_rng().fill_bytes(&mut new_secret);
        let new_static = StaticSecret::from(new_secret);
        self.dh_self_secret = new_secret;
        self.dh_self_public = PublicKey::from(&new_static).to_bytes();

        if let Some(remote_pub) = self.dh_remote_public {
            let shared =
                new_static.diffie_hellman(&PublicKey::from(remote_pub));
            let mut input = Vec::with_capacity(64);
            input.extend_from_slice(&self.root_key);
            input.extend_from_slice(shared.as_bytes());
            self.root_key = blake3::derive_key(RATCHET_INFO_ROOT, &input);
            input.zeroize();

            let chain_key =
                blake3::derive_key(RATCHET_INFO_SEND, &self.root_key);
            self.send_chain_key = chain_key;
            self.recv_chain_key = chain_key;
            self.send_n = 0;
            self.recv_n = 0;
        }

        self.dh_self_public
    }
}

// ---------------------------------------------------------------------------
// Тесты
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    fn make_endpoint_id(secret: &[u8; 32]) -> EndpointId {
        let signing = SigningKey::from_bytes(secret);
        let pub_bytes = signing.verifying_key().to_bytes();
        EndpointId::from_bytes(&pub_bytes)
    }

    // --- Double AEAD -------------------------------------------------------

    #[test]
    fn double_encrypt_roundtrip() {
        let inner = [1u8; 32];
        let outer = [2u8; 32];
        let pt = b"hello double e2ee";

        let ct = double_encrypt(pt, &inner, &outer).unwrap();
        let back = double_decrypt(&ct, &inner, &outer).unwrap();
        assert_eq!(back, pt);
    }

    #[test]
    fn double_encrypt_detects_tampering() {
        let inner = [3u8; 32];
        let outer = [4u8; 32];
        let ct = double_encrypt(b"secret", &inner, &outer).unwrap();

        let mut tampered = ct.clone();
        tampered[20] ^= 0xFF;
        assert!(double_decrypt(&tampered, &inner, &outer).is_err());
    }

    #[test]
    fn double_encrypt_wrong_key_fails() {
        let inner = [5u8; 32];
        let outer = [6u8; 32];
        let ct = double_encrypt(b"secret", &inner, &outer).unwrap();

        let wrong_inner = [7u8; 32];
        assert!(double_decrypt(&ct, &wrong_inner, &outer).is_err());

        let wrong_outer = [8u8; 32];
        assert!(double_decrypt(&ct, &inner, &wrong_outer).is_err());
    }

    // --- Ratchet -----------------------------------------------------------

    #[test]
    fn ratchet_single_message() {
        let shared = [42u8; 32];
        let mut alice = DoubleRatchetState::new(shared);
        let mut bob = DoubleRatchetState::new(shared);

        let (ct, pub_key, n) = alice.encrypt_message(b"hello").unwrap();
        assert_eq!(n, 0);
        let pt = bob.decrypt_message(&ct, pub_key, n).unwrap();
        assert_eq!(pt, b"hello");
    }

    #[test]
    fn ratchet_bidirectional_20_messages() {
        let shared = [7u8; 32];
        let mut alice = DoubleRatchetState::new(shared);
        let mut bob = DoubleRatchetState::new(shared);

        for i in 0..10 {
            let a_msg = format!("alice-{i}");
            let (ct, pub_key, n) = alice.encrypt_message(a_msg.as_bytes()).unwrap();
            let pt = bob.decrypt_message(&ct, pub_key, n).unwrap();
            assert_eq!(pt, a_msg.as_bytes());

            let b_msg = format!("bob-{i}");
            let (ct, pub_key, n) = bob.encrypt_message(b_msg.as_bytes()).unwrap();
            let pt = alice.decrypt_message(&ct, pub_key, n).unwrap();
            assert_eq!(pt, b_msg.as_bytes());
        }
    }

    #[test]
    fn ratchet_out_of_order() {
        let shared = [99u8; 32];
        let mut alice = DoubleRatchetState::new(shared);
        let mut bob = DoubleRatchetState::new(shared);

        let (ct0, pub_key, n0) = alice.encrypt_message(b"msg0").unwrap();
        let (ct1, _, n1) = alice.encrypt_message(b"msg1").unwrap();
        let (ct2, _, n2) = alice.encrypt_message(b"msg2").unwrap();

        // Bob получает msg2 первым, затем msg0, затем msg1.
        let pt2 = bob.decrypt_message(&ct2, pub_key, n2).unwrap();
        assert_eq!(pt2, b"msg2");

        let pt0 = bob.decrypt_message(&ct0, pub_key, n0).unwrap();
        assert_eq!(pt0, b"msg0");

        let pt1 = bob.decrypt_message(&ct1, pub_key, n1).unwrap();
        assert_eq!(pt1, b"msg1");
    }

    #[test]
    fn ratchet_dh_step() {
        let shared = [55u8; 32];
        let mut alice = DoubleRatchetState::new(shared);
        let mut bob = DoubleRatchetState::new(shared);

        // Обмен первыми сообщениями — dh_remote заполнен на обеих сторонах.
        let (ct, pub_key, n) = alice.encrypt_message(b"hello").unwrap();
        bob.decrypt_message(&ct, pub_key, n).unwrap();

        let (ct, pub_key, n) = bob.encrypt_message(b"hi").unwrap();
        alice.decrypt_message(&ct, pub_key, n).unwrap();

        // Bob инициирует DH-ratchet: новая пара DH-ключей → новые цепочки.
        let bob_new_pub = bob.rotate_dh();
        let (ct, pub_key, n) = bob.encrypt_message(b"after ratchet").unwrap();
        assert_eq!(pub_key, bob_new_pub);

        // Alice при получении видит новый bob_pub → DH-ratchet.
        let pt = alice.decrypt_message(&ct, pub_key, n).unwrap();
        assert_eq!(pt, b"after ratchet");

        // Alice отвечает уже в пост-ratchet состоянии.
        let (ct, pub_key, n) = alice.encrypt_message(b"back").unwrap();
        let pt = bob.decrypt_message(&ct, pub_key, n).unwrap();
        assert_eq!(pt, b"back");
    }

    // --- Подписи Ed25519 ---------------------------------------------------

    #[test]
    fn sign_and_verify() {
        let secret = [1u8; 32];
        let peer_id = make_endpoint_id(&secret);

        let payload = b"packet data";
        let sig = sign_packet(&secret, payload);
        assert_eq!(sig.len(), 64);
        assert!(verify_packet(&peer_id, payload, &sig));
    }

    #[test]
    fn verify_tampered_signature_fails() {
        let secret = [2u8; 32];
        let peer_id = make_endpoint_id(&secret);

        let payload = b"data";
        let mut sig = sign_packet(&secret, payload);
        sig[0] ^= 0xFF;
        assert!(!verify_packet(&peer_id, payload, &sig));
    }

    #[test]
    fn verify_tampered_payload_fails() {
        let secret = [3u8; 32];
        let peer_id = make_endpoint_id(&secret);

        let sig = sign_packet(&secret, b"original");
        assert!(!verify_packet(&peer_id, b"modified", &sig));
    }

    // --- Safety Number -----------------------------------------------------

    #[test]
    fn safety_number_is_deterministic_and_order_independent() {
        let a = make_endpoint_id(&[1u8; 32]);
        let b = make_endpoint_id(&[2u8; 32]);

        let n1 = safety_number(&a, &b);
        let n2 = safety_number(&b, &a);
        assert_eq!(n1, n2);
        assert_eq!(n1.len(), 12);
        assert!(n1.chars().all(|c| c.is_ascii_digit()));
    }

    #[test]
    fn safety_number_differs_for_different_peers() {
        let a = make_endpoint_id(&[1u8; 32]);
        let b = make_endpoint_id(&[2u8; 32]);
        let c = make_endpoint_id(&[3u8; 32]);

        let n_ab = safety_number(&a, &b);
        let n_ac = safety_number(&a, &c);
        assert_ne!(n_ab, n_ac);
    }

    // --- RoomCryptoKeys ----------------------------------------------------

    #[test]
    fn room_crypto_keys_topic_is_deterministic() {
        let keys = RoomCryptoKeys::generate();
        let t1 = keys.secret_topic_id();
        let t2 = keys.secret_topic_id();
        assert_eq!(t1, t2);
    }

    #[test]
    fn room_crypto_keys_topic_differs_for_different_keys() {
        let k1 = RoomCryptoKeys::generate();
        let k2 = RoomCryptoKeys::generate();
        assert_ne!(k1.secret_topic_id(), k2.secret_topic_id());
    }

    // --- X25519 конверсия --------------------------------------------------

    #[test]
    fn ed25519_to_x25519_deterministic() {
        let secret = [7u8; 32];
        let x1 = ed25519_secret_to_x25519(&secret);
        let x2 = ed25519_secret_to_x25519(&secret);
        assert_eq!(
            PublicKey::from(&x1).to_bytes(),
            PublicKey::from(&x2).to_bytes()
        );
    }

    #[test]
    fn derive_dm_shared_secret_symmetrical() {
        let alice_secret = [1u8; 32];
        let bob_secret = [2u8; 32];

        let bob_id = make_endpoint_id(&bob_secret);
        let alice_id = make_endpoint_id(&alice_secret);

        let s_alice = derive_dm_shared_secret(&alice_secret, &bob_id).unwrap();
        let s_bob = derive_dm_shared_secret(&bob_secret, &alice_id).unwrap();

        assert_eq!(s_alice, s_bob);
    }
}
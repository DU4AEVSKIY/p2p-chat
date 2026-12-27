use std::collections::HashMap;

use aes_gcm::aead::{Aead, KeyInit};
use aes_gcm::{Aes256Gcm, Nonce as AesNonce};
use chacha20poly1305::{ChaCha20Poly1305, Nonce as ChaChaNonce};
use ed25519_dalek::{Signature, Signer, SigningKey, Verifier, VerifyingKey};
use iroh::EndpointId;
use iroh_gossip::proto::TopicId;
use rand::RngCore;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha512};
use x25519_dalek::{PublicKey, StaticSecret};
use zeroize::{Zeroize, ZeroizeOnDrop};

pub fn ed25519_secret_to_x25519(secret: &[u8; 32]) -> StaticSecret {
    let mut hasher = Sha512::new();
    hasher.update(secret);
    let hash = hasher.finalize();
    let mut scalar = [0u8; 32];
    scalar.copy_from_slice(&hash[..32]);

    scalar[0] &= 248;
    scalar[31] &= 127;
    scalar[31] |= 64;

    StaticSecret::from(scalar)
}

pub fn endpoint_to_x25519_public(id: &EndpointId) -> anyhow::Result<PublicKey> {
    let bytes = id.as_bytes();
    if bytes.len() != 32 {
        return Err(anyhow::anyhow!("EndpointId не 32 байта: {}", bytes.len()));
    }
    let mut arr = [0u8; 32];
    arr.copy_from_slice(bytes);
    let ed_pub = VerifyingKey::from_bytes(&arr)?;
    let montgomery = ed_pub.to_montgomery();
    Ok(PublicKey::from(montgomery.to_bytes()))
}

const NONCE_LEN: usize = 12;

pub fn double_encrypt(
    plaintext: &[u8],
    inner_key: &[u8; 32],
    outer_key: &[u8; 32],
) -> anyhow::Result<Vec<u8>> {
    let mut nonce1 = [0u8; NONCE_LEN];
    let mut nonce2 = [0u8; NONCE_LEN];
    rand::thread_rng().fill_bytes(&mut nonce1);
    rand::thread_rng().fill_bytes(&mut nonce2);

    let chacha = ChaCha20Poly1305::new(inner_key.into());
    let ct1 = chacha
        .encrypt(ChaChaNonce::from_slice(&nonce1), plaintext)
        .map_err(|e| anyhow::anyhow!("chacha encrypt: {e}"))?;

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

    let aes = Aes256Gcm::new(outer_key.into());
    let ct1 = aes
        .decrypt(AesNonce::from_slice(nonce2), ct2)
        .map_err(|e| anyhow::anyhow!("aes decrypt: {e}"))?;

    let chacha = ChaCha20Poly1305::new(inner_key.into());
    let pt = chacha
        .decrypt(ChaChaNonce::from_slice(nonce1), ct1.as_slice())
        .map_err(|e| anyhow::anyhow!("chacha decrypt: {e}"))?;

    Ok(pt)
}
const RATCHET_INFO_ROOT: &str = "p2p-messenger/ratchet/root/v1";
const RATCHET_INFO_SEND: &str = "p2p-messenger/ratchet/send/v1";
const RATCHET_INFO_MSG_INNER: &str = "p2p-messenger/msg/inner/v1";
const RATCHET_INFO_MSG_OUTER: &str = "p2p-messenger/msg/outer/v1";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DoubleRatchetState {
    root_key: [u8; 32],
    send_chain_key: [u8; 32],
    recv_chain_key: [u8; 32],
    dh_self_secret: [u8; 32],
    dh_self_public: [u8; 32],
    dh_remote_public: Option<[u8; 32]>,
    send_n: u32,
    recv_n: u32,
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
    pub fn new(shared_secret: [u8; 32]) -> Self {
        let mut rng = rand::thread_rng();
        let mut self_secret = [0u8; 32];
        rng.fill_bytes(&mut self_secret);
        let static_secret = StaticSecret::from(self_secret);
        let self_public = PublicKey::from(&static_secret).to_bytes();

        let root_key = blake3::derive_key(RATCHET_INFO_ROOT, &shared_secret);
        let chain_key = blake3::derive_key(RATCHET_INFO_SEND, &root_key);

        Self {
            root_key,
            send_chain_key: chain_key,
            recv_chain_key: chain_key,
            dh_self_secret: self_secret,
            dh_self_public: self_public,
            dh_remote_public: None,
            send_n: 0,
            recv_n: 0,
            skipped_keys: HashMap::new(),
        }
    }

    pub fn rotate_dh(&mut self) -> [u8; 32] {
        let mut new_secret = [0u8; 32];
        rand::thread_rng().fill_bytes(&mut new_secret);
        let new_static = StaticSecret::from(new_secret);
        self.dh_self_secret = new_secret;
        self.dh_self_public = PublicKey::from(&new_static).to_bytes();

        if let Some(remote_pub) = self.dh_remote_public {
            let shared = new_static.diffie_hellman(&PublicKey::from(remote_pub));
            let mut input = Vec::with_capacity(64);
            input.extend_from_slice(&self.root_key);
            input.extend_from_slice(shared.as_bytes());
            self.root_key = blake3::derive_key(RATCHET_INFO_ROOT, &input);
            input.zeroize();

            let chain_key = blake3::derive_key(RATCHET_INFO_SEND, &self.root_key);
            self.send_chain_key = chain_key;
            self.recv_chain_key = chain_key;
            self.send_n = 0;
            self.recv_n = 0;
        }

        self.dh_self_public
    }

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

    fn next_message_keys(chain_key: &mut [u8; 32], n: &mut u32) -> ([u8; 32], [u8; 32]) {
        let inner = blake3::derive_key(RATCHET_INFO_MSG_INNER, chain_key);
        let outer = blake3::derive_key(RATCHET_INFO_MSG_OUTER, chain_key);
        *chain_key = blake3::derive_key("p2p-messenger/ratchet/chain/next", chain_key);
        *n += 1;
        (inner, outer)
    }

    pub fn encrypt_message(&mut self, plaintext: &[u8]) -> anyhow::Result<(Vec<u8>, [u8; 32], u32)> {
        let n = self.send_n;
        let (mut inner_key, mut outer_key) =
            Self::next_message_keys(&mut self.send_chain_key, &mut self.send_n);
        let ciphertext = double_encrypt(plaintext, &inner_key, &outer_key)?;
        inner_key.zeroize();
        outer_key.zeroize();
        Ok((ciphertext, self.dh_self_public, n))
    }

    pub fn decrypt_message(
        &mut self,
        ciphertext: &[u8],
        remote_public: [u8; 32],
        msg_n: u32,
    ) -> anyhow::Result<Vec<u8>> {
        if self.dh_remote_public.is_none() {
            self.dh_remote_public = Some(remote_public);
        } else if self.dh_remote_public != Some(remote_public) {
            self.dh_ratchet(remote_public);
        }

        if msg_n < self.recv_n {
            let key_str = crate::models::hex_encode(&remote_public);
            if let Some(mut inner_key) = self.skipped_keys.remove(&(key_str, msg_n)) {
                let outer_key = blake3::derive_key(RATCHET_INFO_MSG_OUTER, &inner_key);
                let pt = double_decrypt(ciphertext, &inner_key, &outer_key)?;
                inner_key.zeroize();
                return Ok(pt);
            }
            return Err(anyhow::anyhow!("пропущенный ключ для n={msg_n} не найден"));
        }

        let key_str = crate::models::hex_encode(&remote_public);
        while self.recv_n < msg_n {
            let (mut inner, mut outer) =
                Self::next_message_keys(&mut self.recv_chain_key, &mut self.recv_n);
            self.skipped_keys.insert((key_str.clone(), self.recv_n - 1), inner);
            inner.zeroize();
            outer.zeroize();
        }

        let (mut inner_key, mut outer_key) =
            Self::next_message_keys(&mut self.recv_chain_key, &mut self.recv_n);
        let pt = double_decrypt(ciphertext, &inner_key, &outer_key)?;
        inner_key.zeroize();
        outer_key.zeroize();

        Ok(pt)
    }
}
#[derive(Debug, Clone, Zeroize, ZeroizeOnDrop)]
pub struct RoomCryptoKeys {
    inner_room_key: [u8; 32],
    outer_room_key: [u8; 32],
}

impl RoomCryptoKeys {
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

    pub fn inner_hex(&self) -> String {
        crate::models::hex_encode(&self.inner_room_key)
    }

    pub fn outer_hex(&self) -> String {
        crate::models::hex_encode(&self.outer_room_key)
    }

    pub fn from_hex(inner_hex: &str, outer_hex: &str) -> anyhow::Result<Self> {
        let in_vec = crate::models::hex_decode(inner_hex).map_err(|e| anyhow::anyhow!(e))?;
        let out_vec = crate::models::hex_decode(outer_hex).map_err(|e| anyhow::anyhow!(e))?;
        if in_vec.len() != 32 || out_vec.len() != 32 {
            return Err(anyhow::anyhow!("ключи комнаты должны быть 32 байта"));
        }
        let mut inner = [0u8; 32];
        let mut outer = [0u8; 32];
        inner.copy_from_slice(&in_vec);
        outer.copy_from_slice(&out_vec);
        Ok(Self {
            inner_room_key: inner,
            outer_room_key: outer,
        })
    }

    pub fn secret_topic_id(&self) -> TopicId {
        let bytes = blake3::derive_key("p2p-messenger/room/topic/v1", &self.inner_room_key);
        TopicId::from_bytes(bytes)
    }
}

pub fn derive_dm_shared_secret(
    my_secret: &[u8; 32],
    peer_id: &EndpointId,
) -> anyhow::Result<[u8; 32]> {
    let my_x25519 = ed25519_secret_to_x25519(my_secret);
    let peer_x25519 = endpoint_to_x25519_public(peer_id)?;
    let shared = my_x25519.diffie_hellman(&peer_x25519);
    Ok(*shared.as_bytes())
}

pub fn sign_packet(secret: &[u8; 32], payload: &[u8]) -> Vec<u8> {
    let signing_key = SigningKey::from_bytes(secret);
    let signature = signing_key.sign(payload);
    signature.to_bytes().to_vec()
}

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

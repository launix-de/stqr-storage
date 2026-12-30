// SPDX-License-Identifier: GPL-3.0-only
use super::*;
use openssl::{
    derive::Deriver,
    hash::MessageDigest,
    pkcs5::pbkdf2_hmac,
    pkey::{Id, PKey},
    rand::rand_bytes,
    sign::Signer,
    symm::{decrypt_aead, encrypt_aead, Cipher},
};
use zeroize::Zeroizing;
pub(crate) const BLOCK: u64 = 4096;
pub(crate) const FRAME: u64 = BLOCK + 28;
pub(crate) type Key = Zeroizing<[u8; 32]>;

pub(crate) fn random() -> Result<Id16> {
    let mut id = [0; 16];
    rand_bytes(&mut id)?;
    Ok(id)
}

fn mac(key: &[u8], parts: &[&[u8]]) -> Result<Key> {
    let pkey = PKey::hmac(key)?;
    let mut signer = Signer::new(MessageDigest::sha256(), &pkey)?;
    for p in parts {
        signer.update(p)?;
    }
    let mut result = Key::default();
    signer.sign(result.as_mut())?;
    Ok(result)
}

pub(crate) struct Credential {
    material: Zeroizing<[u8; 64]>,
    salt: String,
}
impl Credential {
    pub fn derive(password: &str, salt: &str) -> Result<Self> {
        let salt_bytes = hex::decode(salt)?;
        if salt_bytes.len() != 16 || password.is_empty() {
            return Err(Error::Protocol);
        }
        let mut material = Zeroizing::new([0; 64]);
        pbkdf2_hmac(
            password.as_bytes(),
            &[b"STQR public credential v1\0".as_slice(), &salt_bytes].concat(),
            200_000,
            MessageDigest::sha256(),
            material.as_mut(),
        )?;
        Ok(Self {
            material,
            salt: salt.into(),
        })
    }
    pub fn sign(&self, user: &str, salt: &str, nonce: &str) -> Result<String> {
        if self.salt != salt || nonce.len() != 64 || !nonce.bytes().all(|c| c.is_ascii_hexdigit()) {
            return Err(Error::Protocol);
        }
        let key = PKey::private_key_from_raw_bytes(&self.material[..32], Id::ED25519)?;
        let msg = format!("challenge=STQR auth v1\0{user}\0{nonce}");
        let sig = Signer::new_without_digest(&key)?.sign_oneshot_to_vec(msg.as_bytes())?;
        Ok(format!("STQR {user}:{nonce}:{}", hex::encode(sig)))
    }
    pub fn open(&self, packed: &str, public: &str) -> Result<Key> {
        let frame = hex::decode(packed)?;
        let key = PKey::private_key_from_raw_bytes(&self.material[32..], Id::X25519)?;
        let recipient = key.raw_public_key()?;
        let sign = PKey::private_key_from_raw_bytes(&self.material[..32], Id::ED25519)?;
        if public
            != format!(
                "stqr-pk1:{}:{}:{}",
                self.salt,
                hex::encode(sign.raw_public_key()?),
                hex::encode(&recipient)
            )
            || frame.len() != 93
            || frame[0] != 1
        {
            return Err(Error::Protocol);
        }
        let peer = PKey::public_key_from_raw_bytes(&frame[1..33], Id::X25519)?;
        let mut derive = Deriver::new(&key)?;
        derive.set_peer(&peer)?;
        let secret = Zeroizing::new(derive.derive_to_vec()?);
        // RFC 5869 with empty salt and a single SHA-256 output block.
        let prk = mac(&[0; 32], &[&secret])?;
        let kek = mac(
            &*prk,
            &[
                b"STQR sealed credential v1\0",
                &frame[1..33],
                &recipient,
                &[1],
            ],
        )?;
        let clear = Zeroizing::new(decrypt_aead(
            Cipher::aes_256_gcm(),
            &*kek,
            Some(&frame[33..45]),
            &frame[..33],
            &frame[45..77],
            &frame[77..],
        )?);
        let mut out = Key::default();
        out.copy_from_slice(&clear);
        Ok(out)
    }
}

pub(crate) fn permute(key: &Key, mut id: ObjectId, inverse: bool) -> Result<ObjectId> {
    let round_key = mac(&**key, &[b"STQR id v1"])?;
    for j in 0..8 {
        if inverse {
            id.rotate_left(16)
        }
        let hash = mac(
            &*round_key,
            &[
                b"STQR id round v1",
                &[if inverse { 7 - j } else { j }],
                &id[16..],
            ],
        )?;
        for i in 0..16 {
            id[i] ^= hash[i]
        }
        if !inverse {
            id.rotate_left(16)
        }
    }
    Ok(id)
}

fn aad(id: &ObjectId, index: u64) -> [u8; 55] {
    let mut a = [0; 55];
    a[..15].copy_from_slice(b"STQR object v1\0");
    a[15..47].copy_from_slice(id);
    a[47..].copy_from_slice(&index.to_le_bytes());
    a
}
pub(crate) fn plain_len(n: u64) -> Result<u64> {
    let tail = n % FRAME;
    if n == 0 || tail > 0 && (tail < 28 || tail == 28 && n != 28) {
        return Err(Error::Protocol);
    }
    Ok(n / FRAME * BLOCK + tail.saturating_sub(28))
}
pub(crate) fn wire_len(n: u64) -> Result<u64> {
    n.checked_add(n.div_ceil(BLOCK).max(1) * 28)
        .ok_or(Error::Range)
}
pub(crate) fn encrypt(k: &Key, id: &ObjectId, first: u64, data: &[u8]) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    for i in 0..data.len().div_ceil(BLOCK as usize).max(1) {
        let start = i * BLOCK as usize;
        let mut nonce = [0; 12];
        rand_bytes(&mut nonce)?;
        let mut tag = [0; 16];
        let bytes = encrypt_aead(
            Cipher::aes_256_gcm(),
            &**k,
            Some(&nonce),
            &aad(id, first + i as u64),
            &data[start..data.len().min(start + BLOCK as usize)],
            &mut tag,
        )?;
        out.extend(nonce);
        out.extend(bytes);
        out.extend(tag);
    }
    Ok(out)
}
pub(crate) fn decrypt(k: &Key, id: &ObjectId, first: u64, data: &[u8]) -> Result<Vec<u8>> {
    plain_len(data.len() as u64)?;
    let mut out = Vec::with_capacity(data.len());
    for (i, f) in data.chunks(FRAME as usize).enumerate() {
        let end = f.len() - 16;
        out.extend(decrypt_aead(
            Cipher::aes_256_gcm(),
            &**k,
            Some(&f[..12]),
            &aad(id, first + i as u64),
            &f[12..end],
            &f[end..],
        )?);
    }
    Ok(out)
}

#[test]
fn frames_bind_key_object_and_offset() -> Result<()> {
    let k = Key::default();
    let id = [7; 32];
    assert_eq!(permute(&k, permute(&k, id, false)?, true)?, id);
    for n in [0, 1, BLOCK - 1, BLOCK, BLOCK + 1] {
        let data = vec![10; n as usize];
        let mut raw = encrypt(&k, &id, 5, &data)?;
        assert_eq!(wire_len(n)?, raw.len() as u64);
        assert_eq!(plain_len(raw.len() as u64)?, n);
        assert_eq!(decrypt(&k, &id, 5, &raw)?, data);
        assert!(decrypt(&k, &[8; 32], 5, &raw).is_err());
        assert!(decrypt(&k, &id, 6, &raw).is_err());
        assert!(decrypt(&Zeroizing::new([1; 32]), &id, 5, &raw).is_err());
        raw[0] ^= 1;
        assert!(decrypt(&k, &id, 5, &raw).is_err());
    }
    assert!(plain_len(FRAME + 28).is_err());
    Ok(())
}

//! The opt-in `codec-aes-gcm` feature: a payload codec that encrypts with AES-256-GCM.

use std::fmt;

use aes_gcm::{
    Aes256Gcm,
    aead::{Aead, Generate, KeyInit, Nonce, Payload},
};

use crate::{
    Error,
    domain::{CodecError, PayloadCodec},
};

const NAME: &str = "aes-256-gcm";
const NONCE_LENGTH: usize = 12;
const MAX_KEY_ID_LENGTH: usize = u8::MAX as usize;

/// Encrypts payloads with AES-256-GCM under a named key, so a payload altered in the database
/// fails to decrypt instead of reaching a handler. Each payload stores the id of the key that
/// encrypted it: rotate by making a new key current and keeping the old one with
/// [`with_previous_key`](AesGcm::with_previous_key) until its jobs are gone.
pub struct AesGcm {
    current: NamedKey,
    previous: Vec<NamedKey>,
}

struct NamedKey {
    id: String,
    cipher: Aes256Gcm,
}

impl NamedKey {
    fn new(id: impl Into<String>, key: &[u8]) -> Result<Self, Error> {
        let id = id.into();
        if id.is_empty() || id.len() > MAX_KEY_ID_LENGTH {
            return Err(Error::InvalidOption {
                option: "aes-gcm key id",
                rule: "must be 1 to 255 bytes long",
            });
        }
        let cipher = Aes256Gcm::new_from_slice(key).map_err(|_| Error::InvalidOption {
            option: "aes-gcm key",
            rule: "must be 32 bytes long",
        })?;
        Ok(Self { id, cipher })
    }
}

impl AesGcm {
    /// Encrypts with the 32-byte `key`, stored with each payload as `key_id`.
    pub fn new(key_id: impl Into<String>, key: &[u8]) -> Result<Self, Error> {
        Ok(Self {
            current: NamedKey::new(key_id, key)?,
            previous: Vec::new(),
        })
    }

    /// The same codec, also able to decrypt payloads an earlier key encrypted.
    pub fn with_previous_key(
        mut self,
        key_id: impl Into<String>,
        key: &[u8],
    ) -> Result<Self, Error> {
        self.previous.push(NamedKey::new(key_id, key)?);
        Ok(self)
    }

    fn key(&self, id: &[u8]) -> Option<&NamedKey> {
        std::iter::once(&self.current)
            .chain(&self.previous)
            .find(|key| key.id.as_bytes() == id)
    }
}

impl PayloadCodec for AesGcm {
    fn name(&self) -> &str {
        NAME
    }

    // Layout: key id length (1 byte), key id, nonce, ciphertext. The key id is authenticated
    // too, so it cannot be swapped for another.
    fn encode(&self, bytes: &[u8]) -> Result<Vec<u8>, CodecError> {
        let key = &self.current;
        let nonce = Nonce::<Aes256Gcm>::try_generate().map_err(CodecError::failed)?;
        let sealed = key
            .cipher
            .encrypt(
                &nonce,
                Payload {
                    msg: bytes,
                    aad: key.id.as_bytes(),
                },
            )
            .map_err(|_| CodecError::failed("AES-GCM encryption failed"))?;
        let id_length = [key.id.len() as u8];
        Ok([&id_length[..], key.id.as_bytes(), &nonce, &sealed].concat())
    }

    fn decode(&self, bytes: &[u8]) -> Result<Vec<u8>, CodecError> {
        let (&id_length, rest) = bytes.split_first().ok_or_else(truncated)?;
        let (id, rest) = rest
            .split_at_checked(id_length.into())
            .ok_or_else(truncated)?;
        let (nonce, sealed) = rest.split_at_checked(NONCE_LENGTH).ok_or_else(truncated)?;
        let key = self
            .key(id)
            .ok_or_else(|| CodecError::UnknownKey(String::from_utf8_lossy(id).into_owned()))?;
        let nonce = Nonce::<Aes256Gcm>::try_from(nonce).map_err(|_| truncated())?;
        key.cipher
            .decrypt(
                &nonce,
                Payload {
                    msg: sealed,
                    aad: id,
                },
            )
            .map_err(|_| CodecError::failed("the payload failed AES-GCM authentication"))
    }
}

impl fmt::Debug for AesGcm {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let previous: Vec<&str> = self.previous.iter().map(|key| key.id.as_str()).collect();
        formatter
            .debug_struct("AesGcm")
            .field("current", &self.current.id)
            .field("previous", &previous)
            .finish_non_exhaustive()
    }
}

fn truncated() -> CodecError {
    CodecError::failed("the encrypted payload is truncated")
}

#[cfg(test)]
mod tests {
    use super::*;

    const KEY: [u8; 32] = [7; 32];
    const OTHER_KEY: [u8; 32] = [9; 32];
    const SECRET: &[u8] = b"ana@example.com";

    fn codec() -> AesGcm {
        AesGcm::new("2026-12", &KEY).unwrap()
    }

    #[test]
    fn bytes_round_trip_and_never_show_in_the_stored_bytes() {
        let sealed = codec().encode(SECRET).unwrap();
        assert!(!sealed.windows(SECRET.len()).any(|window| window == SECRET));
        assert_eq!(codec().decode(&sealed).unwrap(), SECRET);
    }

    #[test]
    fn each_encoding_draws_a_fresh_nonce() {
        assert_ne!(
            codec().encode(SECRET).unwrap(),
            codec().encode(SECRET).unwrap()
        );
    }

    #[test]
    fn an_altered_payload_fails_authentication() {
        let mut sealed = codec().encode(SECRET).unwrap();
        let last = sealed.len() - 1;
        sealed[last] ^= 1;
        assert!(matches!(
            codec().decode(&sealed),
            Err(CodecError::Failed(_))
        ));
    }

    #[test]
    fn a_swapped_key_id_fails_authentication() {
        let rotated = AesGcm::new("2027-01", &KEY).unwrap();
        let mut sealed = codec().encode(SECRET).unwrap();
        sealed[1..8].copy_from_slice(b"2027-01");
        assert!(matches!(
            rotated.decode(&sealed),
            Err(CodecError::Failed(_))
        ));
    }

    #[test]
    fn a_previous_key_still_decrypts_what_it_encrypted() {
        let sealed = codec().encode(SECRET).unwrap();
        let rotated = AesGcm::new("2027-01", &OTHER_KEY)
            .unwrap()
            .with_previous_key("2026-12", &KEY)
            .unwrap();
        assert_eq!(rotated.decode(&sealed).unwrap(), SECRET);
    }

    #[test]
    fn a_payload_under_a_key_the_codec_lacks_names_that_key() {
        let sealed = codec().encode(SECRET).unwrap();
        let rotated = AesGcm::new("2027-01", &OTHER_KEY).unwrap();
        assert!(matches!(
            rotated.decode(&sealed),
            Err(CodecError::UnknownKey(id)) if id == "2026-12"
        ));
    }

    #[test]
    fn truncated_bytes_are_refused() {
        let sealed = codec().encode(SECRET).unwrap();
        for length in [0, 1, 8, 8 + NONCE_LENGTH] {
            assert!(matches!(
                codec().decode(&sealed[..length]),
                Err(CodecError::Failed(_))
            ));
        }
    }

    #[test]
    fn keys_and_key_ids_are_checked() {
        assert!(matches!(
            AesGcm::new("k", &[0; 16]),
            Err(Error::InvalidOption {
                option: "aes-gcm key",
                ..
            })
        ));
        assert!(matches!(
            AesGcm::new("", &KEY),
            Err(Error::InvalidOption {
                option: "aes-gcm key id",
                ..
            })
        ));
        assert!(matches!(
            AesGcm::new("k".repeat(256), &KEY),
            Err(Error::InvalidOption {
                option: "aes-gcm key id",
                ..
            })
        ));
    }

    #[test]
    fn debug_shows_key_ids_and_never_keys() {
        let debug = format!("{:?}", codec());
        assert!(debug.contains("2026-12"));
        assert!(!debug.contains("cipher"));
    }
}

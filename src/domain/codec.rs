//! Payload codecs: what a typed queue does to a payload's bytes before storing them and after
//! reading them back, such as compressing or encrypting them. The column stays `jsonb`, so an
//! encoded payload is stored as an envelope naming its codec.

use std::{error::Error as StdError, fmt, sync::Arc};

use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};

use super::engines::text_encoding;
use crate::Error;

const CODEC_KEY: &str = "$codec";
const PAYLOAD_KEY: &str = "payload";
const CHAIN_SEPARATOR: &str = "+";

/// Turns a payload's bytes into the bytes stored, and back. Set on a queue with
/// [`TypedQueue::with_codec`](crate::TypedQueue::with_codec); chain two with
/// [`then`](PayloadCodec::then).
pub trait PayloadCodec: Send + Sync {
    /// The name stored beside every payload this codec encoded. Decoding refuses a payload
    /// stored under another name.
    fn name(&self) -> &str;

    /// The bytes to store for `bytes`.
    fn encode(&self, bytes: &[u8]) -> Result<Vec<u8>, CodecError>;

    /// The bytes `encode` was given, from the bytes it returned.
    fn decode(&self, bytes: &[u8]) -> Result<Vec<u8>, CodecError>;

    /// This codec followed by `next`: encoding runs this one first, decoding runs `next` first.
    /// Compress before encrypting, since encrypted bytes do not compress.
    fn then<C: PayloadCodec>(self, next: C) -> Chain<Self, C>
    where
        Self: Sized,
    {
        Chain::new(self, next)
    }
}

/// Why a payload could not be encoded or decoded.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum CodecError {
    /// The stored payload is not an envelope, so no codec encoded it.
    #[error("the payload was not encoded by a codec")]
    NotEncoded,
    /// The stored payload was encoded by another codec.
    #[error("the payload was encoded by `{found}`, not `{expected}`")]
    WrongCodec {
        /// The name of the queue's codec.
        expected: String,
        /// The name stored with the payload.
        found: String,
    },
    /// The payload was encrypted with a key the codec does not hold.
    #[error("the payload was encrypted with the unknown key `{0}`")]
    UnknownKey(String),
    /// The codec failed: corrupt bytes, a payload that fails authentication, ...
    #[error("payload codec failed: {0}")]
    Failed(Box<dyn StdError + Send + Sync>),
}

impl CodecError {
    /// A failure of the codec itself, carrying its cause.
    pub fn failed(cause: impl Into<Box<dyn StdError + Send + Sync>>) -> Self {
        Self::Failed(cause.into())
    }
}

/// Two codecs run one after the other, from [`PayloadCodec::then`]. Its name joins theirs with
/// `+`, such as `zstd+aes-256-gcm`.
#[derive(Debug, Clone)]
pub struct Chain<A, B> {
    first: A,
    second: B,
    name: String,
}

impl<A: PayloadCodec, B: PayloadCodec> Chain<A, B> {
    fn new(first: A, second: B) -> Self {
        let name = [first.name(), second.name()].join(CHAIN_SEPARATOR);
        Self {
            first,
            second,
            name,
        }
    }
}

impl<A: PayloadCodec, B: PayloadCodec> PayloadCodec for Chain<A, B> {
    fn name(&self) -> &str {
        &self.name
    }

    fn encode(&self, bytes: &[u8]) -> Result<Vec<u8>, CodecError> {
        self.second.encode(&self.first.encode(bytes)?)
    }

    fn decode(&self, bytes: &[u8]) -> Result<Vec<u8>, CodecError> {
        self.first.decode(&self.second.decode(bytes)?)
    }
}

// How a typed queue turns its `T` into the stored JSON: plain serde, or serde then a codec
// whose bytes go into an envelope.
#[derive(Clone, Default)]
pub(crate) struct PayloadFormat {
    codec: Option<Arc<dyn PayloadCodec>>,
}

impl PayloadFormat {
    pub(crate) fn encoded(codec: impl PayloadCodec + 'static) -> Self {
        Self {
            codec: Some(Arc::new(codec)),
        }
    }

    pub(crate) fn encode<T: Serialize + ?Sized>(&self, data: &T) -> Result<Value, Error> {
        let Some(codec) = &self.codec else {
            return serde_json::to_value(data).map_err(Error::Payload);
        };
        let bytes = serde_json::to_vec(data).map_err(Error::Payload)?;
        let stored = codec.encode(&bytes)?;
        Ok(json!({CODEC_KEY: codec.name(), PAYLOAD_KEY: text_encoding::encode(&stored)}))
    }

    pub(crate) fn decode<T: DeserializeOwned>(&self, data: &Value) -> Result<T, Error> {
        let Some(codec) = &self.codec else {
            return T::deserialize(data).map_err(Error::Payload);
        };
        let (name, stored) = envelope(data).ok_or(CodecError::NotEncoded)?;
        if name != codec.name() {
            return Err(CodecError::WrongCodec {
                expected: codec.name().to_owned(),
                found: name.to_owned(),
            }
            .into());
        }
        let bytes = codec.decode(&text_encoding::decode(stored)?)?;
        serde_json::from_slice(&bytes).map_err(Error::Payload)
    }
}

impl fmt::Debug for PayloadFormat {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let codec = self.codec.as_ref().map(|codec| codec.name());
        formatter
            .debug_struct("PayloadFormat")
            .field("codec", &codec)
            .finish()
    }
}

fn envelope(data: &Value) -> Option<(&str, &str)> {
    let name = data.get(CODEC_KEY)?.as_str()?;
    let stored = data.get(PAYLOAD_KEY)?.as_str()?;
    Some((name, stored))
}

#[cfg(test)]
mod tests {
    use serde::Deserialize;

    use super::*;

    // Stands in for a real codec: reverses the bytes, so encoded output differs from its input.
    struct Reverse;

    impl PayloadCodec for Reverse {
        fn name(&self) -> &str {
            "reverse"
        }

        fn encode(&self, bytes: &[u8]) -> Result<Vec<u8>, CodecError> {
            Ok(bytes.iter().rev().copied().collect())
        }

        fn decode(&self, bytes: &[u8]) -> Result<Vec<u8>, CodecError> {
            self.encode(bytes)
        }
    }

    // Appends a marker byte on encode and checks it on decode, so the order of a chain shows.
    struct Mark(u8, &'static str);

    impl PayloadCodec for Mark {
        fn name(&self) -> &str {
            self.1
        }

        fn encode(&self, bytes: &[u8]) -> Result<Vec<u8>, CodecError> {
            Ok([bytes, &[self.0]].concat())
        }

        fn decode(&self, bytes: &[u8]) -> Result<Vec<u8>, CodecError> {
            match bytes.split_last() {
                Some((last, rest)) if *last == self.0 => Ok(rest.to_vec()),
                _ => Err(CodecError::failed("marker missing")),
            }
        }
    }

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Email {
        to: String,
    }

    fn email() -> Email {
        Email {
            to: "ana@example.com".into(),
        }
    }

    #[test]
    fn without_a_codec_the_payload_is_the_plain_json() {
        let format = PayloadFormat::default();
        let stored = format.encode(&email()).unwrap();
        assert_eq!(stored, json!({"to": "ana@example.com"}));
        assert_eq!(
            format.decode::<Email>(&stored).unwrap(),
            email()
        );
    }

    #[test]
    fn an_encoded_payload_is_an_envelope_naming_its_codec() {
        let stored = PayloadFormat::encoded(Reverse)
            .encode(&email())
            .unwrap();
        assert_eq!(stored[CODEC_KEY], "reverse");
        assert!(stored[PAYLOAD_KEY].is_string());
        assert!(!stored.to_string().contains("ana@example.com"));
    }

    #[test]
    fn an_encoded_payload_reads_back_through_the_same_codec() {
        let format = PayloadFormat::encoded(Reverse);
        let stored = format.encode(&email()).unwrap();
        assert_eq!(
            format.decode::<Email>(&stored).unwrap(),
            email()
        );
    }

    #[test]
    fn a_plain_payload_is_refused_by_a_queue_with_a_codec() {
        let read = PayloadFormat::encoded(Reverse).decode::<Email>(&json!({"to": "x"}));
        assert!(matches!(
            read,
            Err(Error::Codec(CodecError::NotEncoded))
        ));
    }

    #[test]
    fn a_payload_encoded_by_another_codec_is_refused() {
        let stored = PayloadFormat::encoded(Mark(1, "mark"))
            .encode(&email())
            .unwrap();
        let read = PayloadFormat::encoded(Reverse).decode::<Email>(&stored);
        assert!(matches!(
            read,
            Err(Error::Codec(CodecError::WrongCodec { expected, found }))
                if expected == "reverse" && found == "mark"
        ));
    }

    #[test]
    fn an_envelope_with_a_payload_that_is_not_base64_is_refused() {
        let stored = json!({CODEC_KEY: "reverse", PAYLOAD_KEY: "not base64!"});
        let read = PayloadFormat::encoded(Reverse).decode::<Email>(&stored);
        assert!(matches!(
            read,
            Err(Error::Codec(CodecError::Failed(_)))
        ));
    }

    #[test]
    fn a_chain_is_named_after_its_codecs_in_order() {
        assert_eq!(
            Mark(1, "zstd").then(Mark(2, "aes")).name(),
            "zstd+aes"
        );
    }

    #[test]
    fn a_chain_encodes_first_to_last_and_decodes_last_to_first() {
        let chain = Mark(1, "one").then(Mark(2, "two"));
        let stored = chain.encode(b"x").unwrap();
        assert_eq!(stored, b"x\x01\x02");
        assert_eq!(chain.decode(&stored).unwrap(), b"x");
    }
}

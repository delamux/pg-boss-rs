//! The opt-in `codec-zstd` feature: a payload codec that compresses with zstd.

use crate::{
    Error,
    domain::{CodecError, PayloadCodec},
};

const NAME: &str = "zstd";

/// Compresses payloads with zstd, at level 3 by default. Worth it for payloads of a few
/// kilobytes and up; small ones can come out larger.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Zstd {
    level: i32,
}

impl Default for Zstd {
    fn default() -> Self {
        Self {
            level: zstd::DEFAULT_COMPRESSION_LEVEL,
        }
    }
}

impl Zstd {
    /// Compression at `level`, from 1 (fastest) to 22 (smallest); negative levels trade size
    /// for speed.
    pub fn with_level(level: i32) -> Result<Self, Error> {
        if !zstd::compression_level_range().contains(&level) {
            return Err(Error::InvalidOption {
                option: "zstd level",
                rule: "must be a level zstd supports",
            });
        }
        Ok(Self { level })
    }
}

impl PayloadCodec for Zstd {
    fn name(&self) -> &str {
        NAME
    }

    fn encode(&self, bytes: &[u8]) -> Result<Vec<u8>, CodecError> {
        zstd::encode_all(bytes, self.level).map_err(CodecError::failed)
    }

    fn decode(&self, bytes: &[u8]) -> Result<Vec<u8>, CodecError> {
        zstd::decode_all(bytes).map_err(CodecError::failed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn repetitive() -> Vec<u8> {
        br#"{"line":"the same order line"}"#.repeat(200)
    }

    #[test]
    fn bytes_round_trip() {
        let codec = Zstd::default();
        assert_eq!(
            codec.decode(&codec.encode(&repetitive()).unwrap()).unwrap(),
            repetitive()
        );
    }

    #[test]
    fn repetitive_payloads_shrink() {
        let compressed = Zstd::default().encode(&repetitive()).unwrap();
        assert!(compressed.len() * 10 < repetitive().len());
    }

    #[test]
    fn bytes_zstd_did_not_write_are_refused() {
        assert!(matches!(
            Zstd::default().decode(b"plain text"),
            Err(CodecError::Failed(_))
        ));
    }

    #[test]
    fn a_level_outside_zstd_range_is_refused() {
        assert!(matches!(
            Zstd::with_level(99),
            Err(Error::InvalidOption { .. })
        ));
        assert!(Zstd::with_level(19).is_ok());
    }
}

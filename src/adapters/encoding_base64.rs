//! Bytes as text for JSON columns, on the `base64` crate: standard alphabet with padding.

use base64::{Engine, engine::general_purpose::STANDARD};

use crate::domain::CodecError;

pub(crate) fn encode(bytes: &[u8]) -> String {
    STANDARD.encode(bytes)
}

pub(crate) fn decode(text: &str) -> Result<Vec<u8>, CodecError> {
    STANDARD.decode(text).map_err(CodecError::failed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bytes_round_trip_through_text() {
        let bytes = [0, 1, 254, 255];
        assert_eq!(decode(&encode(&bytes)).unwrap(), bytes);
    }

    #[test]
    fn text_outside_the_alphabet_is_refused() {
        assert!(matches!(
            decode("not base64!"),
            Err(CodecError::Failed(_))
        ));
    }
}

//! The randomness adapter: uniform draws taken from the random bits of a v4 UUID, the source the
//! crate already depends on for job ids.

use uuid::Uuid;

/// A uniform draw in `0..upper`; `0` when `upper` is `0`.
pub(crate) fn below(upper: u32) -> u32 {
    match upper {
        0 => 0,
        _ => u32::try_from(Uuid::new_v4().as_u128() % u128::from(upper)).unwrap_or_default(),
    }
}

/// 32 random lowercase hex digits, usable inside an identifier.
pub(crate) fn token() -> String {
    Uuid::new_v4().simple().to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_token_is_32_lowercase_hex_digits() {
        let token = token();
        assert_eq!(token.len(), 32);
        assert!(
            token
                .chars()
                .all(|c| c.is_ascii_digit() || c.is_ascii_lowercase())
        );
        assert_ne!(token, super::token());
    }

    #[test]
    fn a_draw_stays_below_its_bound() {
        assert!((0..1_000).all(|_| below(7) < 7));
        assert_eq!(below(1), 0);
    }

    #[test]
    fn a_draw_below_zero_is_zero() {
        assert_eq!(below(0), 0);
    }
}

use std::{error::Error, fmt};

/// Wraps a handler error to fail the jobs for good: they skip the retries they have left and move
/// to their dead letter queue, if they have one. Found anywhere in the error's `source()` chain,
/// so wrapping it again keeps it permanent. Its message is the wrapped error's.
#[derive(Debug)]
pub struct Permanent(Box<dyn Error + Send + Sync>);

impl Permanent {
    /// Marks `error` (any error, or a message) as permanent.
    pub fn new(error: impl Into<Box<dyn Error + Send + Sync>>) -> Self {
        Self(error.into())
    }

    /// The wrapped error.
    pub fn into_inner(self) -> Box<dyn Error + Send + Sync> {
        self.0
    }
}

impl fmt::Display for Permanent {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

impl Error for Permanent {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(self.0.as_ref())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_the_message_of_the_error_it_wraps() {
        assert_eq!(
            Permanent::new("card declined").to_string(),
            "card declined"
        );
    }
}

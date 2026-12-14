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

pub(crate) fn is_permanent(error: &(dyn Error + 'static)) -> bool {
    std::iter::successors(Some(error), |&error| error.source()).any(|error| error.is::<Permanent>())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug)]
    struct Wrapper(Permanent);

    impl fmt::Display for Wrapper {
        fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(formatter, "while charging: {}", self.0)
        }
    }

    impl Error for Wrapper {
        fn source(&self) -> Option<&(dyn Error + 'static)> {
            Some(&self.0)
        }
    }

    #[test]
    fn keeps_the_message_of_the_error_it_wraps() {
        assert_eq!(
            Permanent::new("card declined").to_string(),
            "card declined"
        );
    }

    #[test]
    fn is_found_at_the_top_of_an_error() {
        let error: Box<dyn Error + Send + Sync> = Permanent::new("card declined").into();
        assert!(is_permanent(error.as_ref()));
    }

    #[test]
    fn is_found_anywhere_in_the_source_chain() {
        let error: Box<dyn Error + Send + Sync> =
            Box::new(Wrapper(Permanent::new("card declined")));
        assert!(is_permanent(error.as_ref()));
    }

    #[test]
    fn other_errors_are_not_permanent() {
        let error: Box<dyn Error + Send + Sync> = "timeout".into();
        assert!(!is_permanent(error.as_ref()));
    }
}

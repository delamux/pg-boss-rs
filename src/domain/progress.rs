//! How far a running job has come, kept under the `progress` key of its output.

use serde::{Deserialize, Serialize};

use crate::Error;

/// The output key a running job's progress is stored under; settling the job replaces the output.
pub(crate) const PROGRESS_KEY: &str = "progress";

/// How far a running job has come: a fraction from 0 to 1 and an optional message such as
/// `"step 2 of 5"`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "StoredProgress")]
pub struct Progress {
    fraction: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    message: Option<String>,
}

#[derive(Deserialize)]
struct StoredProgress {
    fraction: f64,
    #[serde(default)]
    message: Option<String>,
}

impl Progress {
    /// Progress at `fraction`, which must be a number from 0 to 1.
    pub fn new(fraction: f64) -> Result<Self, Error> {
        if !(0.0..=1.0).contains(&fraction) {
            return Err(Error::InvalidOption {
                option: "progress",
                rule: "must be a fraction from 0 to 1",
            });
        }
        Ok(Self {
            fraction,
            message: None,
        })
    }

    /// The same progress with a message saying what the job is doing.
    pub fn with_message(self, message: impl Into<String>) -> Self {
        Self {
            message: Some(message.into()),
            ..self
        }
    }

    /// How far the job has come, from 0 to 1.
    pub fn fraction(&self) -> f64 {
        self.fraction
    }

    /// What the job said it is doing.
    pub fn message(&self) -> Option<&str> {
        self.message.as_deref()
    }
}

impl TryFrom<StoredProgress> for Progress {
    type Error = Error;

    fn try_from(stored: StoredProgress) -> Result<Self, Error> {
        let progress = Self::new(stored.fraction)?;
        Ok(Self {
            message: stored.message,
            ..progress
        })
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn accepts_a_fraction_from_zero_to_one() {
        assert!(
            [0.0, 0.4, 1.0]
                .into_iter()
                .all(|fraction| Progress::new(fraction).is_ok())
        );
    }

    #[test]
    fn refuses_a_fraction_outside_zero_to_one_or_not_a_number() {
        let refused = [-0.1, 1.1, f64::NAN, f64::INFINITY]
            .into_iter()
            .map(Progress::new);
        assert!(
            refused.into_iter().all(|progress| matches!(
                progress,
                Err(Error::InvalidOption {
                    option: "progress",
                    ..
                })
            ))
        );
    }

    #[test]
    fn is_stored_as_its_fraction_and_message() {
        let progress = Progress::new(0.4).unwrap().with_message("step 2");
        assert_eq!(
            serde_json::to_value(&progress).unwrap(),
            json!({"fraction": 0.4, "message": "step 2"})
        );
        assert_eq!(
            serde_json::to_value(Progress::new(1.0).unwrap()).unwrap(),
            json!({"fraction": 1.0})
        );
    }

    #[test]
    fn reads_back_what_it_stored_and_refuses_a_fraction_out_of_range() {
        let stored = json!({"fraction": 0.4, "message": "step 2"});
        let progress: Progress = serde_json::from_value(stored).unwrap();
        assert_eq!(progress.fraction(), 0.4);
        assert_eq!(progress.message(), Some("step 2"));
        assert!(serde_json::from_value::<Progress>(json!({"fraction": 2})).is_err());
    }
}

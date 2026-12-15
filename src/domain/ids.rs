//! Identifiers as value objects: each kind of id has its own type, so a job id cannot be passed
//! where a worker id is expected. All of them are UUIDs underneath, the representation pg-boss
//! stores.

use std::{fmt, str::FromStr};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Text that is not a UUID, so no id of any kind.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParseIdError {
    text: String,
}

impl fmt::Display for ParseIdError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "not a UUID: {}", self.text)
    }
}

impl std::error::Error for ParseIdError {}

macro_rules! id_type {
    ($(#[$doc:meta])* $name:ident) => {
        $(#[$doc])*
        #[derive(
            Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize,
        )]
        #[serde(transparent)]
        pub struct $name(Uuid);

        impl $name {
            /// A new random id (UUID version 4), the kind pg-boss generates.
            pub fn random() -> Self {
                Self(Uuid::new_v4())
            }

            /// The all-zero id, which no row ever has.
            pub const fn nil() -> Self {
                Self(Uuid::nil())
            }

            /// Wraps a UUID.
            pub const fn from_uuid(uuid: Uuid) -> Self {
                Self(uuid)
            }

            /// The UUID underneath.
            pub const fn as_uuid(&self) -> &Uuid {
                &self.0
            }

            /// The UUID underneath, by value.
            pub const fn into_uuid(self) -> Uuid {
                self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                fmt::Display::fmt(&self.0, f)
            }
        }

        impl FromStr for $name {
            type Err = ParseIdError;

            /// Reads a UUID in any of its usual forms, such as the hyphenated one.
            fn from_str(text: &str) -> Result<Self, Self::Err> {
                Uuid::from_str(text).map(Self).map_err(|_| ParseIdError {
                    text: text.to_string(),
                })
            }
        }

        impl From<Uuid> for $name {
            fn from(uuid: Uuid) -> Self {
                Self(uuid)
            }
        }

        impl From<$name> for Uuid {
            fn from(id: $name) -> Self {
                id.0
            }
        }

        impl AsRef<Uuid> for $name {
            fn as_ref(&self) -> &Uuid {
                &self.0
            }
        }
    };
}

id_type!(
    /// A job's id.
    JobId
);
id_type!(
    /// A worker's id: the id [`crate::PgBoss::work`] returns for the workers of one call, and
    /// the id of each worker loop it runs (see [`crate::WipData`]).
    WorkerId
);
id_type!(
    /// A client instance's id, as the instance table and [`crate::PgBoss::instance_id`] report it.
    InstanceId
);
id_type!(
    /// A persisted warning's row id.
    WarningId
);
id_type!(
    /// A deferred migration command's row id in the `bam` table.
    BamId
);

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    const TEXT: &str = "a1b2c3d4-0000-4000-8000-000000000001";

    #[test]
    fn text_that_is_no_uuid_names_itself_in_the_error() {
        let error: ParseIdError = "nope".parse::<JobId>().unwrap_err();
        assert_eq!(error.to_string(), "not a UUID: nope");
        assert_eq!("nope".parse::<WorkerId>(), Err(error));
    }

    #[test]
    fn reads_and_writes_the_hyphenated_form() {
        let id: JobId = TEXT.parse().unwrap();
        assert_eq!(id.to_string(), TEXT);
        assert_eq!(
            "A1B2C3D4-0000-4000-8000-000000000001"
                .parse::<JobId>()
                .unwrap(),
            id
        );
        assert!("nope".parse::<JobId>().is_err());
    }

    #[test]
    fn serializes_as_a_bare_string() {
        let id: WorkerId = TEXT.parse().unwrap();
        assert_eq!(
            serde_json::to_value(id).unwrap(),
            json!(TEXT)
        );
        assert_eq!(
            serde_json::from_value::<WorkerId>(json!(TEXT)).unwrap(),
            id
        );
    }

    #[test]
    fn converts_to_and_from_uuid() {
        let uuid = Uuid::new_v4();
        let id = InstanceId::from(uuid);
        assert_eq!(Uuid::from(id), uuid);
        assert_eq!(id.as_uuid(), &uuid);
        assert_eq!(id.into_uuid(), uuid);
    }

    #[test]
    fn new_ids_are_random_version_four() {
        let (first, second) = (JobId::random(), JobId::random());
        assert_ne!(first, second);
        assert_eq!(first.as_uuid().get_version_num(), 4);
        assert!(JobId::nil().as_uuid().is_nil());
    }
}

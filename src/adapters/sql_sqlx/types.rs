//! How the crate's own value types travel through `sqlx`: ids as `uuid`, timestamps as
//! `timestamptz` (a `timestamp` column, such as `singleton_on`, reads as a UTC wall time).
//!
//! PostgreSQL's binary form of both timestamp types is microseconds since 2000-01-01T00:00:00
//! (UTC for `timestamptz`, the wall time for `timestamp`), the same unit as [`Timestamp`], so
//! they need only an offset, no date library.

use sqlx::{
    Decode, Encode, Postgres, Type,
    encode::IsNull,
    error::BoxDynError,
    postgres::{
        PgArgumentBuffer, PgHasArrayType, PgTypeInfo, PgValueFormat, PgValueRef, types::Oid,
    },
};
use uuid::Uuid;

use crate::adapters::time;
use crate::domain::{BamId, InstanceId, JobId, Timestamp, WarningId, WorkerId};

macro_rules! uuid_column {
    ($($name:ident),+) => {$(
        impl Type<Postgres> for $name {
            fn type_info() -> PgTypeInfo {
                <Uuid as Type<Postgres>>::type_info()
            }

            fn compatible(ty: &PgTypeInfo) -> bool {
                <Uuid as Type<Postgres>>::compatible(ty)
            }
        }

        impl PgHasArrayType for $name {
            fn array_type_info() -> PgTypeInfo {
                <Uuid as PgHasArrayType>::array_type_info()
            }
        }

        impl Encode<'_, Postgres> for $name {
            fn encode_by_ref(&self, buf: &mut PgArgumentBuffer) -> Result<IsNull, BoxDynError> {
                <Uuid as Encode<Postgres>>::encode_by_ref(self.as_uuid(), buf)
            }

            fn size_hint(&self) -> usize {
                <Uuid as Encode<Postgres>>::size_hint(self.as_uuid())
            }
        }

        impl<'r> Decode<'r, Postgres> for $name {
            fn decode(value: PgValueRef<'r>) -> Result<Self, BoxDynError> {
                <Uuid as Decode<Postgres>>::decode(value).map(Self::from)
            }
        }
    )+};
}

uuid_column!(
    JobId, WorkerId, InstanceId, WarningId, BamId
);

/// `timestamptz`.
const TIMESTAMPTZ: Oid = Oid(1184);
/// `timestamptz[]`.
const TIMESTAMPTZ_ARRAY: Oid = Oid(1185);
/// `timestamp`.
const TIMESTAMP: Oid = Oid(1114);
/// Microseconds from the Unix epoch to PostgreSQL's, 2000-01-01T00:00:00Z.
const POSTGRES_EPOCH_MICROS: i64 = 946_684_800_000_000;

impl Type<Postgres> for Timestamp {
    fn type_info() -> PgTypeInfo {
        PgTypeInfo::with_oid(TIMESTAMPTZ)
    }

    fn compatible(ty: &PgTypeInfo) -> bool {
        [TIMESTAMPTZ, TIMESTAMP]
            .into_iter()
            .any(|oid| *ty == PgTypeInfo::with_oid(oid))
    }
}

impl PgHasArrayType for Timestamp {
    fn array_type_info() -> PgTypeInfo {
        PgTypeInfo::with_oid(TIMESTAMPTZ_ARRAY)
    }
}

impl Encode<'_, Postgres> for Timestamp {
    fn encode_by_ref(&self, buf: &mut PgArgumentBuffer) -> Result<IsNull, BoxDynError> {
        <i64 as Encode<Postgres>>::encode(
            self.as_unix_micros() - POSTGRES_EPOCH_MICROS,
            buf,
        )
    }

    fn size_hint(&self) -> usize {
        std::mem::size_of::<i64>()
    }
}

impl<'r> Decode<'r, Postgres> for Timestamp {
    /// Both `timestamptz` and `timestamp` arrive as a UTC wall time.
    fn decode(value: PgValueRef<'r>) -> Result<Self, BoxDynError> {
        match value.format() {
            PgValueFormat::Binary => {
                let since_2000 = <i64 as Decode<Postgres>>::decode(value)?;
                since_2000
                    .checked_add(POSTGRES_EPOCH_MICROS)
                    .and_then(Timestamp::from_unix_micros)
                    .ok_or_else(|| {
                        format!("timestamp out of range: {since_2000} microseconds from 2000-01-01")
                            .into()
                    })
            }
            PgValueFormat::Text => {
                let text = value.as_str()?;
                time::parse_sql_text(text)
                    .ok_or_else(|| format!("timestamp out of range: {text}").into())
            }
        }
    }
}

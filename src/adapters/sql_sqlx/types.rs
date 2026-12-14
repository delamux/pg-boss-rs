//! How the crate's own value types travel through `sqlx`: ids as `uuid`, timestamps as
//! `timestamptz` (a `timestamp` column, such as `singleton_on`, reads as a UTC wall time).

use chrono::{DateTime, NaiveDateTime, Utc};
use sqlx::{
    Decode, Encode, Postgres, Type,
    encode::IsNull,
    error::BoxDynError,
    postgres::{PgArgumentBuffer, PgHasArrayType, PgTypeInfo, PgValueRef},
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

impl Type<Postgres> for Timestamp {
    fn type_info() -> PgTypeInfo {
        <DateTime<Utc> as Type<Postgres>>::type_info()
    }

    fn compatible(ty: &PgTypeInfo) -> bool {
        <DateTime<Utc> as Type<Postgres>>::compatible(ty)
            || <NaiveDateTime as Type<Postgres>>::compatible(ty)
    }
}

impl PgHasArrayType for Timestamp {
    fn array_type_info() -> PgTypeInfo {
        <DateTime<Utc> as PgHasArrayType>::array_type_info()
    }
}

impl Encode<'_, Postgres> for Timestamp {
    fn encode_by_ref(&self, buf: &mut PgArgumentBuffer) -> Result<IsNull, BoxDynError> {
        <DateTime<Utc> as Encode<Postgres>>::encode(time::to_chrono(*self), buf)
    }

    fn size_hint(&self) -> usize {
        std::mem::size_of::<i64>()
    }
}

impl<'r> Decode<'r, Postgres> for Timestamp {
    /// Both `timestamptz` and `timestamp` arrive as a UTC wall time.
    fn decode(value: PgValueRef<'r>) -> Result<Self, BoxDynError> {
        let wall = <NaiveDateTime as Decode<Postgres>>::decode(value)?;
        time::from_naive_utc(wall).ok_or_else(|| format!("timestamp out of range: {wall}").into())
    }
}

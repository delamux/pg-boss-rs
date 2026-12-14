//! The port against a real database: every parameter type travels in and back out, rows decode
//! by name and by position, and server errors are told apart through `Error` alone.

use serde_json::{Value, json};

use super::*;
use crate::domain::{BamId, InstanceId, JobId, Timestamp, WarningId, WorkerId};

async fn pool() -> PgPool {
    let url = std::env::var("PGBOSS_TEST_URL")
        .unwrap_or_else(|_| "postgres://postgres:postgres@127.0.0.1:54329/pgboss".to_string());
    sql::connect(&url, 2)
        .await
        .expect("test database must be running: docker compose up -d")
}

/// Selects `$1` cast to `cast`, so a value comes back as the type it was bound as.
async fn echo<T: SqlColumn>(
    pool: &PgPool,
    cast: &str,
    bind: impl FnOnce(Statement) -> Statement,
) -> T {
    bind(Statement::new(format!(
        "SELECT $1::{cast}"
    )))
    .fetch_scalar(&mut &*pool)
    .await
    .unwrap()
}

#[crate::rt::test]
async fn every_parameter_type_round_trips() {
    let pool = pool().await;
    let at = Timestamp::from_unix_micros(1_700_000_000_123_456).unwrap();
    let job = JobId::random();
    let texts = vec!["a".to_string(), "b".to_string()];

    assert_eq!(
        echo::<String>(&pool, "text", |s| s.bind("x")).await,
        "x"
    );
    assert_eq!(
        echo::<String>(&pool, "text", |s| s
            .bind("y".to_string()))
        .await,
        "y"
    );
    assert_eq!(
        echo::<i16>(&pool, "int2", |s| s.bind(7_i16)).await,
        7
    );
    assert_eq!(
        echo::<i32>(&pool, "int4", |s| s.bind(-3_i32)).await,
        -3
    );
    assert_eq!(
        echo::<i64>(&pool, "int8", |s| s.bind(i64::MAX)).await,
        i64::MAX
    );
    assert_eq!(
        echo::<f64>(&pool, "float8", |s| s.bind(1.5_f64)).await,
        1.5
    );
    assert!(echo::<bool>(&pool, "bool", |s| s.bind(true)).await);
    assert_eq!(
        echo::<Value>(&pool, "jsonb", |s| s
            .bind(json!({"a": [1, 2]})))
        .await,
        json!({"a": [1, 2]})
    );
    assert_eq!(
        echo::<JobId>(&pool, "uuid", |s| s.bind(job)).await,
        job
    );
    let worker = WorkerId::random();
    assert_eq!(
        echo::<WorkerId>(&pool, "uuid", |s| s.bind(worker)).await,
        worker
    );
    let instance = InstanceId::random();
    assert_eq!(
        echo::<InstanceId>(&pool, "uuid", |s| s.bind(instance)).await,
        instance
    );
    let warning = WarningId::random();
    assert_eq!(
        echo::<WarningId>(&pool, "uuid", |s| s.bind(warning)).await,
        warning
    );
    let bam = BamId::random();
    assert_eq!(
        echo::<BamId>(&pool, "uuid", |s| s.bind(bam)).await,
        bam
    );
    assert_eq!(
        echo::<Timestamp>(&pool, "timestamptz", |s| s.bind(at)).await,
        at
    );
    assert_eq!(
        echo::<Vec<String>>(&pool, "text[]", |s| s.bind(&texts)).await,
        texts
    );
    assert_eq!(
        echo::<Vec<String>>(&pool, "text[]", |s| s
            .bind(texts.as_slice()))
        .await,
        texts
    );
    assert_eq!(
        echo::<Vec<String>>(&pool, "text[]", |s| s
            .bind(vec!["a", "b"]))
        .await,
        texts
    );
    assert_eq!(
        echo::<Vec<JobId>>(&pool, "uuid[]", |s| s.bind(vec![job])).await,
        vec![job]
    );
    assert_eq!(
        echo::<Vec<JobId>>(&pool, "uuid[]", |s| s
            .bind([job].as_slice()))
        .await,
        vec![job]
    );
}

#[crate::rt::test]
async fn a_null_parameter_reads_back_as_none() {
    let pool = pool().await;
    assert_eq!(
        echo::<Option<String>>(&pool, "text", |s| s.bind(None::<&str>)).await,
        None
    );
    assert_eq!(
        echo::<Option<i64>>(&pool, "int8", |s| s.bind(None::<i64>)).await,
        None
    );
    assert_eq!(
        echo::<Option<Timestamp>>(&pool, "timestamptz", |s| s
            .bind(None::<Timestamp>))
        .await,
        None
    );
    assert_eq!(
        echo::<Option<Vec<JobId>>>(&pool, "uuid[]", |s| s
            .bind(None::<Vec<JobId>>))
        .await,
        None
    );
}

#[crate::rt::test]
async fn reading_null_into_a_required_column_is_an_error() {
    let pool = pool().await;
    let read = Statement::new("SELECT NULL::int4")
        .fetch_scalar::<i32>(&mut &pool)
        .await;
    assert!(matches!(read, Err(Error::Database(_))));
}

struct Named {
    id: i32,
    kind: String,
    note: Option<String>,
}

from_row!(Named {
    id,
    kind[column = "type"],
    note[if_present],
});

#[crate::rt::test]
async fn rows_decode_by_name_and_by_position() {
    let pool = pool().await;
    let named: Named = Statement::new("SELECT 1 AS id, 'a' AS type")
        .fetch_one(&mut &pool)
        .await
        .unwrap();
    assert_eq!(
        (
            named.id,
            named.kind.as_str(),
            named.note
        ),
        (1, "a", None)
    );
    let noted: Named = Statement::new("SELECT 2 AS id, 'b' AS type, 'n' AS note")
        .fetch_one(&mut &pool)
        .await
        .unwrap();
    assert_eq!(noted.note.as_deref(), Some("n"));

    let pair: (String, i64) = Statement::new("SELECT 'x', 2::int8")
        .fetch_one(&mut &pool)
        .await
        .unwrap();
    assert_eq!(pair, ("x".to_string(), 2));
    let none: Option<(i32,)> = Statement::new("SELECT 1 WHERE false")
        .fetch_optional(&mut &pool)
        .await
        .unwrap();
    assert!(none.is_none());
    let all: Vec<i32> = Statement::new("SELECT generate_series(1, 3)")
        .fetch_scalars(&mut &pool)
        .await
        .unwrap();
    assert_eq!(all, [1, 2, 3]);
}

#[crate::rt::test]
async fn execute_counts_the_rows_a_statement_touched() {
    let pool = pool().await;
    let mut transaction = sql::begin(&pool).await.unwrap();
    transaction
        .execute_raw("CREATE TEMP TABLE port_count (n int) ON COMMIT DROP".to_string())
        .await
        .unwrap();
    let inserted = Statement::new("INSERT INTO port_count SELECT generate_series(1, $1)")
        .bind(4_i32)
        .execute(&mut transaction)
        .await
        .unwrap();
    assert_eq!(inserted, 4);
}

#[crate::rt::test]
async fn server_errors_are_told_apart_through_the_error() {
    let pool = pool().await;
    let error = Statement::new("SELECT 1 / 0")
        .fetch_scalar::<i32>(&mut &pool)
        .await
        .unwrap_err();
    assert_eq!(error.sql_state(), Some("22012"));
    assert!(error.message_contains("division by zero"));
    assert!(!error.is_transient());
    assert!(!error.is_connection());

    let mut transaction = sql::begin(&pool).await.unwrap();
    transaction
        .execute_raw(
            "CREATE TEMP TABLE port_unique (n int CONSTRAINT port_unique_n UNIQUE) ON COMMIT DROP"
                .to_string(),
        )
        .await
        .unwrap();
    let duplicate = transaction
        .execute_raw("INSERT INTO port_unique VALUES (1), (1)".to_string())
        .await
        .unwrap_err();
    assert_eq!(duplicate.sql_state(), Some("23505"));
    assert_eq!(
        duplicate.constraint(),
        Some("port_unique_n")
    );

    let serialization = Statement::new(
        "DO $$ BEGIN RAISE EXCEPTION USING ERRCODE = 'serialization_failure'; END $$",
    )
    .execute(&mut &pool)
    .await
    .unwrap_err();
    assert!(serialization.is_transient());
    assert!(!serialization.is_connection());
}

#[test]
fn errors_of_the_crate_carry_no_sql_state() {
    let error = Error::InvalidQueueName("bad name".to_string());
    assert_eq!(error.sql_state(), None);
    assert_eq!(error.constraint(), None);
    assert!(!error.message_contains("bad"));
    assert!(!error.is_transient());
}

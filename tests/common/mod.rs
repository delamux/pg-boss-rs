#![allow(dead_code)]

pub mod catalog;

use std::time::Duration;

use pg_boss::{
    Event, EventStream, EventStreamError, JobId, JobState, PgBoss, PgBossBuilder, QueueOptions,
};
use sqlx::{AssertSqlSafe, PgPool, postgres::PgPoolOptions};

pub fn database_url() -> String {
    std::env::var("PGBOSS_TEST_URL")
        .unwrap_or_else(|_| "postgres://postgres:postgres@127.0.0.1:54329/pgboss".to_string())
}

pub async fn pool() -> PgPool {
    PgPoolOptions::new()
        .max_connections(5)
        .connect(&database_url())
        .await
        .expect("test database must be running: docker compose up -d")
}

pub async fn execute(pool: &PgPool, sql: String) {
    sqlx::raw_sql(AssertSqlSafe(sql))
        .execute(pool)
        .await
        .expect("script must run");
}

pub async fn drop_schema(pool: &PgPool, schema: &str) {
    execute(
        pool,
        format!("DROP SCHEMA IF EXISTS {schema} CASCADE"),
    )
    .await;
}

/// A client with no background tasks, so tests drive every step themselves.
pub async fn fresh_boss(schema: &str) -> PgBoss {
    fresh_boss_with(schema, |builder| builder).await
}

/// A client built by `configure` on top of the quiet defaults, on a freshly dropped schema.
pub async fn fresh_boss_with(
    schema: &str,
    configure: impl FnOnce(PgBossBuilder) -> PgBossBuilder,
) -> PgBoss {
    let pool = pool().await;
    drop_schema(&pool, schema).await;
    let builder = PgBoss::builder()
        .pool(pool)
        .schema(schema)
        .supervise(false)
        .schedule(false)
        .listen_notify(false);
    let boss = configure(builder).build().unwrap();
    boss.start().await.unwrap();
    boss
}

/// A second client on a schema another client already installed.
pub async fn another_boss(
    schema: &str,
    configure: impl FnOnce(PgBossBuilder) -> PgBossBuilder,
) -> PgBoss {
    let builder = PgBoss::builder()
        .pool(pool().await)
        .schema(schema)
        .supervise(false)
        .schedule(false)
        .listen_notify(false);
    let boss = configure(builder).build().unwrap();
    boss.start().await.unwrap();
    boss
}

/// Polls `check` every 50ms until it returns true or `within` passes.
pub async fn eventually<F, Fut>(within: std::time::Duration, mut check: F) -> bool
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + within;
    while tokio::time::Instant::now() < deadline {
        if check().await {
            return true;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    false
}

/// A quiet client with queue `q`, created with default options.
pub async fn boss_with_queue(schema: &str) -> PgBoss {
    boss_with_queue_options(schema, QueueOptions::default()).await
}

/// A quiet client with queue `q`, created with `options`.
pub async fn boss_with_queue_options(schema: &str, options: QueueOptions) -> PgBoss {
    let boss = fresh_boss(schema).await;
    boss.create_queue("q", options).await.unwrap();
    boss
}

/// The state of job `id` of queue `q`, if it still exists.
pub async fn state_of(boss: &PgBoss, id: JobId) -> Option<JobState> {
    boss.get_job_by_id("q", id)
        .await
        .unwrap()
        .map(|job| job.state())
}

/// Whether job `id` of queue `q` reaches `state` within ten seconds.
pub async fn reaches(boss: &PgBoss, id: JobId, state: JobState) -> bool {
    eventually(Duration::from_secs(10), || async {
        state_of(boss, id).await == Some(state)
    })
    .await
}

/// The next event `wanted` accepts, skipping the rest; panics after fifteen seconds.
pub async fn next_matching(events: &mut EventStream, wanted: impl Fn(&Event) -> bool) -> Event {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            match events.recv().await {
                Ok(event) if wanted(&event) => return event,
                Ok(_) | Err(EventStreamError::Lagged(_)) => continue,
                Err(error) => panic!("event stream ended: {error}"),
            }
        }
    })
    .await
    .expect("event did not arrive")
}

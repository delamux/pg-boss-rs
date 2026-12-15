//! BAM runner: runs the index builds migrations leave in the `bam` table, one at a time, outside
//! any transaction, because `CREATE INDEX CONCURRENTLY` cannot run in one.

use std::time::Duration;

use crate::{
    Error, PgBoss,
    db::{Database, Db, Statement, from_row},
    domain::{BAM_CLAIM_LOCK, BamId, BamStatus, SchemaName, Timestamp},
    events::{BamEvent, Event, EventSource},
    maintenance::claim_timer::{self, Anchor},
    plans::migrations::{self, bam as plan},
};

impl Claim {
    /// The event reporting this command at `status`.
    fn event(&self, status: BamStatus) -> BamEvent {
        BamEvent {
            id: self.id,
            name: self.name.clone(),
            status,
            queue: self.queue.clone(),
            table: self.table_name.clone(),
            error: None,
            command_sha256: None,
        }
    }
}

/// A command this instance claimed, with what it needs to run it or give it back.
#[derive(Debug)]
struct Claim {
    id: BamId,
    name: String,
    version: i32,
    table_name: String,
    queue: Option<String>,
    command: String,
    /// When this claim started it.
    started_on: Timestamp,
    /// Whether an earlier attempt failed or was abandoned, so the index may be half built.
    reattempt: bool,
    prior_status: String,
    prior_started_on: Option<Timestamp>,
}

from_row!(Claim {
    id,
    name,
    version,
    table_name,
    queue,
    command,
    started_on,
    reattempt,
    prior_status,
    prior_started_on,
});

/// Why a build did not leave the index it was meant to.
#[derive(Debug, thiserror::Error)]
enum BuildFailure {
    #[error(transparent)]
    Database(#[from] Error),
    #[error("index {0} is invalid after the build")]
    IndexInvalid(String),
    #[error(
        "index {0} does not exist after the build. An earlier build of it may still be running."
    )]
    IndexMissing(String),
}

/// Whether an index exists and a concurrent build of it finished.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum IndexState {
    Valid,
    Invalid,
}

/// Runs the pending BAM commands when this interval's turn to run them is this instance's.
/// Does nothing for a client that does not migrate.
pub(crate) async fn run_pending(boss: &PgBoss) -> Result<Option<Anchor>, Error> {
    if !boss.settings().migrate {
        return Ok(None);
    }
    let _running = boss.activity().enter(crate::activity::Pass::Bam);
    let turn: Option<Timestamp> = Statement::new(plan::try_set_bam_time(
        boss.schema(),
        boss.settings().bam_interval.as_secs(),
    ))
    .fetch_optional_scalar(&mut boss.pool())
    .await?;
    let anchor = Anchor::now(boss.settings().bam_interval);
    match turn {
        Some(_) => run_commands(
            boss.db(),
            boss.schema(),
            || boss.is_stopped(),
            |claim| boss.set_bam_claim(claim),
            |event| boss.event_bus().emit(Event::Bam(event)),
        )
        .await
        .map(|()| Some(anchor)),
        None => Ok(Some(anchor)),
    }
}

/// Claims and runs commands until none is left or `stopped`. Failed and abandoned commands get one
/// attempt per call: after the first claim, only pending commands are claimed.
async fn run_commands(
    db: &Database,
    schema: &SchemaName,
    stopped: impl Fn() -> bool,
    track: impl Fn(Option<BamId>),
    report: impl Fn(BamEvent),
) -> Result<(), Error> {
    let mut pending_only = false;
    while !stopped() {
        let Some(claim) = claim_next(db, schema, pending_only).await? else {
            return Ok(());
        };
        if stopped() {
            return release(db, schema, &claim).await;
        }
        track(Some(claim.id));
        let ran = run(db, schema, &claim, &report).await;
        track(None);
        ran?;
        pending_only = true;
    }
    Ok(())
}

async fn claim_next(
    db: &Database,
    schema: &SchemaName,
    pending_only: bool,
) -> Result<Option<Claim>, Error> {
    let sql = plan::claim_next(
        schema,
        pending_only,
        migrations::bam_versions(),
    );
    db.locked(
        schema,
        BAM_CLAIM_LOCK,
        async |mut connection| {
            Statement::new(sql)
                .fetch_optional::<Claim>(&mut connection)
                .await
        },
    )
    .await
}

async fn release(db: &Database, schema: &SchemaName, claim: &Claim) -> Result<(), Error> {
    Statement::new(plan::release(schema))
        .bind(claim.id)
        .bind(&claim.prior_status)
        .bind(claim.prior_started_on)
        .bind(claim.started_on)
        .execute(&mut db.pool())
        .await
        .map(drop)
}

async fn run(
    db: &Database,
    schema: &SchemaName,
    claim: &Claim,
    report: &impl Fn(BamEvent),
) -> Result<(), Error> {
    if !migrations::is_known_command(
        schema,
        claim.version,
        &claim.name,
        &claim.table_name,
        &claim.command,
    ) {
        return reject(db, schema, claim, report).await;
    }
    tracing::info!(id = %claim.id, name = %claim.name, table = %claim.table_name, status = %BamStatus::InProgress, "bam");
    report(claim.event(BamStatus::InProgress));
    match build(db, schema, claim).await {
        Ok(()) => {
            Statement::new(plan::set_completed(schema))
                .bind(claim.id)
                .execute(&mut db.pool())
                .await?;
            tracing::info!(id = %claim.id, name = %claim.name, table = %claim.table_name, status = %BamStatus::Completed, "bam");
            report(claim.event(BamStatus::Completed));
        }
        Err(failure) => {
            tracing::error!(id = %claim.id, name = %claim.name, table = %claim.table_name, status = %BamStatus::Failed, error = %failure, "bam");
            Statement::new(plan::set_failed(schema))
                .bind(claim.id)
                .bind(failure.to_string())
                .execute(&mut db.pool())
                .await?;
            report(BamEvent {
                error: Some(failure.to_string()),
                ..claim.event(BamStatus::Failed)
            });
        }
    }
    Ok(())
}

/// Records a command that matches no migration as rejected, without running it.
async fn reject(
    db: &Database,
    schema: &SchemaName,
    claim: &Claim,
    report: &impl Fn(BamEvent),
) -> Result<(), Error> {
    let rejected: Option<(Option<String>, String)> = Statement::new(plan::set_rejected(schema))
        .bind(claim.id)
        .fetch_optional(&mut db.pool())
        .await?;
    let (error, sha256) = rejected.map_or((None, None), |(error, sha256)| {
        (error, Some(sha256))
    });
    tracing::error!(id = %claim.id, name = %claim.name, table = %claim.table_name, status = %BamStatus::Rejected, error = error.clone().unwrap_or_default(), "bam");
    report(BamEvent {
        error,
        command_sha256: sha256,
        ..claim.event(BamStatus::Rejected)
    });
    Ok(())
}

/// Runs the command. For an index build attempted before, first checks what the earlier attempt
/// left: a valid index needs no build, and an invalid one is dropped so it can be built again.
async fn build(db: &Database, schema: &SchemaName, claim: &Claim) -> Result<(), BuildFailure> {
    let index = plan::concurrent_index_name(&claim.command);
    let already_built = match index.filter(|_| claim.reattempt) {
        Some(index) => match index_state(db, schema, index).await? {
            Some(IndexState::Valid) => true,
            Some(IndexState::Invalid) => {
                execute(
                    db,
                    claim.id,
                    &plan::drop_index(schema, index),
                )
                .await?;
                false
            }
            None => false,
        },
        None => false,
    };
    if already_built {
        return Ok(());
    }
    execute(db, claim.id, &claim.command).await?;
    match index {
        Some(index) => match index_state(db, schema, index).await? {
            Some(IndexState::Valid) => Ok(()),
            Some(IndexState::Invalid) => Err(BuildFailure::IndexInvalid(
                index.to_string(),
            )),
            None => Err(BuildFailure::IndexMissing(
                index.to_string(),
            )),
        },
        None => Ok(()),
    }
}

async fn index_state(
    db: &Database,
    schema: &SchemaName,
    index: &str,
) -> Result<Option<IndexState>, Error> {
    let invalid: Option<bool> = Statement::new(plan::index_invalid(schema))
        .bind(index)
        .fetch_optional_scalar(&mut db.pool())
        .await?;
    Ok(invalid.map(|invalid| {
        if invalid {
            IndexState::Invalid
        } else {
            IndexState::Valid
        }
    }))
}

/// Runs one command on its own, outside any transaction, tagged with the row it runs for.
async fn execute(db: &Database, id: BamId, command: &str) -> Result<(), Error> {
    db.pool().execute_raw(plan::tagged(&id, command)).await
}

/// Runs pending BAM commands now and then every interval, until the client stops.
pub(crate) fn spawn(boss: PgBoss) -> crate::rt::Task<()> {
    let interval = boss.settings().bam_interval;
    claim_timer::spawn(
        boss,
        EventSource::Bam,
        interval,
        Duration::ZERO,
        |boss| async move { run_pending(&boss).await },
    )
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::*;
    use crate::{adapters::sql, domain::BAM_LIVENESS_GRACE_SECONDS, plans::install};

    const GROUP_FETCH_NAME: &str = "group_fetch_index_build";
    const GROUP_FETCH_VERSION: i32 = 49;

    fn group_fetch_command(schema: &SchemaName) -> String {
        format!(
            "CREATE INDEX CONCURRENTLY IF NOT EXISTS job_common_i18 ON {schema}.job_common (name, group_id, priority DESC, created_on, start_after) WHERE state < 'active' AND NOT blocked AND group_id IS NOT NULL"
        )
    }

    async fn installed(schema: &str) -> (Database, SchemaName) {
        let url = std::env::var("PGBOSS_TEST_URL")
            .unwrap_or_else(|_| "postgres://postgres:postgres@127.0.0.1:54329/pgboss".to_string());
        let pool = sql::connect(&url, 3)
            .await
            .expect("test database must be running: docker compose up -d");
        let db = Database::new(pool);
        let schema = SchemaName::try_from(schema).unwrap();
        db.execute_script(format!(
            "DROP SCHEMA IF EXISTS {schema} CASCADE"
        ))
        .await
        .unwrap();
        db.execute_script(install::install(&schema)).await.unwrap();
        (db, schema)
    }

    async fn enqueue(
        db: &Database,
        schema: &SchemaName,
        status: BamStatus,
        name: &str,
        version: i32,
        command: &str,
    ) -> BamId {
        Statement::new(format!(
            "INSERT INTO {schema}.bam (name, version, status, table_name, command) VALUES ($1, $2, $3, 'job_common', $4) RETURNING id"
        ))
        .bind(name)
        .bind(version)
        .bind(status.as_str())
        .bind(command)
        .fetch_scalar(&mut db.pool())
        .await
        .unwrap()
    }

    async fn status_of(
        db: &Database,
        schema: &SchemaName,
        id: BamId,
    ) -> (
        String,
        Option<String>,
        Option<Timestamp>,
    ) {
        Statement::new(format!(
            "SELECT status, error, started_on FROM {schema}.bam WHERE id = $1"
        ))
        .bind(id)
        .fetch_one(&mut db.pool())
        .await
        .unwrap()
    }

    async fn index_exists(db: &Database, schema: &SchemaName, index: &str) -> bool {
        index_state(db, schema, index).await.unwrap() == Some(IndexState::Valid)
    }

    const GROUP_FETCH_INDEX: &str = "job_common_i18";

    // A build another process claimed `started_ago` seconds ago and never recorded the end of.
    async fn claimed_build(db: &Database, schema: &SchemaName, started_ago: u32) -> BamId {
        let id = enqueue(
            db,
            schema,
            BamStatus::InProgress,
            GROUP_FETCH_NAME,
            GROUP_FETCH_VERSION,
            &group_fetch_command(schema),
        )
        .await;
        db.execute_script(format!(
            "UPDATE {schema}.bam SET started_on = {schema}.job_now() - interval '{started_ago} seconds' WHERE id = '{id}'"
        ))
        .await
        .unwrap();
        id
    }

    // Past the grace window, so only liveness keeps the row.
    const STALE: u32 = BAM_LIVENESS_GRACE_SECONDS + 1;

    async fn index_oid(db: &Database, schema: &SchemaName, index: &str) -> Option<u32> {
        Statement::new(format!(
            "SELECT to_regclass('{schema}.{index}')::oid::int8"
        ))
        .fetch_scalar::<Option<i64>>(&mut db.pool())
        .await
        .unwrap()
        .and_then(|oid| u32::try_from(oid).ok())
    }

    async fn run_once(db: &Database, schema: &SchemaName) {
        run_commands(db, schema, || false, |_| (), |_| ())
            .await
            .unwrap();
    }

    #[crate::rt::test]
    async fn runs_a_known_command_and_marks_it_completed() {
        let (db, schema) = installed("mig_bam_run").await;
        db.execute_script(format!(
            "DROP INDEX {schema}.job_common_i18"
        ))
        .await
        .unwrap();
        let id = enqueue(
            &db,
            &schema,
            BamStatus::Pending,
            GROUP_FETCH_NAME,
            GROUP_FETCH_VERSION,
            &group_fetch_command(&schema),
        )
        .await;

        let events = std::cell::RefCell::new(Vec::new());
        run_commands(
            &db,
            &schema,
            || false,
            |_| (),
            |event| events.borrow_mut().push(event),
        )
        .await
        .unwrap();

        assert_eq!(
            status_of(&db, &schema, id).await.0,
            BamStatus::Completed.as_str()
        );
        let reported: Vec<(BamId, BamStatus, String)> = events
            .into_inner()
            .into_iter()
            .map(|event| (event.id, event.status, event.table))
            .collect();
        assert_eq!(
            reported,
            vec![
                (
                    id,
                    BamStatus::InProgress,
                    "job_common".to_string()
                ),
                (
                    id,
                    BamStatus::Completed,
                    "job_common".to_string()
                ),
            ]
        );
        assert!(index_exists(&db, &schema, "job_common_i18").await);
    }

    #[crate::rt::test]
    async fn rejects_a_command_no_migration_enqueues_without_running_it() {
        let (db, schema) = installed("mig_bam_reject").await;
        let id = enqueue(
            &db,
            &schema,
            BamStatus::Pending,
            GROUP_FETCH_NAME,
            GROUP_FETCH_VERSION,
            &format!("DROP TABLE {schema}.warning"),
        )
        .await;

        let events = std::cell::RefCell::new(Vec::new());
        run_commands(
            &db,
            &schema,
            || false,
            |_| (),
            |event| events.borrow_mut().push(event),
        )
        .await
        .unwrap();

        let (status, error, _) = status_of(&db, &schema, id).await;
        assert_eq!(status, BamStatus::Rejected.as_str());
        let reported = events.into_inner();
        assert_eq!(reported.len(), 1);
        assert_eq!(reported[0].status, BamStatus::Rejected);
        let sha256 = reported[0].command_sha256.clone().unwrap();
        assert_eq!(sha256.len(), 64);
        assert!(reported[0].error.as_deref().unwrap().contains(&sha256));
        assert!(
            error
                .unwrap()
                .contains("does not match a pg-boss migration and was not run (command sha256 ")
        );
        let warning: Option<String> = Statement::new(format!(
            "SELECT to_regclass('{schema}.warning')::text"
        ))
        .fetch_scalar(&mut db.pool())
        .await
        .unwrap();
        assert!(warning.is_some());
    }

    #[crate::rt::test]
    async fn a_failed_build_of_an_index_that_now_exists_is_completed_without_running_again() {
        let (db, schema) = installed("mig_bam_heal").await;
        let id = enqueue(
            &db,
            &schema,
            BamStatus::Failed,
            GROUP_FETCH_NAME,
            GROUP_FETCH_VERSION,
            &group_fetch_command(&schema),
        )
        .await;

        run_commands(&db, &schema, || false, |_| (), |_| ())
            .await
            .unwrap();

        assert_eq!(
            status_of(&db, &schema, id).await.0,
            BamStatus::Completed.as_str()
        );
    }

    #[crate::rt::test]
    async fn an_abandoned_build_whose_index_is_valid_is_completed_without_building_again() {
        let (db, schema) = installed("mig_bam_abandoned_valid").await;
        let before = index_oid(&db, &schema, GROUP_FETCH_INDEX).await;
        let id = claimed_build(&db, &schema, STALE).await;
        run_once(&db, &schema).await;
        assert_eq!(
            status_of(&db, &schema, id).await.0,
            BamStatus::Completed.as_str()
        );
        assert!(before.is_some());
        assert_eq!(
            index_oid(&db, &schema, GROUP_FETCH_INDEX).await,
            before,
            "the index the abandoned build finished is kept, not rebuilt"
        );
    }

    #[crate::rt::test]
    async fn an_abandoned_build_whose_index_is_invalid_drops_it_and_builds_it_again() {
        let (db, schema) = installed("mig_bam_abandoned_invalid").await;
        // What a concurrent build cut short leaves behind: the index, marked invalid.
        db.execute_script(format!(
            "UPDATE pg_index SET indisvalid = false WHERE indexrelid = '{schema}.{GROUP_FETCH_INDEX}'::regclass"
        ))
        .await
        .unwrap();
        let before = index_oid(&db, &schema, GROUP_FETCH_INDEX).await;
        let id = claimed_build(&db, &schema, STALE).await;
        run_once(&db, &schema).await;
        assert_eq!(
            status_of(&db, &schema, id).await.0,
            BamStatus::Completed.as_str()
        );
        assert!(index_exists(&db, &schema, GROUP_FETCH_INDEX).await);
        assert_ne!(
            index_oid(&db, &schema, GROUP_FETCH_INDEX).await,
            before,
            "the invalid index is replaced by a new build"
        );
    }

    #[crate::rt::test]
    async fn an_abandoned_build_that_left_no_index_builds_it() {
        let (db, schema) = installed("mig_bam_abandoned_missing").await;
        db.execute_script(format!(
            "DROP INDEX {schema}.{GROUP_FETCH_INDEX}"
        ))
        .await
        .unwrap();
        let id = claimed_build(&db, &schema, STALE).await;
        run_once(&db, &schema).await;
        assert_eq!(
            status_of(&db, &schema, id).await.0,
            BamStatus::Completed.as_str()
        );
        assert!(index_exists(&db, &schema, GROUP_FETCH_INDEX).await);
    }

    #[crate::rt::test]
    async fn a_build_claimed_within_the_grace_window_is_left_to_its_owner() {
        let (db, schema) = installed("mig_bam_claimed_recently").await;
        db.execute_script(format!(
            "DROP INDEX {schema}.{GROUP_FETCH_INDEX}"
        ))
        .await
        .unwrap();
        let id = claimed_build(&db, &schema, 1).await;
        let (_, _, started_on) = status_of(&db, &schema, id).await;
        run_once(&db, &schema).await;
        assert_eq!(
            status_of(&db, &schema, id).await,
            (
                BamStatus::InProgress.as_str().to_string(),
                None,
                started_on
            )
        );
        assert!(!index_exists(&db, &schema, GROUP_FETCH_INDEX).await);
    }

    #[crate::rt::test]
    async fn a_stale_build_still_running_on_the_server_is_left_to_finish() {
        let (db, schema) = installed("mig_bam_still_building").await;
        db.execute_script(format!(
            "DROP INDEX {schema}.{GROUP_FETCH_INDEX}"
        ))
        .await
        .unwrap();
        let id = claimed_build(&db, &schema, STALE).await;
        // The lock a concurrent index build holds on its table for as long as it runs, held until
        // this transaction ends.
        db.in_transaction(async |build| {
            build
                .execute_raw(format!(
                    "LOCK TABLE {schema}.job_common IN SHARE UPDATE EXCLUSIVE MODE"
                ))
                .await?;
            // Claiming it would start a build that blocks on that lock, so a claim shows as a hang.
            crate::rt::timeout(
                std::time::Duration::from_secs(5),
                run_once(&db, &schema),
            )
            .await
            .expect("a build the server still runs must not be claimed");
            assert_eq!(
                status_of(&db, &schema, id).await.0,
                BamStatus::InProgress.as_str()
            );
            assert!(!index_exists(&db, &schema, GROUP_FETCH_INDEX).await);
            Ok(())
        })
        .await
        .unwrap();
        run_once(&db, &schema).await;
        assert_eq!(
            status_of(&db, &schema, id).await.0,
            BamStatus::Completed.as_str(),
            "once the build ends, the row is reclaimed"
        );
    }

    #[crate::rt::test]
    async fn a_command_that_fails_is_marked_failed_with_its_error() {
        let (db, schema) = installed("mig_bam_fail").await;
        db.execute_script(format!(
            "DROP INDEX {schema}.job_common_i18"
        ))
        .await
        .unwrap();
        db.execute_script(format!(
            "ALTER TABLE {schema}.job DROP COLUMN group_id"
        ))
        .await
        .unwrap();
        let id = enqueue(
            &db,
            &schema,
            BamStatus::Pending,
            GROUP_FETCH_NAME,
            GROUP_FETCH_VERSION,
            &group_fetch_command(&schema),
        )
        .await;

        run_commands(&db, &schema, || false, |_| (), |_| ())
            .await
            .unwrap();

        let (status, error, _) = status_of(&db, &schema, id).await;
        assert_eq!(status, BamStatus::Failed.as_str());
        assert!(error.unwrap().contains("group_id"));
    }

    #[crate::rt::test]
    async fn stopping_after_a_claim_gives_the_command_back() {
        let (db, schema) = installed("mig_bam_release").await;
        let id = enqueue(
            &db,
            &schema,
            BamStatus::Pending,
            GROUP_FETCH_NAME,
            GROUP_FETCH_VERSION,
            &group_fetch_command(&schema),
        )
        .await;
        let checks = Cell::new(0);

        run_commands(
            &db,
            &schema,
            || {
                checks.set(checks.get() + 1);
                checks.get() > 1
            },
            |_| (),
            |_| (),
        )
        .await
        .unwrap();

        assert_eq!(
            status_of(&db, &schema, id).await,
            (
                BamStatus::Pending.as_str().to_string(),
                None,
                None
            )
        );
    }

    #[crate::rt::test]
    async fn runs_every_command_a_migration_from_25_enqueues() {
        const UPSTREAM_V25: &str =
            include_str!("../../tests/fixtures/upstream_v25_by_rollback.sql");
        let (db, schema) = installed("mig_bam_chain").await;
        db.execute_script(format!("DROP SCHEMA {schema} CASCADE"))
            .await
            .unwrap();
        db.execute_script(UPSTREAM_V25.replace("mig_template", &schema.to_string()))
            .await
            .unwrap();
        db.execute_script(format!(
            "SELECT {schema}.create_queue('chain', '{{\"policy\":\"standard\",\"partition\":true}}'::jsonb)"
        ))
        .await
        .unwrap();
        crate::schema::migrations::migrate(&db, &schema, 25)
            .await
            .unwrap();

        run_commands(&db, &schema, || false, |_| (), |_| ())
            .await
            .unwrap();

        let statuses: Vec<String> = Statement::new(format!(
            "SELECT DISTINCT status FROM {schema}.bam"
        ))
        .fetch_scalars(&mut db.pool())
        .await
        .unwrap();
        assert_eq!(
            statuses,
            [BamStatus::Completed.as_str()]
        );
        let partition: String = Statement::new(format!(
            "SELECT table_name FROM {schema}.queue WHERE name = 'chain'"
        ))
        .fetch_scalar(&mut db.pool())
        .await
        .unwrap();
        for index in [
            "job_common_i18".to_string(),
            format!("{partition}_i18"),
            format!("{partition}_i5"),
        ] {
            let valid = index_exists(&db, &schema, &index).await;
            assert_eq!(
                valid,
                !index.ends_with("_i5"),
                "{index}"
            );
        }
    }

    #[crate::rt::test]
    async fn only_one_run_per_interval_claims_the_turn() {
        let pool = sql::connect(
            &std::env::var("PGBOSS_TEST_URL").unwrap_or_else(|_| {
                "postgres://postgres:postgres@127.0.0.1:54329/pgboss".to_string()
            }),
            3,
        )
        .await
        .unwrap();
        (&pool)
            .execute_raw("DROP SCHEMA IF EXISTS mig_bam_turn CASCADE".to_string())
            .await
            .unwrap();
        let boss = PgBoss::builder()
            .pool(pool)
            .schema("mig_bam_turn")
            .supervise(false)
            .schedule(false)
            .listen_notify(false)
            .build()
            .unwrap();
        boss.start().await.unwrap();
        let schema = boss.schema().clone();
        let command = group_fetch_command(&schema);

        run_pending(&boss).await.unwrap();
        let id = enqueue(
            boss.db(),
            &schema,
            BamStatus::Pending,
            GROUP_FETCH_NAME,
            GROUP_FETCH_VERSION,
            &command,
        )
        .await;
        run_pending(&boss).await.unwrap();
        assert_eq!(
            status_of(boss.db(), &schema, id).await.0,
            BamStatus::Pending.as_str()
        );

        boss.db()
            .execute_script(format!(
                "UPDATE {schema}.version SET bam_on = NULL"
            ))
            .await
            .unwrap();
        run_pending(&boss).await.unwrap();
        assert_eq!(
            status_of(boss.db(), &schema, id).await.0,
            BamStatus::Completed.as_str()
        );
    }

    #[crate::rt::test]
    async fn the_cancel_ends_only_the_statement_tagged_for_its_row() {
        let (db, _) = installed("bam_cancel").await;
        let id = BamId::random();
        let sleeping = {
            let pool = db.pool().clone();
            crate::rt::spawn(async move {
                execute(
                    &Database::new(pool),
                    id,
                    "SELECT pg_sleep(30)",
                )
                .await
            })
        };
        let cancel = crate::plans::migrations::bam::cancel_command();
        let mut cancelled = false;
        for _ in 0..50 {
            cancelled = Statement::new(cancel.clone())
                .bind(id.to_string())
                .fetch_scalar(&mut db.pool())
                .await
                .unwrap();
            if cancelled {
                break;
            }
            crate::rt::sleep(std::time::Duration::from_millis(100)).await;
        }
        assert!(cancelled);
        assert!(sleeping.await.unwrap().is_err());
        let other: bool = Statement::new(cancel)
            .bind(BamId::random().to_string())
            .fetch_scalar(&mut db.pool())
            .await
            .unwrap();
        assert!(!other);
    }
}

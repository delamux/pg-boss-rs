use crate::{
    Error, PgBoss,
    db::safe,
    domain::{BamEntriesQuery, BamEntry, BamId, BamStatus, BamStatusSummary, Timestamp},
    plans::migrations::bam as plan,
};

/// A `bam` row as the database returns it.
#[derive(Debug, sqlx::FromRow)]
struct BamRow {
    id: BamId,
    name: String,
    version: i32,
    status: String,
    queue: Option<String>,
    table_name: String,
    command: String,
    error: Option<String>,
    created_on: Timestamp,
    started_on: Option<Timestamp>,
    completed_on: Option<Timestamp>,
}

impl TryFrom<BamRow> for BamEntry {
    type Error = Error;

    fn try_from(row: BamRow) -> Result<Self, Self::Error> {
        Ok(BamEntry {
            id: row.id,
            name: row.name,
            version: row.version,
            status: parse_status(&row.status)?,
            queue: row.queue,
            table: row.table_name,
            command: row.command,
            error: row.error,
            created_on: row.created_on,
            started_on: row.started_on,
            completed_on: row.completed_on,
        })
    }
}

fn parse_status(status: &str) -> Result<BamStatus, Error> {
    status
        .parse()
        .map_err(|unknown| Error::Database(sqlx::Error::Decode(Box::new(unknown))))
}

impl PgBoss {
    /// How many index builds left by migrations are in each status.
    pub async fn get_bam_status(&self) -> Result<Vec<BamStatusSummary>, Error> {
        let rows: Vec<(String, i32, Timestamp)> = sqlx::query_as(safe(plan::status_summary(
            self.schema(),
        )))
        .fetch_all(self.pool())
        .await?;
        rows.into_iter()
            .map(|(status, count, last_created_on)| {
                Ok(BamStatusSummary {
                    status: parse_status(&status)?,
                    count,
                    last_created_on,
                })
            })
            .collect()
    }

    /// The index builds left by migrations, by version and then the order they were enqueued in.
    pub async fn get_bam_entries(&self, query: BamEntriesQuery) -> Result<Vec<BamEntry>, Error> {
        let limit = i64::from(query.limit);
        let after = query.after;
        let select = sqlx::query_as::<_, BamRow>(safe(plan::entries(
            self.schema(),
            after.is_some(),
        )));
        let rows = match after {
            Some(id) => select.bind(id).bind(limit),
            None => select.bind(limit),
        }
        .fetch_all(self.pool())
        .await?;
        if let Some(id) = after.filter(|_| rows.is_empty()) {
            self.assert_bam_entry_exists(id).await?;
        }
        rows.into_iter().map(BamEntry::try_from).collect()
    }

    async fn assert_bam_entry_exists(&self, id: BamId) -> Result<(), Error> {
        let exists: bool = sqlx::query_scalar(safe(plan::entry_exists(self.schema())))
            .bind(id)
            .fetch_one(self.pool())
            .await?;
        exists.then_some(()).ok_or(Error::InvalidOption {
            option: "after",
            rule: "must name a bam entry that still exists",
        })
    }
}

use crate::{
    Error, PgBoss,
    db::safe,
    domain::{QueueName, QueuePolicy, RedriveOptions, RedrivePreview},
    plans::redrive as plan,
};

impl PgBoss {
    /// Moves dead-lettered jobs back to the queue each came from, or to the options' destination,
    /// as fresh jobs. Returns how many moved; jobs the destination refuses are failed in place.
    pub async fn redrive(&self, name: &str, options: RedriveOptions) -> Result<u64, Error> {
        let queue = self.queue_cache(&QueueName::try_from(name)?).await?;
        let moved: i32 = sqlx::query_scalar(safe(plan::redrive_jobs(
            self.schema(),
            queue.table(),
        )))
        .bind(queue.name().as_str())
        .bind(options.destination.as_ref().map(QueueName::as_str))
        .bind(options.source.as_ref().map(QueueName::as_str))
        .bind(options.data.as_ref().map(ToString::to_string))
        .bind(options.created_before)
        .bind(options.ids.as_deref())
        .bind(i64::from(options.limit))
        .fetch_one(self.pool())
        .await?;
        if moved > 0 {
            self.wake_all_workers();
        }
        Ok(u64::try_from(moved).unwrap_or_default())
    }

    /// What a redrive with these options would do, without moving anything.
    pub async fn preview_redrive(
        &self,
        name: &str,
        options: RedriveOptions,
    ) -> Result<RedrivePreview, Error> {
        let limit = options.preview_limit()?;
        let queue = self.queue_cache(&QueueName::try_from(name)?).await?;
        let sql = plan::preview_redrive(self.schema(), queue.table());
        let rows: Vec<Option<String>> = sqlx::query_scalar(safe(sql))
            .bind(queue.name().as_str())
            .bind(options.destination.as_ref().map(QueueName::as_str))
            .bind(options.source.as_ref().map(QueueName::as_str))
            .bind(options.data.as_ref().map(ToString::to_string))
            .bind(options.created_before)
            .bind(options.ids.as_deref())
            .bind(i64::from(limit))
            .fetch_all(self.pool())
            .await?;
        Ok(rows.into_iter().collect())
    }

    /// Singleton keys whose failed job holds back a key_strict_fifo queue, in order.
    pub async fn get_blocked_keys(
        &self,
        name: &str,
        after: Option<&str>,
        limit: Option<u32>,
    ) -> Result<Vec<String>, Error> {
        let queue = self.queue_cache(&QueueName::try_from(name)?).await?;
        if queue.policy() != QueuePolicy::KeyStrictFifo {
            return Err(Error::InvalidOption {
                option: "policy",
                rule: "blocked keys exist only in key_strict_fifo queues",
            });
        }
        sqlx::query_scalar(safe(plan::get_blocked_keys(
            self.schema(),
            queue.table(),
        )))
        .bind(queue.name().as_str())
        .bind(after)
        .bind(i64::from(limit.unwrap_or(1000)))
        .fetch_all(self.pool())
        .await
        .map_err(Error::from)
    }
}

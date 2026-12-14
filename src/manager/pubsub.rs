use chrono::{DateTime, Utc};
use serde_json::Value;

use crate::{
    Error, PgBoss,
    db::{Db, safe},
    domain::{EventName, QueueName, SendOptions, Subscription},
    plans::pubsub as plan,
    telemetry::{Attempted, Operation},
};

const SUBSCRIPTION_QUEUE_KEY: &str = "subscription_name_fkey";

type SubscriptionRow = (
    String,
    String,
    DateTime<Utc>,
    DateTime<Utc>,
);

impl PgBoss {
    /// Subscribes a queue to an event, so every job published to the event is also sent to it.
    pub async fn subscribe(&self, event: &str, name: &str) -> Result<(), Error> {
        self.subscription_command(
            plan::subscribe(self.schema()),
            event,
            name,
        )
        .await
    }

    /// Removes a queue's subscription to an event.
    pub async fn unsubscribe(&self, event: &str, name: &str) -> Result<(), Error> {
        self.subscription_command(
            plan::unsubscribe(self.schema()),
            event,
            name,
        )
        .await
    }

    /// Lists subscriptions ordered by event then queue, optionally for one event and a page after
    /// an `(event, queue)` pair.
    pub async fn get_subscriptions(
        &self,
        event: Option<&str>,
        after: Option<(&str, &str)>,
        limit: Option<u32>,
    ) -> Result<Vec<Subscription>, Error> {
        let event = event.map(EventName::try_from).transpose()?;
        let rows: Vec<SubscriptionRow> = sqlx::query_as(safe(plan::get_subscriptions(
            self.schema(),
        )))
        .bind(event.as_ref().map(EventName::as_str))
        .bind(after.map(|(event, _)| event))
        .bind(after.map(|(_, name)| name))
        .bind(limit.map(i64::from))
        .fetch_all(self.pool())
        .await?;
        rows.into_iter()
            .map(
                |(event, name, created_on, updated_on)| {
                    Ok(Subscription {
                        event: EventName::try_from(event.as_str())?,
                        name: QueueName::try_from(name)?,
                        created_on,
                        updated_on,
                    })
                },
            )
            .collect()
    }

    /// Sends a job to every queue subscribed to an event. Queues deleted since they subscribed are
    /// skipped; any other failure is reported once all queues were tried.
    pub async fn publish(
        &self,
        event: &str,
        data: impl Into<Option<Value>>,
        options: SendOptions,
    ) -> Result<(), Error> {
        self.publish_on(
            &mut self.pool(),
            event,
            data.into(),
            options,
        )
        .await
    }

    pub(crate) async fn publish_on(
        &self,
        db: &mut impl Db,
        event: &str,
        data: Option<Value>,
        options: SendOptions,
    ) -> Result<(), Error> {
        let event = EventName::try_from(event)?;
        self.telemetry()
            .send(
                Operation::Publish,
                Some(event.as_str()),
                Attempted::Jobs(0),
                |_: &()| Vec::new(),
                |_| self.publish_to_subscribers(db, &event, data, options),
            )
            .await
    }

    /// Sends the event to every queue subscribed to it. Counts no jobs of its own: each send
    /// records the job it creates.
    async fn publish_to_subscribers(
        &self,
        db: &mut impl Db,
        event: &EventName,
        data: Option<Value>,
        options: SendOptions,
    ) -> Result<(), Error> {
        let names: Vec<String> = sqlx::query_scalar(safe(plan::queues_for_event(
            self.schema(),
        )))
        .bind(event.as_str())
        .fetch_all(db.exec())
        .await?;
        let mut failures = Vec::new();
        for name in names {
            match self.send_on(db, &name, data.clone(), options.clone()).await {
                Ok(_) | Err(Error::QueueNotFound(_)) => {}
                Err(error) => failures.push((name, error.to_string())),
            }
        }
        match failures.is_empty() {
            true => Ok(()),
            false => Err(Error::PublishFailed {
                event: event.to_string(),
                failures,
            }),
        }
    }

    async fn subscription_command(
        &self,
        sql: String,
        event: &str,
        name: &str,
    ) -> Result<(), Error> {
        let event = EventName::try_from(event)?;
        let name = QueueName::try_from(name)?;
        sqlx::query(safe(sql))
            .bind(event.as_str())
            .bind(name.as_str())
            .execute(self.pool())
            .await
            .map(drop)
            .map_err(|error| {
                match error
                    .as_database_error()
                    .and_then(|database| database.constraint())
                {
                    Some(SUBSCRIPTION_QUEUE_KEY) => Error::QueueNotFound(name.to_string()),
                    _ => Error::from(error),
                }
            })
    }
}

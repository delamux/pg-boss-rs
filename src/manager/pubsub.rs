use serde_json::Value;

use crate::{
    Error, Payload, PgBoss,
    db::{Db, Statement},
    domain::{EventName, Page, QueueName, SendOptions, Subscription, Timestamp},
    plans::pubsub as plan,
    telemetry::{Attempted, Operation},
};

const SUBSCRIPTION_QUEUE_KEY: &str = "subscription_name_fkey";

type SubscriptionRow = (String, String, Timestamp, Timestamp);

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

    /// Lists subscriptions ordered by event then queue. The page cursor is an `(event, queue)`
    /// pair; with no limit, the page holds every subscription after it.
    pub async fn subscriptions(
        &self,
        page: Page<(String, String)>,
    ) -> Result<Vec<Subscription>, Error> {
        self.query_subscriptions(None, &page).await
    }

    /// Lists the subscriptions to one event ordered by queue, like [`PgBoss::subscriptions`].
    pub async fn event_subscriptions(
        &self,
        event: &str,
        page: Page<(String, String)>,
    ) -> Result<Vec<Subscription>, Error> {
        self.query_subscriptions(Some(event), &page).await
    }

    async fn query_subscriptions(
        &self,
        event: Option<&str>,
        page: &Page<(String, String)>,
    ) -> Result<Vec<Subscription>, Error> {
        let event = event.map(EventName::try_from).transpose()?;
        let rows: Vec<SubscriptionRow> = Statement::new(plan::get_subscriptions(self.schema()))
            .bind(event.as_ref().map(EventName::as_str))
            .bind(page.cursor().map(|(event, _)| event.as_str()))
            .bind(page.cursor().map(|(_, name)| name.as_str()))
            .bind(page.size().map(i64::from))
            .fetch_all(&mut self.pool())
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
        data: impl Into<Option<Payload>>,
    ) -> Result<(), Error> {
        self.publish_with(event, data, SendOptions::default()).await
    }

    /// Like [`PgBoss::publish`], sending every job with `options`.
    pub async fn publish_with(
        &self,
        event: &str,
        data: impl Into<Option<Payload>>,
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
        let names: Vec<String> = Statement::new(plan::queues_for_event(self.schema()))
            .bind(event.as_str())
            .fetch_scalars(db)
            .await?;
        let mut failures = Vec::new();
        for name in names {
            match self.send_on(db, &name, data.clone(), options.clone()).await {
                Ok(_) | Err(Error::QueueNotFound(_)) => {}
                Err(error) => failures.push((name, error.to_string())),
            }
        }
        if !failures.is_empty() {
            return Err(Error::PublishFailed {
                event: event.to_string(),
                failures,
            });
        }
        Ok(())
    }

    async fn subscription_command(
        &self,
        sql: String,
        event: &str,
        name: &str,
    ) -> Result<(), Error> {
        let event = EventName::try_from(event)?;
        let name = QueueName::try_from(name)?;
        Statement::new(sql)
            .bind(event.as_str())
            .bind(name.as_str())
            .execute(&mut self.pool())
            .await
            .map(drop)
            .map_err(|error| match error.constraint() {
                Some(SUBSCRIPTION_QUEUE_KEY) => Error::QueueNotFound(name.to_string()),
                _ => error,
            })
    }
}

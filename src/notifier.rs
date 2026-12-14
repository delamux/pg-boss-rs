use std::time::Duration;

use sqlx::postgres::PgListener;
use tokio::task::JoinHandle;

use crate::{Error, PgBoss, db::safe, domain::QueueName, plans::notify::channel_name};

const RECONNECT_DELAY: Duration = Duration::from_secs(1);
const DELAY_SEPARATOR: char = '|';

/// Listens on the schema's channel and wakes the local workers of each queue it hears about.
pub(crate) fn spawn(boss: PgBoss) -> JoinHandle<()> {
    let mut shutdown = boss.shutdown_signal();
    tokio::spawn(async move {
        while !*shutdown.borrow() {
            let listened = tokio::select! {
                result = listen(&boss) => result,
                _ = shutdown.changed() => Ok(()),
            };
            boss.set_listening(false);
            if let Err(error) = listened {
                boss.event_bus().error("notify", &error);
                tokio::select! {
                    () = tokio::time::sleep(RECONNECT_DELAY) => {}
                    _ = shutdown.changed() => {}
                }
            }
        }
    })
}

async fn listen(boss: &PgBoss) -> Result<(), Error> {
    let channel: String = sqlx::query_scalar(safe(channel_name(boss.schema())))
        .fetch_one(boss.pool())
        .await?;
    let mut listener = PgListener::connect_with(boss.pool()).await?;
    listener.listen(&channel).await?;
    boss.set_listening(true);
    loop {
        let notification = listener.recv().await?;
        if let Some((name, delay)) = parse(notification.payload()) {
            wake(boss, name, delay);
        }
    }
}

fn wake(boss: &PgBoss, name: QueueName, delay: Option<Duration>) {
    match delay {
        None => boss.wake_workers(&name),
        Some(delay) => {
            let boss = boss.clone();
            tokio::spawn(async move {
                tokio::time::sleep(delay).await;
                boss.wake_workers(&name);
            });
        }
    }
}

/// Reads `queue` or `queue|milliseconds`, the payloads pg-boss sends.
fn parse(payload: &str) -> Option<(QueueName, Option<Duration>)> {
    let (name, delay) = payload
        .split_once(DELAY_SEPARATOR)
        .map_or((payload, None), |(name, delay)| {
            (name, Some(delay))
        });
    let delay = delay
        .map(|millis| millis.parse::<u64>().ok().map(Duration::from_millis))
        .unwrap_or(Some(Duration::ZERO))
        .filter(|delay| !delay.is_zero());
    QueueName::try_from(name).ok().map(|name| (name, delay))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_a_plain_queue_name() {
        let (name, delay) = parse("emails").unwrap();
        assert_eq!(name.as_str(), "emails");
        assert_eq!(delay, None);
    }

    #[test]
    fn reads_a_deferred_wakeup() {
        let (name, delay) = parse("emails|1500").unwrap();
        assert_eq!(name.as_str(), "emails");
        assert_eq!(delay, Some(Duration::from_millis(1500)));
    }

    #[test]
    fn ignores_payloads_that_are_not_queue_names() {
        assert!(parse("not a queue!").is_none());
    }
}

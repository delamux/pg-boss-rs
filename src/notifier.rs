//! The LISTEN/NOTIFY listener. A NOTIFY is only a latency hint: it wakes workers so they fetch
//! sooner than their polling interval. While the listener is down, workers poll.

use std::time::Duration;

use serde_json::json;
use sqlx::postgres::PgListener;
use tokio::{task::JoinHandle, time::Instant};

use crate::{
    Error, PgBoss,
    db::safe,
    domain::{QueueName, WarningType, lifecycle::listen_retry_delay},
    events::Event,
    plans::notify::channel_name,
};

const DELAY_SEPARATOR: char = '|';
/// Whether this session still listens on the channel: a silently dropped connection, or one that
/// lost its registration, fails it.
const HEARTBEAT: &str =
    "SELECT EXISTS (SELECT 1 FROM pg_listening_channels() AS active(channel) WHERE channel = $1)";
const HEARTBEAT_TIMED_OUT: &str = "heartbeat timed out";
const REGISTRATION_LOST: &str = "channel registration was lost";
const UNAVAILABLE_MESSAGE: &str =
    "Failed to start LISTEN/NOTIFY listener. Polling until a retry establishes it.";

/// What the listener went through since the client started.
#[derive(Debug, Default)]
struct Session {
    /// Connection attempts since start.
    attempts: u32,
    /// Attempts that failed since the last success, for the backoff.
    failures: u32,
    /// Whether the listener has been established once.
    established: bool,
}

/// Listens on the schema's channel and wakes the local workers of each queue it hears about.
/// A listener that fails is set up again, 1 second later, doubling to at most 30.
pub(crate) fn spawn(boss: PgBoss) -> JoinHandle<()> {
    let mut shutdown = boss.shutdown_signal();
    tokio::spawn(async move {
        let mut session = Session::default();
        while !*shutdown.borrow() {
            session.attempts += 1;
            let listened = tokio::select! {
                result = listen(&boss, &mut session) => result,
                _ = shutdown.changed() => Ok(()),
            };
            boss.set_listening(false);
            let Err(error) = listened else {
                continue;
            };
            if session.attempts == 1 {
                warn_unavailable(&boss, &error).await;
            }
            boss.event_bus().error("notify", &error);
            let wait = listen_retry_delay(session.failures);
            session.failures += 1;
            tokio::select! {
                () = tokio::time::sleep(wait) => {}
                _ = shutdown.changed() => {}
            }
        }
    })
}

/// Raised once per start, when the first attempt fails: the database or the network caused it.
async fn warn_unavailable(boss: &PgBoss, error: &Error) {
    let data = json!({
        "type": WarningType::ListenNotifyUnavailable.as_str(),
        "instance": boss.instance_id(),
        "error": error.to_string(),
    });
    boss.raise_warning(
        WarningType::ListenNotifyUnavailable,
        UNAVAILABLE_MESSAGE,
        data,
    )
    .await;
}

async fn listen(boss: &PgBoss, session: &mut Session) -> Result<(), Error> {
    let channel: String = sqlx::query_scalar(safe(channel_name(boss.schema())))
        .fetch_one(boss.pool())
        .await?;
    let mut listener = PgListener::connect_with(boss.pool()).await?;
    listener.listen(&channel).await?;
    session.failures = 0;
    boss.set_listening(true);
    if !session.established {
        session.established = true;
        boss.event_bus().emit(Event::Listening {
            attempts: session.attempts,
        });
    }
    // Notifications sent while the listener was down are lost: fetch now.
    boss.wake_notify_workers();
    let settings = boss.settings();
    let every = settings.notify_heartbeat_interval;
    let mut beats = tokio::time::interval_at(Instant::now() + every, every);
    loop {
        tokio::select! {
            received = listener.try_recv() => match received? {
                Some(notification) => {
                    if let Some((name, delay)) = parse(notification.payload()) {
                        wake(boss, name, delay);
                    }
                }
                // The driver reconnected and listens again; what was sent meanwhile is lost.
                None => boss.wake_notify_workers(),
            },
            _ = beats.tick() => {
                heartbeat(&mut listener, &channel, settings.notify_heartbeat_timeout).await?;
            }
        }
    }
}

async fn heartbeat(
    listener: &mut PgListener,
    channel: &str,
    within: Duration,
) -> Result<(), Error> {
    let listening = tokio::time::timeout(
        within,
        sqlx::query_scalar::<_, bool>(HEARTBEAT)
            .bind(channel)
            .fetch_one(&mut *listener),
    )
    .await
    .map_err(|_| Error::ListenerLost(HEARTBEAT_TIMED_OUT))??;
    listening
        .then_some(())
        .ok_or(Error::ListenerLost(REGISTRATION_LOST))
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

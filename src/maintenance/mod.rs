//! What runs in the background while a client is up: supervision and vacuum health, reindexing,
//! cron passes and the clock monitor, instance registration and LISTEN/NOTIFY.

pub(crate) mod claim_timer;
pub(crate) mod notifier;
pub(crate) mod nurse;
pub(crate) mod registrar;
pub(crate) mod supervisor;
pub(crate) mod timekeeper;
pub(crate) mod vacuum;

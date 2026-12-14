//! Which background passes a client is in the middle of.

use std::sync::atomic::{AtomicBool, Ordering};

/// A background pass a client can be running.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Pass {
    Maintenance,
    Bam,
    Flow,
    ClockCheck,
    Timekeeping,
}

impl Pass {
    const fn index(self) -> usize {
        match self {
            Self::Maintenance => 0,
            Self::Bam => 1,
            Self::Flow => 2,
            Self::ClockCheck => 3,
            Self::Timekeeping => 4,
        }
    }
}

/// One flag per pass, set while it runs, and the lock that keeps supervision passes apart.
#[derive(Debug, Default)]
pub(crate) struct Activity {
    running: [AtomicBool; 5],
    supervision: tokio::sync::Mutex<()>,
}

impl Activity {
    /// Marks `pass` running until the returned guard is dropped.
    pub(crate) fn enter(&self, pass: Pass) -> Running<'_> {
        self.flag(pass).store(true, Ordering::SeqCst);
        Running {
            flag: self.flag(pass),
        }
    }

    /// The supervision lock, now or not at all: the background pass skips while another runs.
    pub(crate) fn try_supervise(&self) -> Option<tokio::sync::MutexGuard<'_, ()>> {
        self.supervision.try_lock().ok()
    }

    /// The supervision lock, once the pass running now ends: an explicit pass waits for it.
    pub(crate) async fn supervise(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.supervision.lock().await
    }

    pub(crate) fn is_running(&self, pass: Pass) -> bool {
        self.flag(pass).load(Ordering::SeqCst)
    }

    fn flag(&self, pass: Pass) -> &AtomicBool {
        &self.running[pass.index()]
    }
}

/// Clears its pass's flag when dropped, however the pass ends.
#[must_use]
pub(crate) struct Running<'a> {
    flag: &'a AtomicBool,
}

impl Drop for Running<'_> {
    fn drop(&mut self) {
        self.flag.store(false, Ordering::SeqCst);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_pass_runs_until_its_guard_drops() {
        let activity = Activity::default();
        let running = activity.enter(Pass::Flow);
        assert!(activity.is_running(Pass::Flow));
        assert!(!activity.is_running(Pass::Bam));
        drop(running);
        assert!(!activity.is_running(Pass::Flow));
    }
}

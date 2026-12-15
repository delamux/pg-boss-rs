//! Locks on the crate's in-memory state, kept usable after a panic.

use std::sync::{Mutex, MutexGuard, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};

pub(crate) trait Locked<T> {
    fn locked(&self) -> MutexGuard<'_, T>;
}

pub(crate) trait Shared<T> {
    fn reading(&self) -> RwLockReadGuard<'_, T>;
    fn writing(&self) -> RwLockWriteGuard<'_, T>;
}

// A poisoned lock used to drop the update or read a default, silently: a drain could finish
// early, a group limit go unenforced, a worker go untracked. The state behind these locks holds
// no invariant a panicking writer can break halfway, so the guard is taken back instead.
impl<T> Locked<T> for Mutex<T> {
    fn locked(&self) -> MutexGuard<'_, T> {
        self.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl<T> Shared<T> for RwLock<T> {
    fn reading(&self) -> RwLockReadGuard<'_, T> {
        self.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn writing(&self) -> RwLockWriteGuard<'_, T> {
        self.write().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use std::{
        panic,
        sync::{Mutex, RwLock},
    };

    use super::*;

    #[test]
    fn a_poisoned_lock_still_hands_out_its_state() {
        let counter = Mutex::new(1);
        let _ = panic::catch_unwind(|| {
            let mut held = counter
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            *held = 2;
            panic!("poisons the lock");
        });
        assert!(counter.is_poisoned());
        assert_eq!(*counter.locked(), 2);
    }

    #[test]
    fn a_poisoned_read_write_lock_still_hands_out_its_state() {
        let counter = RwLock::new(1);
        let _ = panic::catch_unwind(|| {
            let mut held = counter
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            *held = 2;
            panic!("poisons the lock");
        });
        assert!(counter.is_poisoned());
        *counter.writing() += 1;
        assert_eq!(*counter.reading(), 3);
    }
}

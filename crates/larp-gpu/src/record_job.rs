//! XTaskQueue callbacks observed by CNF. A title-private scheduler need not use this API.
use std::cell::Cell;
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Clone, Copy, Default, Debug, Eq, PartialEq)]
pub struct Job {
    pub(crate) id: u64,
    pub(crate) enqueue: u64,
    pub(crate) producer: u32,
    pub(crate) claim: u64,
    pub(crate) worker: u32,
    pub(crate) mode: u8,
}

thread_local! { static ACTIVE: Cell<Job> = const { Cell::new(Job::empty()) }; }

impl Job {
    const fn empty() -> Self {
        Self { id: 0, enqueue: 0, producer: 0, claim: 0, worker: 0, mode: 0 }
    }

    /// Called just after publication while the queue mutex is still held.
    /// For an immediate callback this is its direct dispatch time.
    pub fn published(&mut self, mode: u8) {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        if crate::list_handoff::jobs_enabled() {
            self.id = NEXT.fetch_add(1, Ordering::Relaxed);
            self.enqueue = crate::list_handoff::now();
            self.producer = crate::host::thread_id();
            self.mode = mode;
        }
    }

    /// Called directly after a successful pop, before releasing the queue mutex.
    pub fn claimed(&mut self) {
        if self.id != 0 {
            self.claim = crate::list_handoff::now();
            self.worker = crate::host::thread_id();
        }
    }

    pub fn dispatch<R>(self, canceled: bool, run: impl FnOnce() -> R) -> R {
        if !crate::list_handoff::jobs_enabled() { return run() }
        let scope = if canceled || self.claim == 0 { Self::empty() } else { self };
        scope.within(run)
    }

    fn within<R>(self, run: impl FnOnce() -> R) -> R {
        struct Restore(Job);
        impl Drop for Restore {
            fn drop(&mut self) { ACTIVE.set(self.0); }
        }
        let _restore = Restore(ACTIVE.replace(self));
        run()
    }
}

pub(crate) fn current() -> Job { ACTIVE.get() }

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nesting_and_unwind_restore_the_matching_callback() {
        let outer = Job { id: 1, ..Job::empty() };
        let inner = Job { id: 2, ..Job::empty() };
        outer.within(|| {
            assert_eq!(current(), outer);
            let _ = std::panic::catch_unwind(|| inner.within(|| {
                assert_eq!(current(), inner);
                panic!("test callback");
            }));
            assert_eq!(current(), outer);
            Job::empty().within(|| assert_eq!(current().id, 0));
            assert_eq!(current(), outer);
        });
        assert_eq!(current().id, 0);
    }
}

//! Exclusive CPU wall time between acquiring Host::submitted and sending each
//! native group. Only the submitting thread owns this clock. Nested phases
//! replace their parent until they finish; unlabelled time stays unclassified.
use std::cell::RefCell;
use std::marker::PhantomData;
use std::rc::Rc;

#[derive(Clone, Copy)]
pub(crate) enum Kind {
    Dependency,
    Descriptor,
    Upload,
    Snapshot,
    Prepare,
    Queue,
    Retirement,
}

pub(super) type Totals = [u64; 7];
pub(super) const COLUMNS: &str = "prep_dependency_us,prep_descriptor_us,prep_upload_us,prep_snapshot_us,prep_prepare_us,prep_queue_us,prep_retirement_us";

struct Clock {
    totals: Totals,
    kind: Option<Kind>,
    since: u64,
}

impl Clock {
    fn new(now: u64) -> Self {
        Self {
            totals: [0; 7],
            kind: None,
            since: now,
        }
    }

    fn advance(&mut self, end: u64) {
        if let Some(kind) = self.kind {
            self.totals[kind as usize] += end.saturating_sub(self.since);
        }
        self.since = end;
    }

    fn switch(&mut self, next: Option<Kind>, now: u64) -> Option<Kind> {
        self.advance(now);
        std::mem::replace(&mut self.kind, next)
    }

    fn sent(&mut self, start: u64, returned: u64) -> Totals {
        self.advance(start);
        // ExecuteCommandLists already has a dedicated interval in the handoff CSV.
        self.since = returned;
        self.totals
    }
}

thread_local! { static CLOCK: RefCell<Option<Clock>> = const { RefCell::new(None) }; }

// A guard must be dropped on the thread whose clock it started.
pub(crate) struct Submission {
    active: bool,
    previous: Option<Clock>,
    _same_thread: PhantomData<Rc<()>>,
}

pub(crate) fn begin() -> Submission {
    let active = crate::list_handoff::phases_enabled();
    let previous = if active {
        CLOCK.with_borrow_mut(|slot| {
            let now = crate::list_handoff::now();
            if let Some(parent) = slot {
                parent.advance(now);
            }
            slot.replace(Clock::new(now))
        })
    } else {
        None
    };
    Submission {
        active,
        previous,
        _same_thread: PhantomData,
    }
}

impl Drop for Submission {
    fn drop(&mut self) {
        if self.active {
            CLOCK.with_borrow_mut(|slot| {
                if let Some(previous) = &mut self.previous {
                    previous.since = crate::list_handoff::now();
                }
                *slot = self.previous.take();
            });
        }
    }
}

pub(crate) struct Phase {
    previous: Option<Option<Kind>>,
    _same_thread: PhantomData<Rc<()>>,
}

#[must_use]
pub(crate) fn scope(kind: Kind) -> Phase {
    let previous = if crate::list_handoff::phases_enabled() {
        CLOCK.with_borrow_mut(|slot| {
            slot.as_mut()
                .map(|clock| clock.switch(Some(kind), crate::list_handoff::now()))
        })
    } else {
        None
    };
    Phase {
        previous,
        _same_thread: PhantomData,
    }
}

impl Drop for Phase {
    fn drop(&mut self) {
        if let Some(previous) = self.previous {
            CLOCK.with_borrow_mut(|slot| {
                if let Some(clock) = slot {
                    clock.switch(previous, crate::list_handoff::now());
                }
            });
        }
    }
}

pub(super) fn at_send(start: u64, returned: u64) -> Totals {
    CLOCK.with_borrow_mut(|slot| {
        slot.as_mut()
            .map_or([0; 7], |clock| clock.sent(start, returned))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nested_scopes_are_exclusive_and_native_groups_are_excluded() {
        let mut clock = Clock::new(100);
        let root = clock.switch(Some(Kind::Prepare), 102);
        let parent = clock.switch(Some(Kind::Dependency), 111);
        clock.switch(parent, 124);
        assert_eq!(clock.sent(130, 180), [13, 0, 0, 0, 15, 0, 0]);
        let parent = clock.switch(Some(Kind::Descriptor), 182);
        clock.switch(parent, 188);
        clock.switch(root, 192);
        assert_eq!(clock.sent(199, 211), [13, 6, 0, 0, 21, 0, 0]);
    }
}

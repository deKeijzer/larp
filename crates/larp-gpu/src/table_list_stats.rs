//! CPU preparation of graphics descriptor lists. Work counts describe timed
//! calls only; table_calls includes timed and untimed calls. Elapsed times
//! include retries and failed preparations.
use std::cell::Cell;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering::Relaxed};
use std::sync::{LazyLock, Mutex};
use std::time::Instant;

use crate::host::HostList;

static FAST: LazyLock<bool> = LazyLock::new(|| enabled("LARP_FAST_TABLE_LISTS"));
static TRACE: LazyLock<bool> = LazyLock::new(|| enabled("LARP_TRACE_TABLE_LISTS"));
static THREAD_SEED: AtomicU32 = AtomicU32::new(1);
static CALLS: AtomicU64 = AtomicU64::new(0);
static WINDOW: LazyLock<Mutex<Window>> = LazyLock::new(Default::default);

fn enabled(name: &str) -> bool { std::env::var_os(name).is_some_and(|v| v == "1") }

pub(crate) fn fast() -> bool { *FAST }

struct Sampler {
    pending: Cell<u64>,
    left: Cell<u32>,
    random: Cell<u32>,
}

impl Sampler {
    fn select(&self) -> bool {
        let pending = self.pending.get() + 1;
        if pending == 64 {
            CALLS.fetch_add(pending, Relaxed);
            self.pending.set(0);
        } else {
            self.pending.set(pending);
        }
        let left = self.left.get();
        if left != 0 {
            self.left.set(left - 1);
            return false;
        }
        let mut r = self.random.get();
        r ^= r << 13;
        r ^= r >> 17;
        r ^= r << 5;
        self.random.set(r);
        self.left.set(64 + (r >> 25));
        true
    }
}
impl Drop for Sampler {
    fn drop(&mut self) { CALLS.fetch_add(self.pending.get(), Relaxed); }
}

thread_local! {
    static SAMPLER: Sampler = {
        let seed = THREAD_SEED.fetch_add(1, Relaxed).wrapping_mul(0x9e3779b9) | 1;
        Sampler { pending: Cell::new(0), left: Cell::new(seed >> 25), random: Cell::new(seed) }
    };
}

#[derive(Default)]
struct Work {
    built_tables: u64,
    built_entries: u64,
    owe_rescans_skipped: u64,
    owe_entries_skipped: u64,
    view_scans_skipped: u64,
    view_slots_skipped: u64,
}

#[derive(Default)]
struct Window {
    samples: u64,
    elapsed_ns: u64,
    work: Work,
}

pub(crate) struct Timing {
    started: Option<Instant>,
    work: Work,
}

impl Timing {
    pub(crate) fn begin(compute: bool) -> Self {
        let take = !compute && *TRACE && SAMPLER.with(Sampler::select);
        Self { started: take.then(Instant::now), work: Work::default() }
    }

    pub(crate) fn built(&mut self, entries: usize, fused: bool) {
        if self.started.is_some() {
            self.work.built_tables += 1;
            self.work.built_entries += entries as u64;
            if fused {
                self.work.owe_rescans_skipped += 1;
                self.work.owe_entries_skipped += entries as u64;
            }
        }
    }

    pub(crate) fn skipped_views(&mut self, len: usize) {
        if self.started.is_some() && len != 0 {
            self.work.view_scans_skipped += 1;
            self.work.view_slots_skipped += len as u64;
        }
    }

    pub(crate) fn finish(self, list: &HostList) {
        let Some(started) = self.started else { return };
        let elapsed = started.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
        list.handoff.table_sample(elapsed);
        let mut w = WINDOW.lock().unwrap_or_else(|e| e.into_inner());
        w.samples += 1;
        w.elapsed_ns += elapsed;
        w.work.built_tables += self.work.built_tables;
        w.work.built_entries += self.work.built_entries;
        w.work.owe_rescans_skipped += self.work.owe_rescans_skipped;
        w.work.owe_entries_skipped += self.work.owe_entries_skipped;
        w.work.view_scans_skipped += self.work.view_scans_skipped;
        w.work.view_slots_skipped += self.work.view_slots_skipped;
    }
}

pub(crate) fn report() {
    if !*TRACE { return; }
    let w = std::mem::take(&mut *WINDOW.lock().unwrap_or_else(|e| e.into_inner()));
    tracing::info!(frame = crate::frame::current(), fast = u64::from(fast()),
        table_calls = CALLS.swap(0, Relaxed), table_samples = w.samples, table_sample_ns = w.elapsed_ns,
        built_tables = w.work.built_tables, built_entries = w.work.built_entries,
        owe_rescans_skipped = w.work.owe_rescans_skipped, owe_entries_skipped = w.work.owe_entries_skipped,
        view_scans_skipped = w.work.view_scans_skipped, view_slots_skipped = w.work.view_slots_skipped,
        "descriptor tables: recording sample");
}

//! Optional graphics-bind telemetry. Count in thread-local batches and time only
//! a small, jittered sample. No formatting or output on the recording threads.
use std::cell::{Cell, RefCell};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{LazyLock, Mutex};
use std::time::Instant;

static ENABLED: LazyLock<bool> = LazyLock::new(||
    std::env::var("LARP_TRACE_DRAW_CONSTANTS").as_deref() == Ok("1")
);
const BIND: usize = 0;
const REUSE: usize = 1;
const REBUILD: usize = 2;
const DYNAMIC: usize = 3;
static STREAM: AtomicU32 = AtomicU32::new(1);

#[derive(Clone, Copy, Default)]
struct Metric {
    calls: u64,
    timed: u64,
    ns: u64,
    words: u64,
}
impl Metric {
    fn add(&mut self, value: Self) {
        self.calls += value.calls;
        self.timed += value.timed;
        self.ns += value.ns;
        self.words += value.words;
    }
}

#[derive(Default)]
struct Batch {
    entries: [Metric; 4],
    pending: u32,
}
static TOTAL: Mutex<[Metric; 4]> = Mutex::new([Metric { calls: 0, timed: 0, ns: 0, words: 0 }; 4]);

impl Batch {
    fn flush(&mut self) {
        if self.pending == 0 { return; }
        let mut total = TOTAL.lock().unwrap_or_else(|e| e.into_inner());
        for (out, src) in total.iter_mut().zip(&mut self.entries) {
            out.add(std::mem::take(src));
        }
        self.pending = 0;
    }
}
impl Drop for Batch {
    fn drop(&mut self) { self.flush(); }
}

struct Sampling {
    left: Cell<u32>,
    rng: Cell<u32>,
}
impl Sampling {
    fn new() -> Self {
        let seed = STREAM.fetch_add(1, Ordering::Relaxed).wrapping_mul(0x9e3779b9) | 1;
        Self { left: Cell::new(seed >> 25), rng: Cell::new(seed) }
    }
    fn select(&self) -> bool {
        let left = self.left.get();
        if left != 0 {
            self.left.set(left - 1);
            return false;
        }
        let mut x = self.rng.get();
        x ^= x << 13;
        x ^= x >> 17;
        x ^= x << 5;
        self.rng.set(x);
        // Roughly one sample per 128 events, without phase-locking to stage order.
        self.left.set(64 + (x >> 25));
        true
    }
}
thread_local! {
    static BLOCK_SAMPLING: Sampling = Sampling::new();
    static BIND_SAMPLING: Sampling = Sampling::new();
    static LOCAL: RefCell<Batch> = RefCell::new(Batch::default());
}

fn add(index: usize, words: u32, started: Option<Instant>) {
    let ns = started.map(|t| t.elapsed().as_nanos() as u64);
    LOCAL.with_borrow_mut(|batch| {
        let m = &mut batch.entries[index];
        m.calls += 1;
        m.words += u64::from(words);
        if let Some(ns) = ns { m.timed += 1; m.ns += ns; }
        batch.pending += 1;
        if batch.pending == 512 { batch.flush(); }
    });
}

pub(crate) enum BlockTiming {
    Off,
    Count(Option<Instant>),
}
pub(crate) fn begin(compute: bool) -> BlockTiming {
    if compute || !*ENABLED { return BlockTiming::Off; }
    BlockTiming::Count(BLOCK_SAMPLING.with(|s| s.select().then(Instant::now)))
}
impl BlockTiming {
    pub(crate) fn finish(self, eligible: bool, reused: bool, words: u32) {
        if let Self::Count(started) = self {
            let index = if reused { REUSE } else if eligible { REBUILD } else { DYNAMIC };
            add(index, words, started);
        }
    }
}

pub(crate) struct BindTiming(BlockTiming);
pub(crate) fn begin_bind(compute: bool) -> BindTiming {
    if compute || !*ENABLED { return BindTiming(BlockTiming::Off); }
    BindTiming(BlockTiming::Count(BIND_SAMPLING.with(|s| s.select().then(Instant::now))))
}
impl Drop for BindTiming {
    fn drop(&mut self) {
        if let BlockTiming::Count(started) = self.0 { add(BIND, 0, started); }
    }
}

pub(crate) fn report() {
    if !*ENABLED { return; }
    // Interval totals can lag by at most 511 events per active recording thread.
    let v = std::mem::take(&mut *TOTAL.lock().unwrap_or_else(|e| e.into_inner()));
    let [bind, hit, rebuilt, dynamic] = v;
    tracing::info!(
        frame = crate::frame::current(), draws_total = crate::draw::drawn(),
        graphics_binds = bind.calls, bind_samples = bind.timed, bind_sample_ns = bind.ns,
        eligible = hit.calls + rebuilt.calls, reused = hit.calls, rebuilt = rebuilt.calls,
        dynamic = dynamic.calls, words_reused = hit.words, words_rebuilt = rebuilt.words,
        reuse_samples = hit.timed, reuse_sample_ns = hit.ns,
        rebuild_samples = rebuilt.timed, rebuild_sample_ns = rebuilt.ns,
        dynamic_samples = dynamic.timed, dynamic_sample_ns = dynamic.ns,
        "draw constants: graphics bind sample"
    );
}

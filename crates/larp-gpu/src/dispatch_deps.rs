//! Sparse recordings of binding dependencies paired with native GPU command timestamps.
//! The sampling epoch is the title's Present count at the first intercepted command.
//! A list can span Presents; this is not a GPU frame boundary.
use crate::cardzones::Stamps;
use crate::host::HostList;
use std::io::{BufWriter, Write};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Mutex, OnceLock, RwLock, mpsc};

const EVENTS: usize = 512;
const MAX_REFS: usize = 128;
const MAX_HEAPS: usize = 96;
const SAMPLE_PERIOD: u64 = 127;
const MAX_OUTPUT: u64 = 128 << 20;
const NO: u64 = 1;
static LIVE_HEAPS: AtomicUsize = AtomicUsize::new(0);
static ENABLED: AtomicBool = AtomicBool::new(false);
static SINK: OnceLock<Sink> = OnceLock::new();

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Access {
    pub object: u64,
    pub start: u64,
    pub len: u64,
    pub mode: u8,
}

struct TimestampStorage(Stamps);
// The readback pointer in Stamps is protected by OnList::state. All native use and
// reads use its recording/landing lifecycle and the repeated-submission guard.
unsafe impl Send for TimestampStorage {}
struct Heap(Option<TimestampStorage>);
static IDLE_HEAPS: Mutex<Vec<TimestampStorage>> = Mutex::new(Vec::new());
impl Drop for Heap {
    fn drop(&mut self) {
        if let Some(heap) = self.0.take() {
            IDLE_HEAPS
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .push(heap);
        }
    }
}
impl Heap {
    fn new() -> Option<Self> {
        if let Some(heap) = IDLE_HEAPS.lock().unwrap_or_else(|p| p.into_inner()).pop() {
            return Some(Self(Some(heap)));
        }
        LIVE_HEAPS
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                (n < MAX_HEAPS).then_some(n + 1)
            })
            .ok()?;
        let heap = Stamps::for_dependencies(2 * EVENTS as u32);
        if heap.is_none() {
            LIVE_HEAPS.fetch_sub(1, Ordering::Relaxed);
        }
        heap.map(|h| Self(Some(TimestampStorage(h))))
    }
    fn stamps(&self) -> &Stamps {
        &self.0.as_ref().unwrap().0
    }
}

struct Event {
    work: u64,
    kind: &'static str,
    shader: u64,
    accesses: Vec<Access>,
    unknown: u32,
    begin: u32,
    end: Option<u32>,
}

#[derive(Default)]
struct Recording {
    boundary_pending: bool,
    heap: Option<Heap>,
    tried_heap: bool,
    events: Vec<Event>,
    issued: u32,
    resolved: u32,
    dropped: u64,
    submissions: u32,
}

#[derive(Default)]
pub(crate) struct OnList {
    // 0 undecided, 1 skipped, 2+ sampled at title frame (value-2).
    selection: AtomicU64,
    state: Mutex<Recording>,
}

impl OnList {
    #[cfg(test)]
    pub(crate) fn select_for_test(&self, frame: u64) {
        self.selection.store(frame + 2, Ordering::Relaxed);
    }

    pub(crate) fn reset(&self) {
        if self.selection.swap(0, Ordering::Relaxed) > NO {
            *self.state.lock().unwrap_or_else(|p| p.into_inner()) = Recording::default();
        }
    }
}

#[inline]
pub(crate) fn sampled(list: &HostList) -> bool {
    if !ENABLED.load(Ordering::Relaxed) {
        return false;
    }
    let select = &list.deps.selection;
    let choice = select.load(Ordering::Relaxed);
    if choice != 0 {
        return choice > NO;
    }
    let frame = crate::queue::presented();
    let choice = if frame >= SAMPLE_PERIOD && frame % SAMPLE_PERIOD < 2 {
        frame + 2
    } else {
        NO
    };
    match select.compare_exchange(0, choice, Ordering::Relaxed, Ordering::Relaxed) {
        Ok(_) => choice > NO,
        Err(other) => other > NO,
    }
}

#[inline]
pub(crate) fn was_sampled(list: &HostList) -> bool {
    list.deps.selection.load(Ordering::Relaxed) > NO
}

/// A barrier precedes the next observed command. It carries no GPU query of its own.
#[inline]
pub(crate) fn ordering_boundary(list: &HostList) {
    if sampled(list) {
        list.deps
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .boundary_pending = true;
    }
}

pub(crate) fn begin(
    list: &HostList,
    kind: &'static str,
    shader: u64,
    accesses: Vec<Access>,
    unknown: u32,
) -> Option<u32> {
    begin_with_work(list, kind, shader, accesses, unknown, 0)
}

/// Stable signature of direct native arguments. Zero is reserved for opaque workloads.
pub(crate) fn work_tag(words: &[u64]) -> u64 {
    let mut hash = 0xcbf29ce484222325_u64;
    for word in words {
        for byte in word.to_le_bytes() {
            hash = (hash ^ u64::from(byte)).wrapping_mul(0x100000001b3);
        }
    }
    hash.max(1)
}

pub(crate) fn begin_with_work(
    list: &HostList,
    kind: &'static str,
    shader: u64,
    mut accesses: Vec<Access>,
    mut unknown: u32,
    work: u64,
) -> Option<u32> {
    if !sampled(list) {
        return None;
    }
    let mut r = list.deps.state.lock().unwrap_or_else(|p| p.into_inner());
    if !r.tried_heap {
        r.tried_heap = true;
        r.heap = Heap::new();
    }
    if r.events.len() >= EVENTS || r.heap.is_none() {
        r.dropped += 1;
        return None;
    }
    if accesses.len() > MAX_REFS {
        accesses.truncate(MAX_REFS);
        unknown |= 1 << 30;
    }
    if std::mem::take(&mut r.boundary_pending) {
        unknown |= 1 << 31;
    }
    let begin = r.issued;
    let index = r.events.len() as u32;
    r.heap.as_ref()?.stamps().mark(&list.list, begin);
    r.issued += 1;
    r.events.push(Event {
        work,
        kind,
        shader,
        accesses,
        unknown,
        begin,
        end: None,
    });
    Some(index)
}

#[inline]
pub(crate) fn end(list: &HostList, token: Option<u32>) {
    let Some(index) = token else { return };
    let mut r = list.deps.state.lock().unwrap_or_else(|p| p.into_inner());
    if r.events.get(index as usize).is_none_or(|e| e.end.is_some()) {
        r.dropped += 1;
        return;
    }
    let at = r.issued;
    if let Some(heap) = &r.heap {
        heap.stamps().mark(&list.list, at);
    }
    r.issued += 1;
    r.events[index as usize].end = Some(at);
}

pub(crate) fn close(list: &HostList) {
    if !was_sampled(list) {
        return;
    }
    let mut r = list.deps.state.lock().unwrap_or_else(|p| p.into_inner());
    if r.issued > 0
        && let Some(heap) = &r.heap
    {
        heap.stamps().resolve(&list.list, r.issued);
        r.resolved = r.issued;
    }
}

pub(crate) fn will_submit(list: &HostList) {
    if was_sampled(list) {
        let mut r = list.deps.state.lock().unwrap_or_else(|p| p.into_inner());
        r.submissions = r.submissions.saturating_add(1);
    }
}

struct Row {
    work: u64,
    kind: &'static str,
    shader: u64,
    unknown: u32,
    begin: u64,
    end: u64,
    refs: Vec<Access>,
}
struct Batch {
    frame: u64,
    queue: usize,
    submission: u64,
    recording: u64,
    dropped: u64,
    anchor: u64,
    hz: u64,
    rows: Vec<Row>,
}
static HZ: [OnceLock<u64>; 2] = [const { OnceLock::new() }; 2];

pub(crate) fn landed(queue: usize, submission: u64, list: &HostList, anchor: impl FnOnce() -> u64) {
    let Some(sink) = SINK.get() else { return };
    let mut r = list.deps.state.lock().unwrap_or_else(|p| p.into_inner());
    let single = r.submissions == 1 && r.resolved > 0 && r.heap.is_some();
    let anchor = if single { anchor() } else { 0 };
    let mut batch = Batch {
        frame: list
            .deps
            .selection
            .load(Ordering::Relaxed)
            .saturating_sub(2),
        queue,
        submission,
        recording: list.id(),
        dropped: r.dropped + u64::from(!single),
        anchor,
        hz: *HZ[queue].get_or_init(|| {
            crate::host::host()
                .and_then(|h| h.queue_clock(queue))
                .map_or(0, |p| p.1)
        }),
        rows: Vec::new(),
    };
    if single {
        let events = std::mem::take(&mut r.events);
        let heap = r.heap.as_ref().unwrap().stamps();
        for e in events {
            // Only issued query indexes are resolved. An unmatched begin has no end sample.
            let begin = unsafe { heap.landed_tick(e.begin) };
            let end = e.end.map_or(0, |i| unsafe { heap.landed_tick(i) });
            batch.rows.push(Row {
                work: e.work,
                kind: e.kind,
                shader: e.shader,
                unknown: e.unknown,
                begin,
                end,
                refs: e.accesses,
            });
        }
    }
    drop(r);
    if let Some(tx) = sink.tx.read().unwrap_or_else(|p| p.into_inner()).as_ref()
        && tx.try_send(batch).is_err()
    {
        sink.lost.fetch_add(1, Ordering::Relaxed);
    }
}

struct Sink {
    tx: RwLock<Option<mpsc::SyncSender<Batch>>>,
    lost: AtomicU64,
}
pub(crate) struct Guard(Option<std::thread::JoinHandle<()>>);

pub(crate) fn start() -> Guard {
    let Some(path) = std::env::var_os("LARP_DISPATCH_DEPS").filter(|p| !p.is_empty()) else {
        return Guard(None);
    };
    if !crate::cardzones::times() {
        tracing::warn!("dispatch dependencies require LARP_CARD_TIMES");
        return Guard(None);
    }
    let mut out = match std::fs::File::create_new(&path) {
        Ok(file) => BufWriter::new(file),
        Err(e) => {
            tracing::warn!(?path,%e,"cannot create dispatch dependency trace");
            return Guard(None);
        }
    };
    if writeln!(out, "frame,queue,submission,recording,op,kind,shader,unknown,dropped,list_tick,begin_tick,end_tick,hz,accesses,lost_batches,workload_tag").and_then(|_| out.flush()).is_err() { return Guard(None); }
    let (tx, rx) = mpsc::sync_channel(16);
    if SINK
        .set(Sink {
            tx: RwLock::new(Some(tx)),
            lost: AtomicU64::new(0),
        })
        .is_err()
    {
        return Guard(None);
    }
    match std::thread::Builder::new()
        .name("CNF dispatch trace".into())
        .spawn(move || {
            if let Err(e) = write_batches(out, rx) {
                tracing::warn!(%e,"dispatch dependency trace write failed");
            }
            ENABLED.store(false, Ordering::Release);
        }) {
        Ok(h) => {
            ENABLED.store(true, Ordering::Release);
            tracing::info!(?path, "dispatch dependency GPU timestamps enabled");
            Guard(Some(h))
        }
        Err(e) => {
            tracing::warn!(%e,"dispatch dependency writer unavailable");
            Guard(None)
        }
    }
}
impl Drop for Guard {
    fn drop(&mut self) {
        if let Some(h) = self.0.take() {
            ENABLED.store(false, Ordering::Release);
            SINK.get()
                .unwrap()
                .tx
                .write()
                .unwrap_or_else(|p| p.into_inner())
                .take();
            let _ = h.join();
        }
    }
}
fn write_batches(
    mut w: BufWriter<std::fs::File>,
    rx: mpsc::Receiver<Batch>,
) -> std::io::Result<()> {
    use std::io::Seek;
    let current_loss = || SINK.get().unwrap().lost.load(Ordering::Relaxed);
    while let Ok(b) = rx.recv() {
        let lost = current_loss();
        for (i, r) in b.rows.iter().enumerate() {
            write!(
                w,
                "{},{},{},{},{},{},{:x},{},{},{},{},{},{},",
                b.frame,
                b.queue,
                b.submission,
                b.recording,
                i,
                r.kind,
                r.shader,
                r.unknown,
                b.dropped,
                b.anchor,
                r.begin,
                r.end,
                b.hz
            )?;
            for (i, a) in r.refs.iter().enumerate() {
                if i > 0 {
                    write!(w, "|")?;
                }
                write!(w, "{:x}:{:x}:{:x}:{}", a.object, a.start, a.len, a.mode)?;
            }
            writeln!(w, ",{},{:x}", lost, r.work)?;
        }
        writeln!(
            w,
            "{},{},{},{},{},list_end,0,0,{},{},0,0,{},,{},0",
            b.frame,
            b.queue,
            b.submission,
            b.recording,
            b.rows.len(),
            b.dropped,
            b.anchor,
            b.hz,
            lost
        )?;
        w.flush()?;
        if w.stream_position()? >= MAX_OUTPUT {
            writeln!(
                w,
                "0,0,0,0,0,output_limit,0,0,0,0,0,0,0,,{},0",
                current_loss()
            )?;
            break;
        }
    }
    writeln!(w, "0,0,0,0,0,trace_end,0,0,0,0,0,0,0,,{},0", current_loss())?;
    w.flush()
}

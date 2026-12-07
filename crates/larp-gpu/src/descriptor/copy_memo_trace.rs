//! Per-worker copy-memo outcomes on the list-handoff clock. Workers count in
//! TLS while binding. Only nonempty completed scopes publish to their own
//! shard. The CSV writer swaps the shard buffer before doing any file I/O.
use std::cell::Cell;
use std::io::{self, BufWriter, Write};
use std::sync::{Arc, Mutex, OnceLock};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread::{self, JoinHandle};
use std::time::Duration;

const BIN_US: u64 = 8_000;
const MAX_ROWS: usize = 256;
const MAX_WORKERS: usize = 256;

#[derive(Clone, Copy, Default, PartialEq, Eq, Debug)]
struct Counts { hits: u64, resolved: u64, unresolved: u64, fed: u64 }
impl Counts {
    fn total(self) -> u64 { self.hits + self.resolved + self.unresolved + self.fed }
    fn add(&mut self, o: Self) {
        self.hits += o.hits;
        self.resolved += o.resolved;
        self.unresolved += o.unresolved;
        self.fed += o.fed;
    }
}
pub(super) enum Outcome { Hit, Resolved, Unresolved, Fed }

#[derive(Clone, Copy)]
struct Row { start: u64, end: u64, binds: u64, counts: Counts }

#[derive(Default)]
struct Buffer { rows: Vec<Row>, lost_binds: u64, lost_lookups: u64 }
impl Buffer {
    fn push(&mut self, row: Row) {
        if let Some(last) = self.rows.last_mut()
            && last.start / BIN_US == row.end / BIN_US
            && row.start / BIN_US == row.end / BIN_US
            && last.end / BIN_US == row.end / BIN_US
        {
            last.start = last.start.min(row.start);
            last.end = last.end.max(row.end);
            last.counts.add(row.counts);
            last.binds += row.binds;
            return;
        }
        if self.rows.len() == MAX_ROWS {
            self.lost_binds += row.binds;
            self.lost_lookups += row.counts.total();
        } else {
            self.rows.push(row);
        }
    }
}

struct Worker { tid: u32, buffer: Mutex<Buffer> }
struct Trace {
    workers: Mutex<Vec<Arc<Worker>>>,
    closed: AtomicBool,
    no_worker_binds: AtomicU64,
    no_worker_lookups: AtomicU64,
}
static TRACE: OnceLock<Arc<Trace>> = OnceLock::new();

thread_local! {
    static COUNTS: Cell<Counts> = const { Cell::new(Counts { hits: 0, resolved: 0, unresolved: 0, fed: 0 }) };
    // A registration corresponds to one OS thread lifetime, even if Windows reuses its TID.
    static WORKER: OnceLock<Option<Arc<Worker>>> = const { OnceLock::new() };
}

pub(super) struct Bind { start: u64, previous: Counts }
pub(super) fn begin() -> Option<Bind> {
    TRACE.get().map(|_| Bind { start: crate::list_handoff::now(), previous: COUNTS.take() })
}
pub(super) fn record(outcome: Outcome) {
    if TRACE.get().is_none() { return }
    COUNTS.with(|cell| {
        let mut c = cell.get();
        match outcome {
            Outcome::Hit => c.hits += 1, Outcome::Resolved => c.resolved += 1,
            Outcome::Unresolved => c.unresolved += 1, Outcome::Fed => c.fed += 1,
        }
        cell.set(c);
    });
}
impl Drop for Bind {
    fn drop(&mut self) {
        let counts = COUNTS.replace(self.previous);
        if counts.total() == 0 { return }
        let end = crate::list_handoff::now();
        let trace = TRACE.get().unwrap();
        WORKER.with(|slot| {
            let worker = slot.get_or_init(|| {
                let mut workers = trace.workers.lock().unwrap_or_else(|e| e.into_inner());
                if workers.len() == MAX_WORKERS || trace.closed.load(Ordering::Acquire) { return None }
                let w = Arc::new(Worker { tid: crate::host::thread_id(), buffer: Mutex::default() });
                workers.push(w.clone());
                Some(w)
            });
            if let Some(w) = worker {
                let mut b = w.buffer.lock().unwrap_or_else(|e| e.into_inner());
                if !trace.closed.load(Ordering::Acquire) {
                    b.push(Row { start: self.start, end, binds: 1, counts });
                }
            } else if !trace.closed.load(Ordering::Acquire) {
                trace.no_worker_binds.fetch_add(1, Ordering::Relaxed);
                trace.no_worker_lookups.fetch_add(counts.total(), Ordering::Relaxed);
            }
        });
    }
}

pub(crate) struct Guard(Option<JoinHandle<()>>);
pub(crate) fn start() -> Guard {
    let Some(path) = std::env::var_os("LARP_COPY_MEMO_CSV").filter(|p| !p.is_empty()) else { return Guard(None) };
    if !super::host::copy_memo() {
        tracing::warn!("copy memo trace requires LARP_COPY_MEMO=1");
        return Guard(None);
    }
    let file = match std::fs::File::create_new(&path) {
        Ok(f) => f,
        Err(e) => { tracing::warn!(?path, %e, "cannot create copy memo CSV"); return Guard(None) }
    };
    let mut out = BufWriter::new(file);
    if let Err(e) = writeln!(out, "worker,tid,start_us,end_us,binds,memo_hits,miss_resolved,miss_unresolved,fed_bypass,lost_binds,lost_lookups").and_then(|_| out.flush()) {
        tracing::warn!(%e, "cannot write copy memo CSV");
        return Guard(None);
    }
    let trace = Arc::new(Trace { workers: Mutex::default(), closed: false.into(), no_worker_binds: 0.into(), no_worker_lookups: 0.into() });
    let state = trace.clone();
    let writer = thread::Builder::new().name("copy memo csv".into()).spawn(move || {
        if let Err(e) = write_rows(&state, &mut out) {
            state.closed.store(true, Ordering::Release);
            tracing::warn!(%e, "incomplete copy memo CSV");
        }
    });
    match writer {
        Ok(h) => {
            if TRACE.set(trace.clone()).is_err() {
                trace.closed.store(true, Ordering::Release);
                h.thread().unpark();
                let _ = h.join();
                return Guard(None);
            }
            Guard(Some(h))
        }
        Err(e) => { tracing::warn!(%e, "copy memo writer unavailable"); Guard(None) }
    }
}
impl Drop for Guard {
    fn drop(&mut self) {
        if let Some(h) = self.0.take() {
            TRACE.get().unwrap().closed.store(true, Ordering::Release);
            h.thread().unpark();
            let _ = h.join();
        }
    }
}

fn write_rows(trace: &Trace, out: &mut impl Write) -> io::Result<()> {
    let mut rows = Vec::new();
    loop {
        thread::park_timeout(Duration::from_millis(250));
        let closed = trace.closed.load(Ordering::Acquire);
        let workers = trace.workers.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let mut all_lost_binds = trace.no_worker_binds.load(Ordering::Relaxed);
        let mut all_lost_lookups = trace.no_worker_lookups.load(Ordering::Relaxed);
        for (worker, w) in workers.iter().enumerate() {
            let mut b = w.buffer.lock().unwrap_or_else(|e| e.into_inner());
            std::mem::swap(&mut rows, &mut b.rows);
            let (lost_binds, lost_lookups) = (b.lost_binds, b.lost_lookups);
            drop(b);
            all_lost_binds += lost_binds;
            all_lost_lookups += lost_lookups;
            for r in rows.drain(..) {
                let c = r.counts;
                writeln!(out, "{worker},{},{},{},{},{},{},{},{},{lost_binds},{lost_lookups}",
                    w.tid, r.start, r.end, r.binds, c.hits, c.resolved, c.unresolved, c.fed)?;
            }
        }
        if closed {
            writeln!(out, "#end lost_binds={all_lost_binds} lost_lookups={all_lost_lookups}")?;
        }
        out.flush()?;
        if closed { return Ok(()) }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn row(start: u64, end: u64) -> Row {
        Row { start, end, binds: 1, counts: Counts { hits: 1, resolved: 2, unresolved: 3, fed: 4 } }
    }
    #[test]
    fn copy_memo_windows_do_not_misattribute_spans_or_losses() {
        let mut b = Buffer::default();
        for (start, end) in [(2, 3), (5, 7), (7_999, 8_005), (8_006, 8_009)] { b.push(row(start, end)) }
        assert_eq!(b.rows.len(), 3);
        assert_eq!((b.rows[0].start, b.rows[0].end, b.rows[0].binds), (2, 7, 2));
        assert_eq!((b.rows[1].start, b.rows[1].end), (7_999, 8_005));
        assert_eq!(b.rows[0].counts, Counts { hits: 2, resolved: 4, unresolved: 6, fed: 8 });
        for i in 0..MAX_ROWS as u64 { b.push(row(16_000+i*BIN_US, 16_001+i*BIN_US)) }
        assert_eq!(b.rows.len(), MAX_ROWS);
        assert_eq!((b.lost_binds, b.lost_lookups), (3, 30));
    }
}

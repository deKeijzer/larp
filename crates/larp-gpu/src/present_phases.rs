//! Wall-clock spans on the same monotonic clock as the title Present CSV.
//! Each row belongs to one title call or to a pacer showing that title's picture.
//! Nested spans are inclusive. Compare timestamps before adding durations.
use std::cell::RefCell;
use std::fs::File;
use std::io::{self, BufWriter, Write};
use std::marker::PhantomData;
use std::path::Path;
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{OnceLock, RwLock, mpsc};
use std::thread;
use std::time::{Duration, Instant};

const MAX_SPANS: usize = 32;

#[derive(Clone, Copy, Default)]
struct Span {
    label: &'static str,
    begin: u64,
    end: u64,
}

struct Batch {
    frame: u64,
    role: &'static str,
    tid: u32,
    begin: u64,
    end: u64,
    spans: [Span; MAX_SPANS],
    count: usize,
    overflow: usize,
}

impl Batch {
    fn push(&mut self, span: Span) {
        if let Some(slot) = self.spans.get_mut(self.count) {
            *slot = span;
            self.count += 1;
        } else {
            self.overflow += 1;
        }
    }

    fn write(&self, out: &mut impl Write, dropped: u64) -> io::Result<()> {
        let mut row = |s: Span| {
            writeln!(
                out,
                "{},{},{},{},{},{},{},{}",
                self.frame, self.role, self.tid, s.label, s.begin, s.end, self.overflow, dropped
            )
        };
        row(Span {
            label: "total",
            begin: self.begin,
            end: self.end,
        })?;
        for span in &self.spans[..self.count] {
            row(*span)?;
        }
        Ok(())
    }
}

thread_local! { static CURRENT: RefCell<Option<Batch>> = const { RefCell::new(None) }; }

struct Sink {
    tx: RwLock<Option<mpsc::SyncSender<Batch>>>,
    dropped: AtomicU64,
}
static SINK: OnceLock<Sink> = OnceLock::new();

pub(crate) struct Session(Option<thread::JoinHandle<()>>);

pub(crate) fn start() -> Session {
    let Some(path) = std::env::var_os("LARP_PRESENT_PHASES").filter(|p| !p.is_empty()) else {
        return Session(None);
    };
    match start_at(Path::new(&path)) {
        Ok(session) => session,
        Err(error) => {
            tracing::warn!(?path, %error, "presentation phases: could not start trace");
            Session(None)
        }
    }
}

fn start_at(path: &Path) -> io::Result<Session> {
    let file = File::create_new(path)?;
    let mut out = BufWriter::new(file);
    writeln!(
        out,
        "frame,role,tid,phase,begin_us,end_us,truncated_spans,dropped_batches"
    )?;
    out.flush()?;
    let (tx, rx) = mpsc::sync_channel::<Batch>(512);
    let handle = thread::Builder::new()
        .name("present phases csv".into())
        .spawn(move || {
            if let Err(error) = write_batches(&mut out, rx) {
                tracing::warn!(%error, "presentation phases: trace incomplete");
            }
        })?;
    if let Err(unused) = SINK.set(Sink {
        tx: RwLock::new(Some(tx)),
        dropped: AtomicU64::new(0),
    }) {
        drop(unused);
        let _ = handle.join();
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "trace already started",
        ));
    }
    Ok(Session(Some(handle)))
}

fn write_batches(out: &mut impl Write, rx: mpsc::Receiver<Batch>) -> io::Result<()> {
    let period = Duration::from_millis(250);
    let mut last_flush = Instant::now();
    let dropped = || SINK.get().map_or(0, |s| s.dropped.load(Ordering::Relaxed));
    loop {
        match rx.recv_timeout(period) {
            Ok(batch) => batch.write(out, dropped())?,
            Err(mpsc::RecvTimeoutError::Timeout) => (),
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
        }
        if last_flush.elapsed() >= period {
            out.flush()?;
            last_flush = Instant::now();
        }
    }
    writeln!(out, "#end dropped_batches={}", dropped())?;
    out.flush()
}

impl Drop for Session {
    fn drop(&mut self) {
        if let (Some(worker), Some(sink)) = (self.0.take(), SINK.get()) {
            sink.tx.write().unwrap_or_else(|p| p.into_inner()).take();
            let _ = worker.join();
        }
    }
}

fn now() -> u64 {
    crate::queue::trace_timestamp_us(Instant::now())
}

// Scopes must close on the thread whose buffer they reference.
pub(crate) struct FrameGuard(bool, PhantomData<Rc<()>>);

fn begin(frame: u64, role: &'static str) -> FrameGuard {
    let active = SINK.get().is_some()
        && CURRENT.with_borrow_mut(|current| {
            if current.is_some() {
                return false;
            }
            *current = Some(Batch {
                frame,
                role,
                tid: crate::host::thread_id(),
                begin: now(),
                end: 0,
                spans: [Span::default(); MAX_SPANS],
                count: 0,
                overflow: 0,
            });
            true
        });
    FrameGuard(active, PhantomData)
}

pub(crate) fn enter(frame: u64) -> FrameGuard {
    begin(frame, "title")
}
pub(crate) fn pacer(frame: u64) -> FrameGuard {
    begin(frame, "pacer")
}

impl Drop for FrameGuard {
    fn drop(&mut self) {
        if !self.0 {
            return;
        }
        let end = now();
        if let Some(mut batch) = CURRENT.with_borrow_mut(Option::take) {
            batch.end = end;
            let sink = SINK.get().expect("frame started with a sink");
            // Never wait for disk or for queue capacity on a presentation thread.
            let sent = sink
                .tx
                .try_read()
                .ok()
                .and_then(|guard| guard.as_ref().map(|tx| tx.try_send(batch).is_ok()));
            if sent != Some(true) {
                sink.dropped.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

#[must_use]
pub(crate) struct Phase(Option<(&'static str, u64)>, PhantomData<Rc<()>>);

pub(crate) fn scope(label: &'static str) -> Phase {
    let active = SINK.get().is_some() && CURRENT.with_borrow(Option::is_some);
    Phase(active.then(|| (label, now())), PhantomData)
}

impl Drop for Phase {
    fn drop(&mut self) {
        if let Some((label, begin)) = self.0 {
            let end = now();
            CURRENT.with_borrow_mut(|current| {
                if let Some(batch) = current {
                    batch.push(Span { label, begin, end });
                }
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[ignore = "run alone with a unique LARP_PRESENT_PHASES output path"]
    fn title_and_pacer_can_be_matched_on_the_present_clock() {
        let path = std::env::var_os("LARP_PRESENT_PHASES").unwrap();
        let session = start_at(Path::new(&path)).unwrap();
        {
            let _title = enter(735);
            let _lock = scope("test_lock");
            thread::spawn(|| {
                let _pacer = pacer(734);
                let _native = scope("test_native");
            })
            .join()
            .unwrap();
        }
        drop(session);
        let csv = std::fs::read_to_string(path).unwrap();
        let rows: Vec<Vec<&str>> = csv
            .lines()
            .skip(1)
            .take_while(|r| !r.starts_with('#'))
            .map(|r| r.split(',').collect())
            .collect();
        assert_eq!(rows.len(), 4);
        let get =
            |role: &str, phase: &str| rows.iter().find(|r| r[1] == role && r[3] == phase).unwrap();
        let start = |r: &Vec<&str>| r[4].parse::<u64>().unwrap();
        let end = |r: &Vec<&str>| r[5].parse::<u64>().unwrap();
        let a = get("title", "test_lock");
        let b = get("pacer", "test_native");
        assert_eq!((a[0], b[0]), ("735", "734"));
        assert_ne!(a[2], b[2]);
        assert!(start(a) <= start(b) && start(b) <= end(b) && end(b) <= end(a));
        for r in &rows {
            let outer = get(r[1], "total");
            assert!(start(outer) <= start(r) && end(r) <= end(outer));
            assert_eq!((r[6], r[7]), ("0", "0"));
        }
        assert!(csv.ends_with("#end dropped_batches=0\n"));
    }
}

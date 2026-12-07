//! Title-list readiness and its corresponding native queue call, on the Present trace clock.
use std::io::{BufWriter, Write};
use std::sync::{OnceLock, RwLock, mpsc};
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::time::Instant;

static SINK: OnceLock<Sink> = OnceLock::new();

struct Sink {
    tx: RwLock<Option<mpsc::SyncSender<Row>>>,
    dropped: AtomicU64,
    jobs: bool,
    phases: bool,
}

struct HandoffGuard(Option<std::thread::JoinHandle<()>>);
pub struct Guard {
    _handoff: HandoffGuard,
    _copy_memo: crate::descriptor::copy_memo_trace::Guard,
}

impl Drop for Guard {
    fn drop(&mut self) {}
}

pub fn start() -> Guard {
    Guard { _handoff: start_handoff(), _copy_memo: crate::descriptor::copy_memo_trace::start() }
}

fn start_handoff() -> HandoffGuard {
    let Some(path) = std::env::var_os("LARP_LIST_HANDOFF_CSV").filter(|p| !p.is_empty()) else { return HandoffGuard(None) };
    let file = match std::fs::File::create_new(&path) {
        Ok(f) => f,
        Err(e) => { tracing::warn!(?path, %e, "list handoff: cannot create trace"); return HandoffGuard(None) }
    };
    let jobs = std::env::var("LARP_RECORD_JOB_TRACE").as_deref() == Ok("1");
    let phases = std::env::var("LARP_SUBMISSION_PHASES").as_deref() == Ok("1");
    let (tx, rx) = mpsc::sync_channel(8192);
    let run = std::thread::Builder::new().name("list handoff csv".into()).spawn(move || {
        if let Err(e) = write_rows(BufWriter::new(file), rx, jobs, phases) {
            tracing::warn!(%e, "list handoff: output incomplete");
        }
    });
    match run {
        Ok(h) => {
            if SINK.set(Sink { tx: RwLock::new(Some(tx)), dropped: AtomicU64::new(0), jobs, phases }).is_err() {
                let _ = h.join();
                return HandoffGuard(None);
            }
            if jobs { clock_anchor(); }
            HandoffGuard(Some(h))
        }
        Err(e) => { tracing::warn!(%e, "list handoff: writer unavailable"); HandoffGuard(None) }
    }
}

impl Drop for HandoffGuard {
    fn drop(&mut self) {
        if let (Some(h), Some(sink)) = (self.0.take(), SINK.get()) {
            sink.tx.write().unwrap_or_else(|p| p.into_inner()).take();
            let _ = h.join();
        }
    }
}

fn write_rows(mut w: impl Write, rx: mpsc::Receiver<Row>, jobs: bool, phases: bool) -> std::io::Result<()> {
    use std::time::Duration;
    write!(w,"submission,queue,late,group_offset,native_lists,primary_lists,missing_close,missing_request,title_frame,submit_tid,called_us,locked_us,send_us,returned_us,last_close_us,request_of_last_us,closing_tid,recording_id,latest_ties,table_samples,table_sample_ns,dropped")?;
    if jobs { write!(w,",open_us,opening_tid,job_id,producer_tid,enqueue_us,claim_us,worker_tid,job_mode")?; }
    if phases { write!(w, ",{}", crate::submission_phases::COLUMNS)?; }
    writeln!(w)?;
    w.flush()?;
    let period = Duration::from_millis(250);
    let mut last = Instant::now();
    loop {
        match rx.recv_timeout(period) {
            Ok(r) => {
                let s = r.last;
                write!(w,"{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{}",r.submission,r.queue,u8::from(r.late),r.offset,r.native,r.primary,r.missing_close,r.missing_request,r.frame,r.tid,r.called,r.locked,r.sent,r.returned,s.closed,s.request,s.tid,s.id,r.ties,s.samples,s.ns,r.dropped)?;
                if jobs {
                    let j = s.job;
                    write!(w,",{},{},{},{},{},{},{},{}",s.opened,s.opener,j.id,j.producer,j.enqueue,j.claim,j.worker,j.mode)?;
                }
                if phases {
                    for us in r.prep { write!(w, ",{us}")?; }
                }
                writeln!(w)?;
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
        }
        if last.elapsed() >= period { w.flush()?; last = Instant::now(); }
    }
    let lost = SINK.get().map_or(0, |s| s.dropped.load(Ordering::Relaxed));
    writeln!(w, "#end dropped={lost}")?;
    w.flush()
}

pub(crate) fn enabled() -> bool { SINK.get().is_some() }
pub(crate) fn jobs_enabled() -> bool { SINK.get().is_some_and(|s| s.jobs) }
pub(crate) fn phases_enabled() -> bool { SINK.get().is_some_and(|s| s.phases) }

fn clock_anchor() {
    use windows_sys::Win32::System::Performance::{QueryPerformanceCounter, QueryPerformanceFrequency};
    let mut hz = 0i64;
    // SAFETY: all output pointers name live, writable i64 values.
    if unsafe { QueryPerformanceFrequency(&mut hz) } == 0 || hz <= 0 { return }
    now(); // Initialize the shared epoch before taking the bracket.
    let mut best = None;
    for _ in 0..8 {
        let (mut a, mut b) = (0i64, 0i64);
        if unsafe { QueryPerformanceCounter(&mut a) } == 0 { continue }
        let stamp = now();
        if unsafe { QueryPerformanceCounter(&mut b) } == 0 || b < a { continue }
        if best.is_none_or(|(lo, _, hi)| b-a < hi-lo) { best = Some((a, stamp, b)); }
    }
    if let Some((qpc_before,present_us,qpc_after)) = best {
        tracing::info!(qpc_before, present_us, qpc_after, qpc_hz=hz, process_id=std::process::id(),
                       "recording jobs: monotonic QPC anchor");
    }
}

pub(crate) fn now() -> u64 {
    if enabled() { crate::queue::trace_timestamp_us(Instant::now()) } else { 0 }
}

#[derive(Default)]
pub(crate) struct Recording {
    id: AtomicU64,
    closed: AtomicU64,
    thread: AtomicU32,
    request: AtomicU64,
    samples: AtomicU64,
    ns: AtomicU64,
    opened: AtomicU64,
    opener: AtomicU32,
    job_id: AtomicU64,
    producer: AtomicU32,
    enqueue: AtomicU64,
    claim: AtomicU64,
    mode: AtomicU32,
}

#[derive(Copy, Clone, Default)]
struct Ready { id: u64, closed: u64, tid: u32, request: u64, samples: u64, ns: u64,
               opened: u64, opener: u32, job: crate::record_job::Job }

impl Recording {
    pub(crate) fn reset(&self) {
        if !enabled() { return }
        self.id.store(0, Ordering::SeqCst);
        self.closed.store(0, Ordering::Release);
        self.request.store(0, Ordering::Relaxed);
        self.samples.store(0, Ordering::Relaxed);
        self.ns.store(0, Ordering::Relaxed);
        if jobs_enabled() {
            self.opened.store(now(), Ordering::Relaxed);
            self.opener.store(crate::host::thread_id(), Ordering::Relaxed);
            self.job_id.store(crate::record_job::current().id, Ordering::Relaxed);
        }
    }
    pub(crate) fn table_sample(&self, ns: u64) {
        if enabled() {
            self.samples.fetch_add(1, Ordering::Relaxed);
            self.ns.fetch_add(ns, Ordering::Relaxed);
        }
    }
    pub(crate) fn closed(&self) {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        if !enabled() { return }
        self.id.store(0, Ordering::SeqCst);
        self.request.store(0, Ordering::Relaxed);
        let tid = crate::host::thread_id();
        self.thread.store(tid, Ordering::Relaxed);
        if jobs_enabled() {
            let job = crate::record_job::current();
            if job.id != 0 && job.id == self.job_id.load(Ordering::Relaxed)
                && tid == self.opener.load(Ordering::Relaxed) && tid == job.worker {
                self.producer.store(job.producer, Ordering::Relaxed);
                self.enqueue.store(job.enqueue, Ordering::Relaxed);
                self.claim.store(job.claim, Ordering::Relaxed);
                self.mode.store(u32::from(job.mode), Ordering::Relaxed);
            } else {
                self.job_id.store(0, Ordering::Relaxed);
            }
        }
        self.closed.store(now(), Ordering::Release);
        self.id.store(NEXT.fetch_add(1, Ordering::Relaxed), Ordering::SeqCst);
    }
    pub(crate) fn requested(&self, at: u64) {
        // Repeated submissions of one still-closed recording cannot be paired by
        // last-write-wins. Even if the newer request falls before Host::submit,
        // both stay ambiguous until this recording is replaced.
        let _ = self.request.fetch_update(Ordering::AcqRel, Ordering::Acquire,
            |old| Some(if old == 0 { at } else { u64::MAX }));

    }
    fn snapshot(&self) -> Ready {
        let id = self.id.load(Ordering::SeqCst);
        if id == 0 { return Ready::default() }
        let request = self.request.load(Ordering::Acquire);
        let mut ready = Ready { id, closed: self.closed.load(Ordering::Acquire),
            request: if request == u64::MAX { 0 } else { request },
            tid: self.thread.load(Ordering::Relaxed), samples: self.samples.load(Ordering::Relaxed),
            ns: self.ns.load(Ordering::Relaxed), ..Ready::default() };
        if jobs_enabled() {
            ready.opened = self.opened.load(Ordering::Relaxed);
            ready.opener = self.opener.load(Ordering::Relaxed);
            let job_id = self.job_id.load(Ordering::Relaxed);
            if job_id != 0 {
                ready.job = crate::record_job::Job { id: job_id, producer: self.producer.load(Ordering::Relaxed),
                    enqueue: self.enqueue.load(Ordering::Relaxed), claim: self.claim.load(Ordering::Relaxed),
                    worker: ready.tid, mode: self.mode.load(Ordering::Relaxed) as u8 };
            }
        }
        // The title-list contract excludes concurrent recording and submission;
        // discard an inconsistent observation if the generation changed.
        if self.id.load(Ordering::SeqCst) == id && self.request.load(Ordering::Acquire) == request {
            ready
        } else { Ready::default() }
    }
}

struct Row {
    prep: crate::submission_phases::Totals,
    submission: u64, queue: usize, late: bool, offset: usize, native: usize, primary: usize,
    missing_close: usize, missing_request: usize, frame: u64, tid: u32, called: u64, locked: u64,
    sent: u64, returned: u64, last: Ready, ties: usize, dropped: u64,
}

pub(crate) struct Submit {
    called: u64, locked: u64, entries: Vec<(usize, Ready)>, late: bool,
}
impl Submit {
    pub(crate) fn begin(late: bool) -> Self {
        Self { called: now(), locked: 0, entries: Vec::new(), late }
    }
    pub(crate) fn locked(&mut self) { self.locked = now(); }
    pub(crate) fn primary(&mut self, offset: usize, record: &Recording) {
        if enabled() { self.entries.push((offset, record.snapshot())); }
    }
    pub(crate) fn sent(&self, submission: u64, queue: usize, offset: usize, native: usize, sent: u64, returned: u64) {
        let Some(sink) = SINK.get() else { return };
        let prep = if sink.phases { crate::submission_phases::at_send(sent, returned) } else { [0; 7] };
        let first = self.entries.partition_point(|(i,_)| *i < offset);
        let mut last = Ready::default();
        let (mut primary, mut missing_close, mut missing_request, mut ties) = (0,0,0,0);
        for &(_,s) in self.entries[first..].iter().take_while(|(i,_)| *i < offset + native) {
            primary += 1;
            if s.closed == 0 { missing_close += 1; }
            if s.request == 0 || s.request < s.closed || s.request > self.called { missing_request += 1; }
            if s.closed > last.closed { last = s; ties = 1; }
            else if s.closed != 0 && s.closed == last.closed { ties += 1; }
        }
        let row = Row { prep, submission, queue, late: self.late, offset, native, primary,
            missing_close, missing_request, frame: crate::frame::current(), tid: crate::host::thread_id(),
            called: self.called, locked: self.locked, sent, returned, last, ties,
            dropped: sink.dropped.load(Ordering::Relaxed) };
        let tx = sink.tx.read().unwrap_or_else(|p| p.into_inner());
        if let Some(tx) = tx.as_ref() {
            if tx.try_send(row).is_err() { sink.dropped.fetch_add(1, Ordering::Relaxed); }
        }
    }
}


#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[ignore = "run in a dedicated process with a new LARP_LIST_HANDOFF_CSV path"]
    fn submission_phase_csv_preserves_the_group_boundaries() {
        use crate::submission_phases::{self, Kind};
        use std::time::Duration;
        let path = std::env::var_os("LARP_LIST_HANDOFF_CSV").expect("set a unique output path");
        let tracing = std::env::var("LARP_SUBMISSION_PHASES").as_deref() == Ok("1");
        let session = start();
        let mut call = Submit::begin(true);
        call.locked();
        {
            let _timing = submission_phases::begin();
            for (offset, kind) in [(0, Kind::Dependency), (1, Kind::Upload)] {
                {
                    let _phase = submission_phases::scope(kind);
                    std::thread::sleep(Duration::from_millis(2));
                }
                let before = now();
                call.sent(1, 0, offset, 1, before, now());
            }
        }
        drop(session);
        let csv = std::fs::read_to_string(path).unwrap();
        let mut lines = csv.lines();
        let header: Vec<_> = lines.next().unwrap().split(',').collect();
        let first: Vec<_> = lines.next().unwrap().split(',').collect();
        let second: Vec<_> = lines.next().unwrap().split(',').collect();
        assert_eq!((first.len(), second.len()), (header.len(), header.len()));
        assert_eq!((first[3], second[3]), ("0", "1"));
        assert_eq!(lines.next(), Some("#end dropped=0"));
        let idx = header.iter().position(|c| *c == "prep_dependency_us");
        assert_eq!(idx.is_some(), tracing);
        if let Some(i) = idx {
            assert_eq!(header[i..].join(","), submission_phases::COLUMNS);
            assert!(first[i].parse::<u64>().unwrap() > 0);
            assert_eq!(first[i], second[i]);
            assert_eq!(first[i+2], "0");
            assert!(second[i+2].parse::<u64>().unwrap() > 0);
        }
    }

    #[test]
    fn repeated_requests_stay_unattributable_on_the_same_recording() {
        let r = Recording::default();
        r.closed.store(100, Ordering::Release);
        r.id.store(7, Ordering::SeqCst);
        r.requested(110);
        assert_eq!(r.snapshot().request, 110);
        r.requested(120);
        assert_eq!(r.snapshot().request, 0);
        r.requested(130);
        assert_eq!(r.snapshot().request, 0);
        r.id.store(0, Ordering::SeqCst);
        assert_eq!(r.snapshot().closed, 0);
    }
}

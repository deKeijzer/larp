//! Loss-accounted, nonblocking lifecycle trace. Only the writer touches the CSV.
use std::fs::{File, OpenOptions};
use std::io::{self, BufWriter, Write};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender, TryRecvError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

const FLUSH_PERIOD: Duration = Duration::from_millis(250);
const CLOSED: usize = 1 << (usize::BITS - 1);
static SINK: OnceLock<Sink> = OnceLock::new();
static LOST: AtomicU64 = AtomicU64::new(0);

struct Sink {
    send: SyncSender<Message>,
    /// Closed bit plus producers currently between admission and try_send.
    producers: AtomicUsize,
}

struct Event {
    us: u64,
    key: [u8; 32],
    kind: &'static str,
    event: &'static str,
    thread: u32,
    frame: u64,
    attempt: u64,
}

enum Message {
    Event(Event),
    End,
}

/// Keep alive until the title's run has ended. Dropping drains accepted events.
pub struct PipelineTraceGuard {
    writer: Option<JoinHandle<()>>,
}

pub fn start_pipeline_trace() -> PipelineTraceGuard {
    let idle = || PipelineTraceGuard { writer: None };
    let Some(path) = std::env::var_os("LARP_PIPELINE_TIMELINE") else { return idle() };
    if path.is_empty() || SINK.get().is_some() { return idle() }
    let file = match OpenOptions::new().create_new(true).write(true).open(&path) {
        Ok(file) => file,
        Err(error) => {
            tracing::warn!(?path, %error, "pipeline timeline: cannot create output");
            return idle();
        }
    };
    let (send, recv) = mpsc::sync_channel(65_536);
    let writer = match thread::Builder::new().name("larp-pipeline-timeline".into()).spawn(move || {
        if let Err(error) = write_events(file, recv) {
            tracing::warn!(%error, "pipeline timeline: write failed; capture is incomplete");
        }
    }) {
        Ok(writer) => writer,
        Err(error) => {
            tracing::warn!(%error, "pipeline timeline: cannot start writer");
            return idle();
        }
    };
    if SINK.set(Sink { send, producers: AtomicUsize::new(0) }).is_err() {
        // The losing channel disconnects; its writer exits.
        let _ = writer.join();
        return idle();
    }
    tracing::info!(?path, "pipeline timeline: recording");
    PipelineTraceGuard { writer: Some(writer) }
}

impl Drop for PipelineTraceGuard {
    fn drop(&mut self) {
        let Some(writer) = self.writer.take() else { return };
        if let Some(sink) = SINK.get() {
            sink.producers.fetch_or(CLOSED, Ordering::AcqRel);
            while sink.producers.load(Ordering::Acquire) != CLOSED {
                thread::yield_now();
            }
            let _ = sink.send.send(Message::End);
        }
        if writer.join().is_err() {
            tracing::warn!("pipeline timeline: writer terminated unexpectedly");
        }
    }
}

pub(super) fn enabled() -> bool { SINK.get().is_some() }

pub(super) fn record(key: &str, kind: &'static str, event: &'static str, frame: u64, attempt: u64) {
    if SINK.get().is_some() {
        record_at(crate::host::now_us(), key, kind, event, frame, attempt);
    }
}

pub(super) fn record_at(us: u64, key: &str, kind: &'static str, event: &'static str, frame: u64, attempt: u64) {
    let Some(sink) = SINK.get() else { return };
    if sink.producers.load(Ordering::Relaxed) & CLOSED != 0 { return }
    let admitted = sink.producers.fetch_add(1, Ordering::AcqRel) & CLOSED == 0;
    if admitted {
        let sent = <[u8; 32]>::try_from(key.as_bytes()).ok().is_some_and(|key| {
            sink.send.try_send(Message::Event(Event {
                us, key, kind, event, thread: crate::host::thread_id(), frame, attempt,
            })).is_ok()
        });
        if !sent { LOST.fetch_add(1, Ordering::Relaxed); }
    }
    sink.producers.fetch_sub(1, Ordering::Release);
}

fn flush_events(out: &mut impl Write, ending: bool) -> io::Result<()> {
    let lost = LOST.swap(0, Ordering::Relaxed);
    if lost != 0 {
        writeln!(out, "{},,meta,lost,0,0,{lost}", crate::host::now_us())?;
    }
    if ending {
        writeln!(out, "{},,meta,end,0,0,0", crate::host::now_us())?;
    }
    out.flush()
}

fn write_events(file: File, recv: Receiver<Message>) -> io::Result<()> {
    let mut out = BufWriter::with_capacity(256 * 1024, file);
    writeln!(out, "us,key,kind,event,thread,frame,attempt")?;
    out.flush()?;
    let mut next_flush = Instant::now() + FLUSH_PERIOD;
    loop {
        let mut message = match recv.recv_timeout(next_flush.saturating_duration_since(Instant::now())) {
            Ok(message) => Some(message),
            Err(RecvTimeoutError::Timeout) => None,
            Err(RecvTimeoutError::Disconnected) => return out.flush(),
        };
        for index in 0..256 {
            match message.take() {
                Some(Message::Event(e)) => {
                    let key = std::str::from_utf8(&e.key).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
                    writeln!(out, "{},{key},{},{},{},{},{}", e.us, e.kind, e.event, e.thread, e.frame, e.attempt)?;
                }
                Some(Message::End) => return flush_events(&mut out, true),
                None => break,
            }
            if index == 255 { break }
            match recv.try_recv() {
                Ok(m) => message = Some(m),
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Disconnected) => return out.flush(),
            }
        }
        if Instant::now() >= next_flush {
            flush_events(&mut out, false)?;
            next_flush = Instant::now() + FLUSH_PERIOD;
        }
    }
}


#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn drains_multiple_full_batches_and_marks_completion() {
        let path = std::env::temp_dir().join(format!(
            "larp-timeline-test-{}-{}.csv", std::process::id(), crate::host::now_us()
        ));
        let file = OpenOptions::new().create_new(true).write(true).open(&path).unwrap();
        let (sender, receiver) = mpsc::sync_channel(1_026);
        for seq in 0..1_025 {
            sender.send(Message::Event(Event {
                us: seq, key: *b"0123456789abcdef0123456789abcdef", kind: "graphics",
                event: "queue", thread: 3, frame: seq, attempt: 1,
            })).unwrap();
        }
        sender.send(Message::End).unwrap();
        write_events(file, receiver).unwrap();
        let content = std::fs::read_to_string(&path).unwrap();
        std::fs::remove_file(path).unwrap();
        let mut rows = content.lines();
        assert_eq!(rows.next(), Some("us,key,kind,event,thread,frame,attempt"));
        for seq in 0..1_025 {
            assert_eq!(rows.next().unwrap(), format!(
                "{seq},0123456789abcdef0123456789abcdef,graphics,queue,3,{seq},1"
            ));
        }
        assert!(rows.next().unwrap().ends_with(",,meta,end,0,0,0"));
        assert!(rows.next().is_none());
    }
}

//! CPU wall time between title-side Present returns. Enable with
//! LARP_PRESENT_SPIKE_MS=<positive integer>. No GPU queries or waits.
use std::io::Write;
use std::sync::{Mutex, OnceLock, mpsc};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

#[derive(Default)]
struct Calls {
    last: Option<(u64, Instant)>,
    active: usize,
    overlap_epoch: u64,
    last_report: Option<Instant>,
    suppressed: u64,
    sequence: u64,
}

struct Recorder {
    threshold: Duration,
    calls: Mutex<Calls>,
    out: mpsc::SyncSender<Row>,
    frames: Option<mpsc::SyncSender<FrameRow>>,
}

struct FrameRow {
    sequence: u64,
    frame: u64,
    title_at_entry: u64,
    title_at_exit: u64,
    start: Instant,
    end: Instant,
    interval: Option<Duration>,
    outside: Option<Duration>,
    host: Option<Duration>,
    overlap: bool,
}

fn frame_writer() -> Option<mpsc::SyncSender<FrameRow>> {
    let path = std::env::var_os("LARP_PRESENT_CSV")?;
    let mut file = match std::fs::File::create_new(&path) {
        Ok(file) => file,
        Err(error) => {
            tracing::error!(?path, %error, "cannot create new all-frame CSV");
            return None;
        }
    };
    let epoch = Instant::now();
    let utc_us = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()?
        .as_micros();
    let (tx, rx) = mpsc::sync_channel::<FrameRow>(4096);
    std::thread::Builder::new().name("present csv".into()).spawn(move || {
        let write = || -> std::io::Result<()> {
            writeln!(file, "sequence,present_ordinal,end_utc_us,start_us,end_us,interval_us,outside_us,host_us,overlap,title_frame_entry,title_frame_exit")?;
            let mut line = String::with_capacity(150);
            for r in rx {
                use std::fmt::Write as _;
                line.clear();
                let opt = |d: Option<Duration>| d.map(us).map(i128::from).unwrap_or(-1);
                writeln!(&mut line, "{},{},{},{},{},{},{},{},{},{},{}", r.sequence, r.frame,
                    utc_us + r.end.duration_since(epoch).as_micros(), timestamp_us(r.start),
                    timestamp_us(r.end), opt(r.interval), opt(r.outside), opt(r.host), u8::from(r.overlap),
                    r.title_at_entry, r.title_at_exit)
                    .expect("format to string");
                file.write_all(line.as_bytes())?;
            }
            Ok(())
        };
        if let Err(error) = write() {
            tracing::error!(%error, "all-frame CSV writer stopped");
        }
    }).ok()?;
    Some(tx)
}

struct Row {
    frame: u64,
    title_at_entry: u64,
    title_at_exit: u64,
    start_us: u64,
    end_us: u64,
    previous_frame: Option<u64>,
    interval: Option<Duration>,
    outside: Option<Duration>,
    entry: Duration,
    held: Duration,
    pre_host: Duration,
    host: Option<Duration>,
    tail: Duration,
    overlap: bool,
    suppressed: u64,
}

fn us(d: Duration) -> u64 {
    d.as_micros().min(u128::from(u64::MAX)) as u64
}

/// One monotonic epoch for all CNF hitch probes, including asynchronous sends.
pub(crate) fn timestamp_us(at: Instant) -> u64 {
    static EPOCH: OnceLock<Instant> = OnceLock::new();
    us(at.saturating_duration_since(*EPOCH.get_or_init(|| at)))
}

fn recorder() -> Option<&'static Recorder> {
    static RECORDER: OnceLock<Option<Recorder>> = OnceLock::new();
    RECORDER
        .get_or_init(|| {
            let ms = std::env::var("LARP_PRESENT_SPIKE_MS")
                .ok()
                .and_then(|s| s.trim().parse::<u64>().ok())
                .unwrap_or(0);
            let frames = frame_writer();
            if ms == 0 && frames.is_none() {
                return None;
            }
            let (out, input) = mpsc::sync_channel::<Row>(8);
            std::thread::Builder::new().name("present spike log".into()).spawn(move || {
            for row in input {
                tracing::info!(
                    present_ordinal = row.frame, previous_present_ordinal = row.previous_frame,
                    title_frame_entry = row.title_at_entry, title_frame_exit = row.title_at_exit,
                    start_us = row.start_us, end_us = row.end_us,
                    interval_us = row.interval.map(us), outside_us = row.outside.map(us),
                    entry_us = us(row.entry), release_us = us(row.held),
                    pre_host_us = us(row.pre_host), host_present_us = row.host.map(us),
                    tail_us = us(row.tail), overlapping = row.overlap, suppressed = row.suppressed,
                    "present spike: CPU wall time in title Present and since previous return"
                );
            }
        }).ok()?;
            tracing::info!(
                threshold_ms = ms,
                "present spike trace enabled (at most one record per second)"
            );
            Some(Recorder {
                threshold: if ms == 0 {
                    Duration::MAX
                } else {
                    Duration::from_millis(ms)
                },
                calls: Mutex::default(),
                out,
                frames,
            })
        })
        .as_ref()
}

pub(super) struct Trace {
    recorder: &'static Recorder,
    start: Instant,
    title_at_entry: u64,
    release_start: Instant,
    release_end: Instant,
    host_start: Option<Instant>,
    host_end: Option<Instant>,
    tail_start: Instant,
    overlap_epoch: u64,
    entered_during_present: bool,
}

impl Trace {
    pub(super) fn begin() -> Option<Self> {
        Some(Self::begin_with(recorder()?))
    }

    fn begin_with(recorder: &'static Recorder) -> Self {
        let mut calls = recorder.calls.lock().unwrap_or_else(|e| e.into_inner());
        let start = Instant::now();
        timestamp_us(start);
        let title_at_entry = crate::frame::current();
        let entered_during_present = calls.active != 0;
        if entered_during_present {
            calls.overlap_epoch = calls.overlap_epoch.wrapping_add(1);
        }
        calls.active += 1;
        Self {
            recorder,
            start,
            title_at_entry,
            release_start: start,
            release_end: start,
            host_start: None,
            host_end: None,
            tail_start: start,
            overlap_epoch: calls.overlap_epoch,
            entered_during_present,
        }
    }

    pub(super) fn begin_release(&mut self) {
        self.release_start = Instant::now();
    }
    pub(super) fn end_release(&mut self) {
        self.release_end = Instant::now();
    }
    pub(super) fn begin_host(&mut self) {
        self.host_start = Some(Instant::now());
    }
    pub(super) fn end_host(&mut self) {
        self.tail_start = Instant::now();
        self.host_end = Some(self.tail_start);
    }
    pub(super) fn begin_tail_without_host(&mut self) {
        if self.host_end.is_none() {
            self.tail_start = Instant::now();
        }
    }

    pub(super) fn finish(self, frame: u64) {
        let mut calls = self
            .recorder
            .calls
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let end = Instant::now();
        let title_at_exit = crate::frame::current();
        let previous = calls.last.replace((frame, end));
        calls.active -= 1;
        let overlap = self.entered_during_present || self.overlap_epoch != calls.overlap_epoch;
        let interval = previous.map(|(_, t)| end.duration_since(t));
        let outside = previous
            .filter(|_| !overlap)
            .map(|(_, t)| self.start.duration_since(t));
        let host = self
            .host_start
            .zip(self.host_end)
            .map(|(s, e)| e.duration_since(s));
        if let Some(frames) = &self.recorder.frames {
            calls.sequence += 1;
            // Keep gameplay independent of disk latency. Gaps in sequence invalidate a route window.
            let _ = frames.try_send(FrameRow {
                sequence: calls.sequence,
                frame,
                title_at_entry: self.title_at_entry,
                title_at_exit,
                start: self.start,
                end,
                interval,
                outside,
                host,
                overlap,
            });
        }
        if interval
            .unwrap_or_default()
            .max(end.duration_since(self.start))
            < self.recorder.threshold
        {
            return;
        }
        if calls
            .last_report
            .is_some_and(|t| end.duration_since(t) < Duration::from_secs(1))
        {
            calls.suppressed = calls.suppressed.saturating_add(1);
            return;
        }
        let row = Row {
            frame,
            title_at_entry: self.title_at_entry,
            title_at_exit,
            start_us: timestamp_us(self.start),
            end_us: timestamp_us(end),
            previous_frame: previous.map(|(f, _)| f),
            interval,
            outside,
            entry: self.release_start.duration_since(self.start),
            held: self.release_end.duration_since(self.release_start),
            pre_host: self
                .host_start
                .unwrap_or(self.tail_start)
                .duration_since(self.release_end),
            host,
            tail: end.duration_since(self.tail_start),
            overlap,
            suppressed: calls.suppressed,
        };
        if self.recorder.out.try_send(row).is_ok() {
            calls.last_report = Some(end);
            calls.suppressed = 0;
        } else {
            calls.suppressed = calls.suppressed.saturating_add(1);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_recorder() -> (&'static Recorder, mpsc::Receiver<Row>) {
        let (out, input) = mpsc::sync_channel(8);
        (
            Box::leak(Box::new(Recorder {
                threshold: Duration::ZERO,
                calls: Mutex::default(),
                out,
                frames: None,
            })),
            input,
        )
    }

    #[test]
    fn sequential_phases_add_up_to_the_interval() {
        let (recorder, rows) = test_recorder();
        let mut trace = Trace::begin_with(recorder);
        let base = Instant::now() - Duration::from_secs(1);
        let ms = Duration::from_millis;
        recorder.calls.lock().unwrap().last = Some((51, base));
        trace.start = base + ms(250);
        trace.release_start = base + ms(260);
        trace.release_end = base + ms(300);
        trace.host_start = Some(base + ms(310));
        trace.host_end = Some(base + ms(350));
        trace.tail_start = base + ms(350);
        trace.finish(52);
        let row = rows.try_recv().unwrap();
        assert_eq!(row.previous_frame, Some(51));
        assert_eq!(
            (row.outside, row.held, row.host),
            (Some(ms(250)), ms(40), Some(ms(40)))
        );
        assert_eq!(
            row.outside.unwrap()
                + row.entry
                + row.held
                + row.pre_host
                + row.host.unwrap()
                + row.tail,
            row.interval.unwrap()
        );
    }

    #[test]
    fn overlapping_presents_omit_outside_and_unreached_host_stage() {
        let (recorder, rows) = test_recorder();
        let a = Trace::begin_with(recorder);
        let b = Trace::begin_with(recorder);
        a.finish(1);
        recorder.calls.lock().unwrap().last_report = None;
        b.finish(2);
        for _ in 0..2 {
            let row = rows.try_recv().unwrap();
            assert!(row.overlap);
            assert_eq!((row.outside, row.host), (None, None));
        }
    }
}

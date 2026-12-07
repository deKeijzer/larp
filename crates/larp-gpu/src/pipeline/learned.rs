//! Learn slow first-use graphics pipelines for the next process. The current run's
//! candidate set is immutable; disk I/O and merge work happen outside draw calls.
use std::cmp::Reverse;
use std::collections::{HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::windows::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::sync::{Mutex, OnceLock, RwLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const HEADER: &str = "cnf-learned-pso-v1";
const WAITS_HEADER: &str = "cnf-pipeline-waits-v2";
const QUAD_HEADER: &str = "cnf-quad-waits-v1";
const MAX_WAIT_BYTES: u64 = 8 * 1024 * 1024;
const MAX_WAIT_ROWS: usize = 65_536;
const MAX_BYTES: u64 = 64 * 1024;
const HISTORY_LIMIT: usize = 128;
const CHANNEL_SIZE: usize = 256;
const HALF_LIFE_S: u64 = 7 * 24 * 60 * 60;
static PROFILE: OnceLock<Option<Profile>> = OnceLock::new();
static DROPPED: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Sample {
    key: u128,
    base: Option<u128>,
    elapsed_us: u64,
    observed_s: u64,
}

type History = HashMap<u128, Sample>;
type Candidates = HashMap<u128, (bool, bool)>;

struct Profile {
    candidates: Candidates,
    threshold_us: u64,
    sender: RwLock<Option<SyncSender<Sample>>>,
    writer: Mutex<Option<JoinHandle<()>>>,
}

fn key_id(text: &str) -> Option<u128> {
    if text.len() != 32 || !text.bytes().all(|c| c.is_ascii_hexdigit()) {
        return None;
    }
    u128::from_str_radix(text, 16).ok()
}

fn valid_link(sample: Sample) -> bool {
    sample.base.is_none_or(|parent| is_quad_of(sample.key, parent))
}

fn is_quad_of(quad: u128, parent: u128) -> bool {
    key_id(&super::make::quad_key(&format!("{parent:032x}"))) == Some(quad)
}

fn unix_seconds(t: SystemTime) -> u64 {
    t.duration_since(UNIX_EPOCH).unwrap_or_default().as_secs()
}

// Older one-off stalls lose half their priority per completed week. A fresh
// observation below the existing decayed peak cannot rejuvenate that old peak.
fn rank(sample: &Sample, now: u64) -> (u64, u64, Reverse<u128>) {
    let weeks = now.saturating_sub(sample.observed_s) / HALF_LIFE_S;
    (
        sample
            .elapsed_us
            .checked_shr(weeks.min(64) as u32)
            .unwrap_or(0),
        sample.observed_s,
        Reverse(sample.key),
    )
}

fn merge(history: &mut History, sample: Sample, now: u64) {
    if let Some(stored) = history.get_mut(&sample.key) {
        // Older records may only know the key. An exact, independently validated
        // parent link remains useful even if its observation was faster.
        let parent = stored.base.or(sample.base);
        if rank(&sample, now) > rank(stored, now) {
            *stored = sample;
        }
        stored.base = parent;
        return;
    }
    if history.len() == HISTORY_LIMIT {
        let weakest = *history.values().min_by_key(|s| rank(s, now)).unwrap();
        if rank(&sample, now) <= rank(&weakest, now) {
            return;
        }
        history.remove(&weakest.key);
    }
    history.insert(sample.key, sample);
}

fn read_history(path: &Path, now: u64) -> io::Result<History> {
    let file = match File::open(path) {
        Ok(file) => file,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(History::new()),
        Err(e) => return Err(e),
    };
    let seed_time = file
        .metadata()?
        .modified()
        .map(unix_seconds)
        .unwrap_or(now)
        .min(now);
    let mut text = String::new();
    file.take(MAX_BYTES + 1).read_to_string(&mut text)?;
    let mut lines = text.lines();
    if text.len() as u64 > MAX_BYTES || lines.next() != Some(HEADER) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "unknown or oversized pipeline profile",
        ));
    }
    let mut history = History::new();
    for line in lines {
        let mut fields = line.split_ascii_whitespace();
        let Some(key) = fields.next().and_then(key_id) else {
            continue;
        };
        let base = match fields.next() {
            Some("-") => None,
            Some(raw) => match key_id(raw) {
                Some(id) => Some(id),
                None => continue,
            },
            None => continue,
        };
        let Some(elapsed_us) = fields.next().and_then(|s| s.parse::<u64>().ok()) else {
            continue;
        };
        let observed_s = match fields.next() {
            Some(raw) => match raw.parse::<u64>() {
                Ok(t) => t.min(now),
                Err(_) => continue,
            },
            None => seed_time, // Importers can provide three columns for an initial seed.
        };
        let sample = Sample {
            key,
            base,
            elapsed_us,
            observed_s,
        };
        if elapsed_us != 0 && fields.next().is_none() && valid_link(sample) {
            merge(&mut history, sample, now)
        }
    }
    Ok(history)
}

fn ordered(history: &History, now: u64) -> Vec<Sample> {
    let mut samples: Vec<_> = history.values().copied().collect();
    samples.sort_unstable_by_key(|s| Reverse(rank(s, now)));
    samples
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Evidence {
    key: u128,
    parent: Option<u128>,
    total_us: u64,
    distinct_runs: u64,
    peak_us: u64,
}

impl Evidence {
    // The historical peak may be one of the waits already summed by the importer.
    fn score(&self) -> u64 { self.total_us.max(self.peak_us) }
}

fn read_waits(input: impl Read) -> io::Result<Vec<Evidence>> {
    let invalid = |why| io::Error::new(io::ErrorKind::InvalidData, why);
    let mut text = String::new();
    input.take(MAX_WAIT_BYTES + 1).read_to_string(&mut text)?;
    if text.len() as u64 > MAX_WAIT_BYTES {
        return Err(invalid("oversized pipeline wait profile"));
    }
    let mut lines = text.trim_start_matches('\u{feff}').lines();
    let mixed = match lines.next() {
        Some(WAITS_HEADER) => true,
        Some(QUAD_HEADER) => false,
        _ => return Err(invalid("unknown pipeline wait profile")),
    };
    let mut seen = HashSet::new();
    let mut rows = Vec::new();
    for line in lines.filter(|line| !line.trim().is_empty()) {
        if rows.len() == MAX_WAIT_ROWS {
            return Err(invalid("too many pipeline wait rows"));
        }
        let mut f = line.split_ascii_whitespace();
        let key = f.next().and_then(key_id).ok_or_else(|| invalid("invalid pipeline key"))?;
        let parent = match f.next() {
            Some("-") if mixed => None,
            Some(raw) => Some(key_id(raw).filter(|p| is_quad_of(key, *p))
                .ok_or_else(|| invalid("invalid quad parent link"))?),
            None => return Err(invalid("missing parent key or '-'")),
        };
        let total_us = f.next().and_then(|s| s.parse().ok()).ok_or_else(|| invalid("invalid total wait"))?;
        let distinct_runs = f.next().and_then(|s| s.parse().ok()).ok_or_else(|| invalid("invalid run count"))?;
        if f.next().is_some() || distinct_runs == 0 || !seen.insert(key) {
            return Err(invalid("duplicate or malformed pipeline wait row"));
        }
        rows.push(Evidence { key, parent, total_us, distinct_runs, peak_us: 0 });
    }
    Ok(rows)
}

fn rank_waits(
    rows: Vec<Evidence>, history: &History, capacity: usize, threshold_us: u64,
    pins: &HashSet<String>, now: u64,
) -> Vec<Evidence> {
    let mut objects: HashMap<_, _> = rows.into_iter().map(|r| (r.key, r)).collect();
    for sample in history.values() {
        let row = objects.entry(sample.key).or_insert(Evidence {
            key: sample.key, parent: sample.base, total_us: 0, distinct_runs: 0, peak_us: 0,
        });
        // A legacy '-' may mean parent unknown. A validated higher-fidelity
        // link recovers a quad. If explicit evidence conflicts, omit this object.
        if sample.base.is_some() && row.parent != sample.base {
            objects.remove(&sample.key);
            continue;
        }
        row.peak_us = rank(sample, now).0;
    }
    let mut selected: Vec<_> = objects.into_values()
        .filter(|r| r.score() > 0 && r.score() >= threshold_us && !pins.contains(&format!("{:032x}", r.key)))
        .collect();
    selected.sort_unstable_by_key(|r| (Reverse(r.score()), r.key));
    selected.truncate(capacity.saturating_sub(pins.len()));
    selected
}

// Each bit represents an independently selected and budgeted object. A quad's
// host object is created via its parent only after the live description arrives.
fn candidates(selected: &[Evidence]) -> Candidates {
    let mut out = Candidates::new();
    for row in selected {
        let choice = out.entry(row.parent.unwrap_or(row.key)).or_default();
        if row.parent.is_some() { choice.1 = true; } else { choice.0 = true; }
    }
    out
}

fn wait_profile_path() -> Option<PathBuf> {
    ["LARP_PIPELINE_WAIT_PROFILE", "LARP_QUAD_WAIT_PROFILE"].into_iter()
        .find_map(|key| std::env::var_os(key).filter(|v| !v.is_empty()).map(PathBuf::from))
}

fn choose_candidates(
    history_path: &Path, waits_path: Option<&Path>, capacity: usize, threshold_us: u64,
    pins: &HashSet<String>, now: u64,
) -> io::Result<Candidates> {
    let totals = waits_path.and_then(|path| match File::open(path).and_then(read_waits) {
        Ok(rows) => Some(rows),
        Err(error) => {
            tracing::warn!(%error, path = %path.display(), "pipeline: accumulated waits unavailable; using legacy peaks");
            None
        }
    });
    let history = match read_history(history_path, now) {
        Ok(history) => history,
        Err(error) if totals.is_some() => {
            tracing::warn!(%error, path = %history_path.display(), "pipeline: legacy peaks unavailable; using accumulated waits");
            History::new()
        }
        Err(error) => return Err(error),
    };
    let rows = totals.unwrap_or_default();
    let total_rows = rows.len();
    let selected = rank_waits(rows, &history, capacity, threshold_us, pins, now);
    tracing::info!(total_rows, legacy_rows = history.len(), selected = selected.len(), capacity, threshold_us,
        "pipeline: ranked exact objects by accumulated waits and legacy peaks");
    for row in &selected {
        let parent = row.parent.map(|p| format!("{p:032x}")).unwrap_or_else(|| "-".into());
        let kind = if row.parent.is_some() { "quad" } else { "graphics" };
        tracing::info!(key = %format_args!("{:032x}", row.key), %parent, kind, score_us = row.score(),
            total_wait_us = row.total_us, legacy_peak_us = row.peak_us, distinct_runs = row.distinct_runs,
            "pipeline: selected learned object");
    }
    Ok(candidates(&selected))
}

fn minimum_wait_us() -> u64 {
    std::env::var("LARP_LEARN_PSO_MIN_MS").ok().and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(100).saturating_mul(1_000)
}

fn sibling(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(suffix);
    PathBuf::from(name)
}

fn commit(path: &Path, updates: &History) -> io::Result<()> {
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        fs::create_dir_all(parent)?;
    }
    // The persistent sentinel is harmless: ownership is the OS file handle,
    // released even after a crash. Only one process may merge/replace at once.
    let _lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .share_mode(0)
        .open(sibling(path, ".lock"))?;
    let now = unix_seconds(SystemTime::now());
    let mut history = read_history(path, now)?;
    for sample in updates.values() {
        merge(&mut history, *sample, now)
    }
    let tmp = sibling(path, ".pending");
    let mut output = File::create(&tmp)?;
    writeln!(output, "{HEADER}")?;
    for s in ordered(&history, now) {
        let parent = s
            .base
            .map(|id| format!("{id:032x}"))
            .unwrap_or_else(|| "-".to_owned());
        writeln!(
            output,
            "{:032x} {} {} {}",
            s.key, parent, s.elapsed_us, s.observed_s
        )?;
    }
    output.sync_all()?;
    drop(output);
    // Same-directory replace. The last committed file survives an incomplete write.
    fs::rename(tmp, path)
}

fn writer(path: PathBuf, receiver: Receiver<Sample>) {
    let mut pending = History::new();
    let mut closing = None;
    let mut failures = 0u32;
    loop {
        if pending.is_empty() {
            match receiver.recv() {
                Ok(s) => {
                    if valid_link(s) {
                        merge(&mut pending, s, unix_seconds(SystemTime::now()));
                    }
                }
                Err(_) => return,
            }
        }
        for _ in 0..CHANNEL_SIZE {
            match receiver.try_recv() {
                Ok(s) => {
                    if valid_link(s) {
                        merge(&mut pending, s, unix_seconds(SystemTime::now()));
                    }
                }
                Err(mpsc::TryRecvError::Empty) => break,
                Err(mpsc::TryRecvError::Disconnected) => {
                    closing.get_or_insert_with(Instant::now);
                    break;
                }
            }
        }
        if pending.is_empty() {
            continue;
        }
        match commit(&path, &pending) {
            Ok(()) => {
                pending.clear();
                failures = 0;
            }
            Err(error) => {
                if failures == 0 {
                    tracing::warn!(%error, path = %path.display(), "pipeline: learned profile write deferred");
                }
                failures = failures.saturating_add(1);
                if closing.is_some_and(|t| t.elapsed() >= Duration::from_secs(2)) {
                    tracing::warn!(remaining = pending.len(), %error, "pipeline: learned observations could not be saved on exit");
                    return;
                }
                thread::sleep(Duration::from_millis(100 * u64::from(failures.min(5))));
            }
        }
    }
}

pub(super) fn initialize() {
    PROFILE.get_or_init(|| {
        let path = PathBuf::from(std::env::var_os("LARP_LEARN_PSO_PROFILE").filter(|s| !s.is_empty())?);
        let threshold_us = minimum_wait_us();
        let capacity = super::learned_budget::capacity();
        let waits_path = wait_profile_path();
        let candidates = match choose_candidates(&path, waits_path.as_deref(), capacity, threshold_us,
            super::retained::live_keys(), unix_seconds(SystemTime::now())) {
            Ok(candidates) => candidates,
            Err(error) => {
                tracing::warn!(%error, path = %path.display(), "pipeline: learned profile unavailable");
                return None;
            }
        };
        let (tx, rx) = mpsc::sync_channel(CHANNEL_SIZE);
        let output = path.clone();
        let worker = match thread::Builder::new().name("pipeline-profile".into()).spawn(move || writer(output, rx)) {
            Ok(handle) => handle,
            Err(error) => {
                tracing::warn!(%error, "pipeline: could not start learned profile writer");
                return None;
            }
        };
        let selected: usize = candidates.values().map(|&(a,b)| usize::from(a)+usize::from(b)).sum();
        tracing::info!(path = %path.display(), selected, capacity, threshold_us,
                       "pipeline: learned first-use profile initialized");
        Some(Profile {
            candidates, threshold_us, sender: RwLock::new(Some(tx)), writer: Mutex::new(Some(worker)),
        })
    });
}

pub(super) fn enabled() -> bool {
    PROFILE.get().is_some_and(Option::is_some)
}

pub(super) fn candidates_for(base: &str) -> (bool, bool) {
    PROFILE
        .get()
        .and_then(Option::as_ref)
        .and_then(|p| {
            if p.candidates.is_empty() {
                return None;
            }
            p.candidates.get(&key_id(base)?).copied()
        })
        .unwrap_or_default()
}

pub(super) fn observe(key: &str, base: Option<&str>, elapsed_us: u64) {
    let Some(p) = PROFILE.get().and_then(Option::as_ref) else {
        return;
    };
    if elapsed_us == 0 || elapsed_us < p.threshold_us {
        return;
    }
    let Some(key) = key_id(key) else { return };
    let base = match base {
        Some(raw) => match key_id(raw) {
            Some(id) => Some(id),
            None => return,
        },
        None => None,
    };
    // No file access, blocking send, or heap allocation on the calling thread.
    if let Ok(slot) = p.sender.try_read() {
        if let Some(tx) = slot.as_ref() {
            if tx
                .try_send(Sample {
                    key,
                    base,
                    elapsed_us,
                    observed_s: unix_seconds(SystemTime::now()),
                })
                .is_err()
            {
                DROPPED.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

pub(super) fn shutdown() {
    if let Some(p) = PROFILE.get().and_then(Option::as_ref) {
        p.sender.write().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(worker) = p.writer.lock().unwrap_or_else(|e| e.into_inner()).take() {
            if worker.join().is_err() {
                tracing::warn!("pipeline: learned profile writer stopped unexpectedly");
            }
        }
        let lost = DROPPED.swap(0, Ordering::Relaxed);
        if lost != 0 {
            tracing::warn!(
                lost,
                "pipeline: learned profile channel dropped observations"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    const NOW: u64 = 1_800_000_000;

    fn sample(key: u128, us: u64) -> Sample {
        Sample {
            key,
            base: None,
            elapsed_us: us,
            observed_s: NOW,
        }
    }
    fn scratch() -> PathBuf {
        let nonce = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!("cnf-learn-test-{}-{nonce}", std::process::id()))
    }

    fn shortlist(history: &History, capacity: usize, threshold_us: u64, pins: &HashSet<String>, now: u64) -> Candidates {
        candidates(&rank_waits(Vec::new(), history, capacity, threshold_us, pins, now))
    }

    #[test]
    fn ranking_is_bounded_deterministic_and_deduplicated() {
        let mut h = History::new();
        for id in 0..140 {
            merge(&mut h, sample(id, 100), NOW);
        }
        assert_eq!(h.len(), HISTORY_LIMIT);
        assert!(!h.contains_key(&139));
        merge(&mut h, sample(139, 101), NOW);
        merge(&mut h, sample(139, 99), NOW);
        assert_eq!(ordered(&h, NOW)[0], sample(139, 101));
        assert_eq!(
            shortlist(&h, 1, 101, &HashSet::new(), NOW).get(&139),
            Some(&(true, false))
        );
        assert!(shortlist(&h, 5, 102, &HashSet::new(), NOW).is_empty());
    }

    #[test]
    fn quad_link_selects_the_exact_resource_in_its_own_slot() {
        let key = key_id(&super::super::make::quad_key(&format!("{:032x}", 12))).unwrap();
        let quad = Sample {
            key,
            base: Some(12),
            elapsed_us: 500,
            observed_s: NOW,
        };
        assert!(valid_link(quad));
        assert!(!valid_link(Sample {
            base: Some(13),
            ..quad
        }));
        let mut h = History::new();
        merge(&mut h, sample(12, 400), NOW);
        merge(&mut h, quad, NOW);
        assert_eq!(
            shortlist(&h, 1, 0, &HashSet::new(), NOW).get(&12),
            Some(&(false, true))
        );
        assert_eq!(
            shortlist(&h, 2, 0, &HashSet::new(), NOW).get(&12),
            Some(&(true, true))
        );
    }

    #[test]
    fn preserve_pins_and_age_historical_outliers() {
        let recent = sample(1, 220);
        let old = Sample {
            observed_s: NOW - 2 * HALF_LIFE_S,
            ..sample(2, 800)
        };
        let mut h = History::from([(1, recent), (2, old), (3, sample(3, 990))]);
        // A smaller subsequent observation does not reset the timestamp of a peak.
        merge(&mut h, sample(2, 100), NOW);
        assert_eq!(h[&2], old);
        let pins = HashSet::from([format!("{:032x}", 3)]);
        assert_eq!(
            shortlist(&h, 2, 100, &pins, NOW),
            HashMap::from([(1, (true, false))])
        );
        assert!(shortlist(&h, 1, 100, &pins, NOW).is_empty());
    }

    fn base(key: u128, total_us: u64) -> Evidence {
        Evidence { key, parent: None, total_us, distinct_runs: 1, peak_us: 0 }
    }

    fn quad(parent: u128, total_us: u64) -> Evidence {
        let key = key_id(&super::super::make::quad_key(&format!("{parent:032x}"))).unwrap();
        Evidence { parent: Some(parent), ..base(key, total_us) }
    }

    fn wait_line(row: Evidence) -> String {
        let parent = row.parent.map(|p| format!("{p:032x}")).unwrap_or_else(|| "-".into());
        format!("{:032x} {} {} {}", row.key, parent, row.total_us, row.distinct_runs)
    }

    #[test]
    fn validates_both_wait_formats_and_exact_object_class() {
        let good = quad(6, 120);
        let line = wait_line(good);
        let gfx = wait_line(base(6, 100));
        for header in [QUAD_HEADER, WAITS_HEADER] {
            for bad in [format!("{line}\n{line}"), wait_line(Evidence { parent: Some(7), ..good }),
                        wait_line(Evidence { distinct_runs: 0, ..good }), format!("{line} extra")] {
                assert!(read_waits(format!("{header}\n{bad}\n").as_bytes()).is_err());
            }
            assert_eq!(read_waits(format!("{header}\n{line}").as_bytes()).unwrap(), [good]);
        }
        assert!(read_waits(format!("{QUAD_HEADER}\n{gfx}").as_bytes()).is_err());
        assert!(read_waits(&b"unknown-version\n"[..]).is_err());
        assert_eq!(read_waits(format!("{WAITS_HEADER}\n{gfx}\n{line}").as_bytes()).unwrap(), [base(6, 100), good]);
    }

    #[test]
    fn merges_by_max_preserves_classes_and_charges_each_exact_key() {
        let q = quad(2, 520);
        let totals = vec![base(1, 570), base(2, 72), q, base(3, 530), base(4, 10)];
        // Historical data has only the quad key and overlaps the 520-us total.
        let history = History::from([(1, sample(1, 110)), (q.key, sample(q.key, 490)), (2, sample(2, 560))]);
        let rank = |n, pins: &HashSet<String>| rank_waits(totals.clone(), &history, n, 100, pins, NOW);
        assert_eq!(rank(8, &HashSet::new()).iter().map(|r| (r.key,r.score())).collect::<Vec<_>>(),
                   [(1,570), (2,560), (3,530), (q.key,520)]);
        assert_eq!(candidates(&rank(2, &HashSet::new())).get(&2), Some(&(true,false)));
        assert_eq!(candidates(&rank(4, &HashSet::new())).get(&2), Some(&(true,true)));
        let pins = HashSet::from([format!("{:032x}", 2)]);
        let chosen = candidates(&rank(4, &pins));
        assert_eq!(chosen.get(&2), Some(&(false,true)));
        assert_eq!(chosen.len(), 3);
        assert!(rank(1, &pins).is_empty());
        let tied = rank_waits(vec![base(2, 200),base(1, 200)], &History::new(), 1, 200, &HashSet::new(), NOW);
        assert_eq!(tied, [base(1, 200)]);
        // A key explicitly labeled ordinary cannot also have a proven quad parent.
        let linked = Sample { base: Some(2), ..sample(q.key, 999) };
        assert!(rank_waits(vec![base(q.key, 111)], &History::from([(q.key,linked)]), 1, 0, &HashSet::new(), NOW).is_empty());
    }

    #[test]
    fn missing_invalid_or_empty_source_keeps_other_usable_evidence() {
        let history = scratch();
        let staged = sibling(&history, ".waits");
        fs::write(&history, format!("{HEADER}\n{:032x} - 100 {NOW}\n", 1)).unwrap();
        let select = || choose_candidates(&history, Some(&staged), 4, 10, &HashSet::new(), NOW);
        let legacy = Candidates::from([(1, (true, false))]);
        assert_eq!(select().unwrap(), legacy);
        fs::write(&staged, "malformed").unwrap();
        assert_eq!(select().unwrap(), legacy);
        fs::write(&staged, format!("{QUAD_HEADER}\n")).unwrap();
        assert_eq!(select().unwrap(), legacy);
        let line = wait_line(quad(9, 50));
        fs::write(&staged, format!("{QUAD_HEADER}\n{line}")).unwrap();
        assert_eq!(select().unwrap(), Candidates::from([(1, (true,false)), (9, (false,true))]));
        fs::remove_file(&history).unwrap();
        let just_quad = Candidates::from([(9, (false,true))]);
        assert_eq!(select().unwrap(), just_quad);
        fs::write(&history, "invalid").unwrap();
        assert_eq!(select().unwrap(), just_quad);
        fs::write(&staged, "invalid").unwrap();
        assert!(select().is_err());
        fs::remove_file(staged).unwrap();
        fs::remove_file(history).unwrap();
    }

    #[test]
    #[ignore = "replay staged wait profile and legacy peaks with --ignored --nocapture"]
    fn replay_staged_pipeline_wait_shortlist() {
        let path = wait_profile_path().expect("set LARP_PIPELINE_WAIT_PROFILE or LARP_QUAD_WAIT_PROFILE");
        let rows = read_waits(File::open(path).unwrap()).unwrap();
        let now = unix_seconds(SystemTime::now());
        let history = std::env::var_os("LARP_LEARN_PSO_PROFILE")
            .map(|p| read_history(Path::new(&p), now).unwrap()).unwrap_or_default();
        let selected = rank_waits(rows, &history, super::super::learned_budget::capacity(),
            minimum_wait_us(), super::super::retained::live_keys(), now);
        for row in selected {
            println!("{} score_us={} legacy_peak_us={}", wait_line(row), row.score(), row.peak_us);
        }
    }

    #[test]
    fn merged_writes_survive_contention_and_drain_on_exit() {
        let dir = scratch();
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("profile");
        let lock = OpenOptions::new()
            .write(true)
            .create_new(true)
            .share_mode(0)
            .open(sibling(&path, ".lock"))
            .unwrap();
        let (tx, rx) = mpsc::sync_channel(8);
        let output = path.clone();
        let worker = thread::spawn(move || writer(output, rx));
        tx.send(sample(1, 5)).unwrap();
        drop(tx);
        assert!(commit(&path, &History::new()).is_err());
        drop(lock);
        worker.join().unwrap();
        commit(
            &path,
            &History::from([(2, sample(2, 7)), (1, sample(1, 4))]),
        )
        .unwrap();
        let recovered = read_history(&path, NOW).unwrap();
        assert_eq!((recovered[&1].elapsed_us, recovered[&2].elapsed_us), (5, 7));
        fs::write(&path, format!("{HEADER}\ninvalid\n{:032x} - 10\n", 7)).unwrap();
        let imported = read_history(&path, NOW).unwrap();
        assert_eq!((imported.len(), imported[&7].elapsed_us), (1, 10));
        fs::write(&path, "unsupported version").unwrap();
        assert!(commit(&path, &History::new()).is_err());
        assert_eq!(fs::read_to_string(&path).unwrap(), "unsupported version");
        fs::remove_dir_all(dir).unwrap();
    }
}

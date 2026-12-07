//! Admission limits for speculative pipeline builds. D3D12 does not expose
//! an individual PSO's memory footprint. Tokens account for estimated bytes,
//! while DXGI and system telemetry independently preserve measured headroom.
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant};

const MIB: u64 = 1024 * 1024;
const CHARGE: u64 = 8 * MIB;
const DEFAULT_BUDGET_MIB: u64 = 128;
const GPU_RESERVE: u64 = 512 * MIB;
const RAM_RESERVE: u64 = 2048 * MIB;
const SAMPLE_PERIOD: Duration = Duration::from_millis(250);

static OUTSTANDING: AtomicUsize = AtomicUsize::new(0);
static CAPACITY: LazyLock<usize> = LazyLock::new(|| {
    let mib = match std::env::var("LARP_LEARN_PSO_BUDGET_MB") {
        Ok(v) => match v.trim().parse::<u64>() {
            Ok(value) => value,
            Err(_) => {
                tracing::warn!("pipeline: invalid LARP_LEARN_PSO_BUDGET_MB; disabling speculative builds");
                0
            }
        },
        Err(std::env::VarError::NotPresent) => DEFAULT_BUDGET_MIB,
        Err(_) => 0,
    };
    slots_for_mib(mib)
});

fn slots_for_mib(mib: u64) -> usize {
    // Divide in MiB so even a very large configured value cannot overflow.
    usize::try_from(mib / (CHARGE / MIB)).unwrap_or(usize::MAX)
}

/// Remain budgeted even if a corrupt profile or a writer failure disables learning.
pub(super) fn configured() -> bool {
    static CONFIGURED: LazyLock<bool> = LazyLock::new(||
        std::env::var_os("LARP_LEARN_PSO_PROFILE").is_some_and(|s| !s.is_empty())
    );
    *CONFIGURED
}

/// Nominal object capacity. Pressure can lower the admission limit.
pub(super) fn capacity() -> usize {
    *CAPACITY
}

fn pressure_capacity(budget: u64, usage: u64, free_ram: u64) -> usize {
    let gpu_headroom = budget
        .saturating_sub(usage)
        .saturating_sub(GPU_RESERVE.max(budget / 20));
    let ram_headroom = free_ram.saturating_sub(RAM_RESERVE);
    usize::try_from(gpu_headroom.min(ram_headroom) / CHARGE).unwrap_or(usize::MAX)
}

fn sample_capacity() -> Option<usize> {
    let groups = crate::host::host()?.video_memory_groups()?;
    let [budget, usage, _, _] = groups[0];
    let ram = crate::host::available_physical_ram()?;
    Some(pressure_capacity(budget, usage, ram))
}

fn pressure_limit() -> usize {
    static SAMPLED: Mutex<Option<(Instant, usize)>> = Mutex::new(None);
    let mut sample = SAMPLED.lock().unwrap_or_else(|e| e.into_inner());
    if let Some((when, limit)) = *sample {
        if when.elapsed() < SAMPLE_PERIOD {
            return limit;
        }
    }
    // Unknown headroom skips only speculative admission.
    let limit = sample_capacity().unwrap_or(0);
    *sample = Some((Instant::now(), limit));
    limit
}

fn charge(counter: &AtomicUsize, limit: usize) -> bool {
    counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
        if n < limit { Some(n + 1) } else { None }
    }).is_ok()
}

/// Keep one token for each newly admitted base or quad PSO until its first
/// actual use, canceled admission/build, or teardown.
#[must_use]
#[derive(Debug)]
pub(super) struct Reservation {
    // A private field prevents other modules from constructing uncharged tokens.
    _private: (),
}

pub(super) fn try_reserve() -> Option<Reservation> {
    let maximum = capacity();
    if OUTSTANDING.load(Ordering::Relaxed) >= maximum {
        return None;
    }
    let effective = maximum.min(pressure_limit());
    charge(&OUTSTANDING, effective).then(|| Reservation { _private: () })
}

impl Drop for Reservation {
    fn drop(&mut self) {
        OUTSTANDING.fetch_sub(1, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn configured_mib_counts_whole_objects() {
        assert_eq!(slots_for_mib(0), 0);
        assert_eq!(slots_for_mib(7), 0);
        assert_eq!(slots_for_mib(15), 1);
        assert_eq!(slots_for_mib(DEFAULT_BUDGET_MIB), 16);
    }

    #[test]
    fn preserves_headroom_under_gpu_or_ram_pressure() {
        let gpu = 16 * 1024 * MIB;
        let ram = 8 * 1024 * MIB;
        assert_eq!(pressure_capacity(gpu, gpu + 1, ram), 0);
        assert_eq!(pressure_capacity(gpu, gpu - gpu / 20 - CHARGE, ram), 1);
        assert_eq!(pressure_capacity(2048 * MIB, 1536 * MIB, ram), 0);
        assert_eq!(pressure_capacity(gpu, 0, RAM_RESERVE + 2 * CHARGE), 2);
        assert_eq!(pressure_capacity(gpu, 0, RAM_RESERVE - 1), 0);
    }

    #[test]
    fn concurrent_candidates_cannot_overbook() {
        let allocated = AtomicUsize::new(0);
        std::thread::scope(|scope| {
            let requests: Vec<_> = (0..16)
                .map(|_| scope.spawn(|| charge(&allocated, 3)))
                .collect();
            let granted = requests.into_iter().map(|r| r.join().unwrap()).filter(|&ok| ok).count();
            assert_eq!(granted, 3);
        });
        assert_eq!(allocated.load(Ordering::Relaxed), 3);
        allocated.fetch_sub(1, Ordering::Relaxed);
        assert!(charge(&allocated, 3));
        assert!(!charge(&allocated, 3));
    }
}

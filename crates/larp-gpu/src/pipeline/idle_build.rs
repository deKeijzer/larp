//! An exact, live-verified prediction may use one below-normal compiler thread.
//! A request never waits for admission. Once a driver build starts it cannot be preempted.
use super::*;
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};

const HORIZON: Duration = Duration::from_secs(2);
const SAMPLE: Duration = Duration::from_millis(80);
type Prediction = (&'static str, Instant);
static WORK: OnceLock<Option<SyncSender<Prediction>>> = OnceLock::new();

pub(super) fn running() -> bool { WORK.get().is_some_and(Option::is_some) }

pub(super) fn register(p: &Pending) {
    p.idle_verified.store(true, Ordering::Release);
    WORK.get_or_init(|| {
        let (tx, rx) = sync_channel(16);
        let mut thread = std::thread::Builder::new().name("larp-idle-pso".into());
        if let Some(size) = worker_stack() { thread = thread.stack_size(size); }
        thread.spawn(move || run(rx)).ok()?;
        Some(tx)
    });
}

pub(super) fn predict(previous: &str) {
    if let Some(Some(tx)) = WORK.get()
        && let Some(key) = super::super::idle_prediction::next(previous)
    {
        // Bounded, nonblocking: the first-draw thread never services the prediction.
        if tx.try_send((key, Instant::now())).is_err() {
            super::super::timeline::record(key, "prediction", "idle_queue_full", crate::frame::current(), 0);
        }
    }
}

fn cpu_times() -> Option<(u64, u64)> {
    use windows_sys::Win32::Foundation::FILETIME;
    use windows_sys::Win32::System::Threading::GetSystemTimes;
    let blank = || FILETIME { dwLowDateTime: 0, dwHighDateTime: 0 };
    let (mut idle, mut kernel, mut user) = (blank(), blank(), blank());
    // SAFETY: each pointer names distinct writable storage for one FILETIME.
    if unsafe { GetSystemTimes(&mut idle, &mut kernel, &mut user) } == 0 { return None; }
    let ticks = |t: FILETIME| (u64::from(t.dwHighDateTime) << 32) | u64::from(t.dwLowDateTime);
    Some((ticks(idle), ticks(kernel).checked_add(ticks(user))?))
}

fn cpu_room(old: (u64, u64), new: (u64, u64)) -> bool {
    let idle = new.0.saturating_sub(old.0);
    let total = new.1.saturating_sub(old.1);
    total > 0 && idle <= total && idle >= total.div_ceil(4)
}

fn stock_idle() -> bool {
    WAITING.load(Ordering::Acquire) == 0 && making_now() == 0
        && IN_WAIT.load(Ordering::Acquire) == 0 && !holding_input()
        && !AT_PHASES.load(Ordering::Acquire)
}

fn run(rx: Receiver<Prediction>) {
    use windows::Win32::System::Threading::{GetCurrentThread, SetThreadPriority, THREAD_PRIORITY_BELOW_NORMAL};
    // SAFETY: this changes only the current prediction worker.
    if unsafe { SetThreadPriority(GetCurrentThread(), THREAD_PRIORITY_BELOW_NORMAL) }.is_err() { return; }
    let mut last = None;
    for (key, at) in rx {
        let Some(p) = SHARED.lock().unwrap_or_else(|e| e.into_inner())
            .as_ref().and_then(|t| t.get(key)).cloned() else { continue };
        if !p.idle_verified.load(Ordering::Acquire) || !p.warmed.load(Ordering::Acquire)
            || p.made.get().is_some() || p.asked.load(Ordering::Acquire) != u64::MAX { continue; }
        if HEARTBEAT.load(Ordering::Relaxed) == 0 || !waits_for_all() || pipeline_wait_budget().is_some()
            || !super::super::learned_budget::configured() || super::super::skipped_shader(&p.shaders).is_some() { continue; }
        let mut reason = "idle_expired";
        while at.elapsed() < HORIZON {
            if p.asked.load(Ordering::Acquire) != u64::MAX || p.made.get().is_some() {
                reason = "idle_demand_won";
                break;
            }
            let now = Instant::now();
            let Some(times) = cpu_times() else { reason = "idle_no_cpu_sample"; break };
            let mut room = false;
            match last {
                Some((t, _)) if now.duration_since(t) < SAMPLE => {}
                Some((t, old)) if now.duration_since(t) <= SAMPLE * 4 => {
                    room = cpu_room(old, times);
                    last = Some((now, times));
                }
                _ => last = Some((now, times)),
            }
            if room && stock_idle() {
                if QUEUE.lock().unwrap_or_else(|e| e.into_inner()).recycled == 0 {
                    reason = "idle_no_recycled_slot";
                    std::thread::sleep(SAMPLE);
                    continue;
                }
                if let Some(token) = super::super::learned_budget::try_reserve() {
                    let mut q = QUEUE.lock().unwrap_or_else(|e| e.into_inner());
                    if at.elapsed() < HORIZON && stock_idle() && q.recycled > 0
                        && p.queue_state.load(Ordering::Relaxed) == NOT_QUEUED
                        && p.asked.load(Ordering::Acquire) == u64::MAX && p.made.get().is_none()
                        && !p.live_promoted.load(Ordering::Acquire)
                    {
                        q.recycled -= 1;
                        q.charges.push((p.clone(), token));
                        p.live_promoted.store(true, Ordering::Release);
                        p.idle_claim.store(true, Ordering::Relaxed);
                        p.queue_state.store(MAKING, Ordering::Relaxed);
                        drop(q);
                        p.trace_admission("idle_claim");
                        p.make();
                        reason = "idle_finished";
                        break;
                    }
                    reason = if q.recycled == 0 { "idle_no_recycled_slot" } else { "idle_conflict" };
                } else { reason = "idle_budget_pressure"; }
            } else { reason = if room { "idle_stock_busy" } else { "idle_cpu_busy" }; }
            std::thread::sleep(SAMPLE);
        }
        p.trace(reason, p.trace_attempt.load(Ordering::Relaxed));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn idle_ratio_uses_deltas_and_fails_closed() {
        assert!(cpu_room((500, 800), (525, 900)));
        assert!(!cpu_room((500, 800), (524, 900)));
        assert!(!cpu_room((500, 800), (500, 800)));
        assert!(!cpu_room((500, 800), (700, 900)));
    }
}

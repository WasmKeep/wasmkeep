//! Per-store guest CPU accounting and the epoch ticker that enforces it.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use wasmtime::{CallHook, Engine, Store, UpdateDeadline};

/// The trap raised when a guest runs longer than its CPU budget for one event.
/// Recover it from a call's error with `error.downcast_ref::<CpuBudgetExceeded>()`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("guest exceeded its CPU budget of {budget:?} for this event")]
pub struct CpuBudgetExceeded {
    /// The budget that was exceeded.
    pub budget: Duration,
}

/// Guest calls stopped for exceeding their CPU budget, process-wide.
static BUDGET_EXCEEDED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// How many guest calls this process stopped for exceeding their CPU
/// budget (for metrics).
pub fn cpu_budget_exceeded_total() -> u64 {
    BUDGET_EXCEEDED.load(Ordering::Relaxed)
}

/// CPU time the calling thread has used, from an arbitrary origin. Only
/// readings taken on one thread are compared. On Linux in a VM, time the
/// hypervisor steals may count as the thread's: the kernel leaves it out
/// only when built with `CONFIG_PARAVIRT_TIME_ACCOUNTING`.
#[cfg(any(target_os = "linux", target_os = "macos"))]
fn thread_cpu() -> Duration {
    let t = rustix::time::clock_gettime(rustix::time::ClockId::ThreadCPUTime);
    Duration::new(
        u64::try_from(t.tv_sec).unwrap_or(0),
        u32::try_from(t.tv_nsec).unwrap_or(0),
    )
}

/// Elsewhere, wall time: long computations are then charged the time their
/// thread is preempted too.
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn thread_cpu() -> Duration {
    static ORIGIN: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
    ORIGIN.get_or_init(Instant::now).elapsed()
}

/// A number for the calling thread that no other thread of this process ever
/// gets, to tell whether two readings of [`thread_cpu`] may be compared.
fn this_thread() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    thread_local!(static NUMBER: u64 = NEXT.fetch_add(1, Ordering::Relaxed));
    NUMBER.with(|n| *n)
}

/// A CPU-timed segment this short is conservatively charged its wall time,
/// avoiding the ending CPU-clock syscall. Keep the start read: the segment
/// may turn out long (for example, if preempted) and need exact CPU timing.
const SHORT_CPU_SEGMENT: Duration = Duration::from_micros(50);

/// After this many short CPU-timed segments in a row, the next ones may share
/// a start reading. A thread that is preempted more often than that keeps one
/// reading for each segment.
const SHORT_RUN: u32 = 16;

/// Guest CPU time of one store, kept per *segment*: a stretch of guest code
/// between two call hooks. Wasmtime brackets every host call and every
/// epoch check (where async stores yield) with hooks, so a segment runs on
/// one thread and time spent in the host, awaiting I/O or waiting to be
/// polled again is never counted.
///
/// The budget is meant as CPU time, not wall time: on a loaded node the OS
/// runs other threads in the middle of a guest's work, and that is not the
/// guest's time. Reading the thread's CPU clock is a syscall, and reading it
/// at every hook makes a small request markedly slower, so the meter reads
/// it only where the wall clock can be wrong:
///
/// - A segment that follows an epoch check starts with a thread CPU reading.
/// - Until then, segments are measured with the (cheap) wall clock, capped
///   at two ticks. Without an epoch check in between, a guest cannot really
///   run longer than about one tick, so the cap bounds what preemption adds
///   to one segment.
/// - Once a wall-clock segment lasts longer than a quarter of a tick, the
///   thread was likely preempted (or the guest computes in long stretches,
///   where a reading is cheap next to the work): every later segment of the
///   event starts with a thread CPU reading. That segment often ends
///   at an epoch check, since the epoch advanced while the thread was off its
///   core. An event that makes many host calls on an oversubscribed core
///   avoids repeatedly charging long preemptions as guest time.
/// - After `SHORT_RUN` short ones in a row, segments share a start reading,
///   as long as it is of the same thread and at most a quarter of a tick
///   old. The thread's clock only grows, so if one of them runs long after
///   all, it is charged too much, never too little: by that quarter at most,
///   and never more than its wall time. Then each has its own reading again.
///   So an event of many short segments reads the clock about once each
///   quarter of a tick, not once each time it enters the guest (five times
///   for each row of a query's result).
/// - CPU-timed segments of at most `SHORT_CPU_SEGMENT` are charged their
///   wall time without an ending CPU read. Wall time bounds CPU time from
///   above, so this cannot undercharge a burner. Longer segments still read
///   CPU time at the end, excluding preemption. A start reading is always
///   needed because a segment's length is not known in advance; short
///   segments never switch the event back to wall-only mode.
#[derive(Debug)]
struct Meter {
    total_ns: Option<Arc<AtomicU64>>,
    used: Duration,
    running: Option<Segment>,
    /// The next segment follows an epoch check.
    precise_next: bool,
    /// A wall-clock segment of this event ran long: measure every later one
    /// with a CPU start reading and an end reading only if it runs long.
    precise_rest: bool,
    /// The latest start reading of this event.
    latest: Option<Reading>,
    /// Short CPU-timed segments since the last that was not short.
    short_run: u32,
    /// Most a wall-clock segment is charged.
    cap: Duration,
    /// A wall-clock segment longer than this sets `precise_rest`, and a
    /// reading of the CPU clock older than this is not used again.
    long: Duration,
}

/// The CPU clock of one thread, read at `wall` or just after it.
#[derive(Debug, Clone, Copy)]
struct Reading {
    wall: Instant,
    cpu: Duration,
    thread: u64,
}

#[derive(Debug, Clone, Copy)]
struct Segment {
    wall: Instant,
    /// The thread CPU clock at the start or a little before it, for a
    /// precise segment.
    cpu: Option<Duration>,
}

impl Meter {
    fn new(tick: Duration) -> Self {
        Self {
            total_ns: None,
            used: Duration::ZERO,
            running: None,
            precise_next: false,
            precise_rest: false,
            latest: None,
            short_run: 0,
            cap: tick.saturating_mul(2),
            long: tick / 4,
        }
    }

    fn reset(&mut self) {
        self.used = Duration::ZERO;
        self.running = None;
        self.precise_next = false;
        self.precise_rest = false;
        self.latest = None;
        self.short_run = 0;
    }

    fn enter_guest(&mut self, wall: Instant, thread: u64, cpu: impl FnOnce() -> Duration) {
        let cpu = if std::mem::take(&mut self.precise_next) {
            Some(self.read(wall, thread, cpu))
        } else if self.precise_rest {
            let recent = self.latest.filter(|r| {
                self.short_run >= SHORT_RUN
                    && r.thread == thread
                    && wall.saturating_duration_since(r.wall) <= self.long
            });
            Some(recent.map_or_else(|| self.read(wall, thread, cpu), |r| r.cpu))
        } else {
            None
        };
        self.running = Some(Segment { wall, cpu });
    }

    /// Reads the CPU clock of `thread`, the calling one, and keeps it.
    fn read(&mut self, wall: Instant, thread: u64, cpu: impl FnOnce() -> Duration) -> Duration {
        let cpu = cpu();
        self.latest = Some(Reading { wall, cpu, thread });
        cpu
    }

    fn leave_guest(&mut self, wall: Instant, cpu: impl FnOnce() -> Duration) {
        if let Some(segment) = self.running.take() {
            if segment.cpu.is_none() && wall.saturating_duration_since(segment.wall) > self.long {
                self.precise_rest = true;
            }
            let mut short = segment.cpu.is_some();
            let charge = self.charge(segment, wall, || {
                short = false; // the ending reading, for a long one
                cpu()
            });
            self.short_run = if short {
                self.short_run.saturating_add(1)
            } else {
                0
            };
            self.used += charge;
            if let Some(total) = &self.total_ns {
                total.fetch_add(
                    u64::try_from(charge.as_nanos()).unwrap_or(u64::MAX),
                    Ordering::Relaxed,
                );
            }
        }
    }

    /// An epoch check: the guest is still running, so the next segment is
    /// measured precisely.
    fn checked(&mut self) {
        self.precise_next = true;
    }

    fn charge(&self, segment: Segment, wall: Instant, cpu: impl FnOnce() -> Duration) -> Duration {
        let elapsed = wall.saturating_duration_since(segment.wall);
        match segment.cpu {
            Some(_) if elapsed <= SHORT_CPU_SEGMENT => elapsed,
            Some(start) => cpu().saturating_sub(start).min(elapsed),
            None => elapsed.min(self.cap),
        }
    }

    fn total(&self, wall: Instant, cpu: impl FnOnce() -> Duration) -> Duration {
        self.used
            + self
                .running
                .map_or(Duration::ZERO, |segment| self.charge(segment, wall, cpu))
    }
}

/// How the epoch callback hands control back when the budget is not spent.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Execution {
    /// Guest is invoked with sync calls: keep running.
    Sync,
    /// Guest is invoked with `*_async` calls: yield to the executor on each
    /// tick so one busy guest cannot monopolise a worker thread.
    Async,
}

/// Handle to a store's CPU meter, for stores reused across events.
#[derive(Debug, Clone)]
pub struct CpuMeter {
    meter: Arc<Mutex<Meter>>,
    fuel_enabled: bool,
}

impl CpuMeter {
    /// Starts a new event, resetting CPU accounting and the optional fuel meter.
    pub fn reset_event<T>(&self, store: &mut Store<T>) {
        self.meter.lock().unwrap_or_else(|p| p.into_inner()).reset();
        // A check is due one tick from here, as on a fresh store, and not at once
        // because the store rested since its last event.
        store.set_epoch_deadline(1);
        if self.fuel_enabled {
            // Enabled on this store: setting fuel cannot fail.
            let _ = store.set_fuel(u64::MAX);
        }
    }

    /// Fuel consumed since reset_event, or None when disabled. Read after
    /// the guest call and post-return. Counts Wasmtime work units, not native
    /// instructions or host work; suitable for per-event test assertions.
    /// Traps can leave unflushed accounting in Wasmtime, so failed events
    /// may be undercounted.
    pub fn fuel_used<T>(&self, store: &Store<T>) -> Option<u64> {
        if !self.fuel_enabled {
            return None;
        }
        store.get_fuel().ok().map(|remaining| u64::MAX - remaining)
    }

    /// Whether the guest gave way at an epoch check and has not run since: a
    /// future that is pending then waits for nothing, but to go on computing.
    pub fn gave_way(&self) -> bool {
        self.meter
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .precise_next
    }

    /// Guest time charged since the last reset, including conservative wall
    /// charges for short segments. Call while the guest is stopped or from
    /// the thread running it.
    pub fn used(&self) -> Duration {
        self.meter
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .total(Instant::now(), thread_cpu)
    }
}

/// Installs the CPU meter and budget on a fresh store.
pub(crate) fn install<T: 'static>(
    store: &mut Store<T>,
    budget: Duration,
    tick: Duration,
    execution: Execution,
    total_ns: Option<Arc<AtomicU64>>,
) -> CpuMeter {
    let meter = Arc::new(Mutex::new(Meter {
        total_ns,
        ..Meter::new(tick)
    }));
    let handle = CpuMeter {
        meter: Arc::clone(&meter),
        fuel_enabled: store.get_fuel().is_ok(),
    };

    let hook_meter = Arc::clone(&meter);
    store.call_hook(move |_, hook| {
        let now = Instant::now();
        let mut meter = hook_meter.lock().unwrap_or_else(|p| p.into_inner());
        match hook {
            CallHook::CallingWasm | CallHook::ReturningFromHost => {
                meter.enter_guest(now, this_thread(), thread_cpu);
            }
            CallHook::ReturningFromWasm | CallHook::CallingHost => {
                meter.leave_guest(now, thread_cpu);
            }
        }
        Ok(())
    });

    store.epoch_deadline_callback(move |_| {
        // Runs between `CallingHost` and `ReturningFromHost`: the segment
        // that reached this check is already charged.
        let mut meter = meter.lock().unwrap_or_else(|p| p.into_inner());
        if meter.total(Instant::now(), thread_cpu) > budget {
            BUDGET_EXCEEDED.fetch_add(1, Ordering::Relaxed);
            return Err(CpuBudgetExceeded { budget }.into());
        }
        meter.checked();
        drop(meter);
        Ok(match execution {
            Execution::Sync => UpdateDeadline::Continue(1),
            Execution::Async => UpdateDeadline::Yield(1),
        })
    });
    // Check on the next tick; the callback re-arms one tick at a time.
    store.set_epoch_deadline(1);
    handle
}

/// Background thread advancing the engine epoch every `tick`. Stops when
/// dropped (within one tick).
#[derive(Debug)]
pub(crate) struct Ticker {
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl Ticker {
    pub(crate) fn start(engine: Engine, tick: Duration) -> std::io::Result<Self> {
        let stop = Arc::new(AtomicBool::new(false));
        let thread_stop = Arc::clone(&stop);
        let thread = std::thread::Builder::new()
            .name("wasmkeep-epoch".into())
            .spawn(move || {
                while !thread_stop.load(Ordering::Relaxed) {
                    std::thread::sleep(tick);
                    engine.increment_epoch();
                }
            })?;
        Ok(Self {
            stop,
            thread: Some(thread),
        })
    }
}

impl Drop for Ticker {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TICK: Duration = Duration::from_millis(1);

    fn ms(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    #[test]
    fn meter_counts_only_guest_time() {
        let t0 = Instant::now();
        let mut m = Meter::new(ms(100)); // a cap that does not interfere
        let total = Arc::new(AtomicU64::new(0));
        m.total_ns = Some(Arc::clone(&total));
        let no_cpu = || unreachable!("short segments use the wall clock");
        m.enter_guest(t0, 0, no_cpu);
        m.leave_guest(t0 + ms(10), no_cpu); // 10 ms guest
        m.enter_guest(t0 + ms(500), 0, no_cpu); // 490 ms in a host call
        assert_eq!(m.total(t0 + ms(505), no_cpu), ms(15));
        m.leave_guest(t0 + ms(520), no_cpu);
        assert_eq!(m.total(t0 + ms(9_000), no_cpu), ms(30));
        m.reset();
        assert_eq!(total.load(Ordering::Relaxed), 30_000_000);
    }

    #[test]
    fn a_guest_gave_way_until_it_runs_again() {
        let handle = CpuMeter {
            meter: Arc::new(Mutex::new(Meter::new(Duration::from_millis(1)))),
            fuel_enabled: false,
        };
        let now = Instant::now();
        assert!(!handle.gave_way());
        handle.meter.lock().unwrap().checked();
        assert!(handle.gave_way());
        let zero = || Duration::ZERO;
        handle.meter.lock().unwrap().enter_guest(now, 0, zero);
        assert!(!handle.gave_way());
        // Out of it for a host call.
        handle.meter.lock().unwrap().leave_guest(now, zero);
        assert!(!handle.gave_way());
    }

    #[test]
    fn a_segment_without_an_epoch_check_is_charged_at_most_two_ticks() {
        // Preempted for 60 ms in a short stretch of guest code.
        let t0 = Instant::now();
        let mut m = Meter::new(TICK);
        m.enter_guest(t0, 0, || unreachable!());
        m.leave_guest(t0 + ms(60), || unreachable!());
        assert_eq!(m.total(t0 + ms(60), || unreachable!()), ms(2));
    }

    #[test]
    fn a_segment_after_an_epoch_check_is_charged_its_cpu_time() {
        let t0 = Instant::now();
        let mut m = Meter::new(TICK);
        let first = Duration::from_micros(200);
        m.enter_guest(t0, 0, || unreachable!());
        m.leave_guest(t0 + first, || unreachable!()); // reached a check
        m.checked();
        // 40 ms of wall time, of which the thread ran 7 ms.
        m.enter_guest(t0 + ms(2), 0, || ms(100));
        m.leave_guest(t0 + ms(42), || ms(107));
        assert_eq!(m.total(t0 + ms(42), || unreachable!()), first + ms(7));
        // Back to the wall clock for the segment after a plain host call.
        m.enter_guest(t0 + ms(50), 0, || unreachable!());
        let short = Duration::from_micros(200);
        assert_eq!(
            m.total(t0 + ms(50) + short, || unreachable!()),
            first + ms(7) + short
        );
    }

    #[test]
    fn short_segments_never_read_the_cpu_clock() {
        // An unloaded event: many host calls, a little guest code each.
        let t0 = Instant::now();
        let mut m = Meter::new(TICK);
        let step = Duration::from_micros(100);
        for i in 0..1_000 {
            let at = t0 + step * (2 * i);
            m.enter_guest(at, 0, || unreachable!("short segments use the wall clock"));
            m.leave_guest(at + step, || {
                unreachable!("short segments use the wall clock")
            });
        }
        assert_eq!(m.total(t0, || unreachable!()), ms(100));
    }

    #[test]
    fn a_long_segment_switches_the_rest_of_the_event_to_the_cpu_clock() {
        let t0 = Instant::now();
        let mut m = Meter::new(TICK);
        m.enter_guest(t0, 0, || unreachable!());
        m.leave_guest(t0 + ms(30), || unreachable!()); // preempted: capped
        // Every later segment starts with a CPU reading; long ones end with one.
        m.enter_guest(t0 + ms(31), 0, || ms(100));
        m.leave_guest(t0 + ms(32), || ms(100) + Duration::from_micros(300));
        assert_eq!(
            m.total(t0 + ms(32), || unreachable!()),
            ms(2) + Duration::from_micros(300)
        );
    }

    #[test]
    fn short_switched_segments_charge_wall_without_an_end_cpu_read() {
        use std::cell::Cell;

        let t0 = Instant::now();
        let mut m = Meter::new(TICK);
        m.enter_guest(t0, 0, || unreachable!());
        m.leave_guest(t0 + ms(30), || unreachable!());
        let reads = Cell::new(0);
        let cpu = || {
            reads.set(reads.get() + 1);
            ms(100)
        };
        let mut expected = ms(2);
        for us in [0, 1, 49, 50] {
            let wall = Duration::from_micros(us);
            m.enter_guest(t0, 0, cpu);
            let starts = reads.get();
            assert_eq!(m.total(t0 + wall, cpu), expected + wall);
            m.leave_guest(t0 + wall, cpu);
            assert_eq!(reads.get(), starts, "no end read for {us} us");
            expected += wall;
        }
        assert_eq!(reads.get(), 4, "one start read per segment");
        assert!(m.precise_rest);
        assert_eq!(m.used, expected);
        // Even after many short calls, a preempted segment needs both reads.
        for _ in 0..100 {
            m.enter_guest(t0, 0, cpu);
            m.leave_guest(t0 + Duration::from_micros(1), cpu);
        }
        // The first has the start reading of those calls, the next its own.
        for (wall, more) in [(Duration::from_micros(51), 1), (ms(30), 2)] {
            let before = m.used;
            let before_reads = reads.get();
            m.enter_guest(t0, 0, cpu);
            m.leave_guest(t0 + wall, || {
                reads.set(reads.get() + 1);
                ms(100) + Duration::from_micros(10)
            });
            assert_eq!(reads.get(), before_reads + more);
            assert_eq!(m.used - before, Duration::from_micros(10));
        }
    }

    #[test]
    fn mixed_short_and_long_busy_segments_are_never_undercharged() {
        let mut t = Thread::new();
        let mut m = Meter::new(TICK);
        let mut burned = Duration::ZERO;
        for _ in 0..100 {
            for cpu in [900, 1, 49, 50, 51] {
                let cpu = Duration::from_micros(cpu);
                t.segment(&mut m, cpu, cpu);
                burned += cpu;
                assert!(m.used >= burned, "charged {:?} for {burned:?}", m.used);
                t.host(ms(1), ms(1));
            }
        }
        assert_eq!(m.used, burned);
    }

    #[test]
    fn reset_preserves_thresholds_even_when_the_cap_saturated() {
        let mut meter = Meter::new(Duration::MAX);
        let (cap, long) = (meter.cap, meter.long);
        meter.reset();
        assert_eq!((meter.cap, meter.long), (cap, long));
    }

    #[test]
    fn reset_keeps_the_cap() {
        let t0 = Instant::now();
        let mut m = Meter::new(TICK);
        m.checked();
        m.enter_guest(t0, 0, || ms(1));
        m.leave_guest(t0 + ms(60), || ms(2)); // ran long
        m.reset();
        m.enter_guest(t0, 0, || unreachable!("reset forgets the pending check"));
        m.leave_guest(t0 + ms(60), || unreachable!());
        assert_eq!(m.total(t0, || unreachable!()), ms(2));
        // ... and, from here, that a segment ran long.
        m.reset();
        m.enter_guest(t0, 0, || unreachable!("reset forgets the long segment"));
        m.leave_guest(t0 + Duration::from_micros(100), || unreachable!());
    }

    /// One thread as the meter sees it: a wall clock and its CPU clock.
    struct Thread {
        wall: Instant,
        cpu: Duration,
    }

    impl Thread {
        fn new() -> Self {
            Self {
                wall: Instant::now(),
                cpu: ms(1_000),
            }
        }

        /// One stretch of guest code between two host calls: `wall` passes,
        /// of which the thread is on a core for `cpu`.
        fn segment(&mut self, m: &mut Meter, wall: Duration, cpu: Duration) {
            let at = self.cpu;
            m.enter_guest(self.wall, 0, || at);
            self.wall += wall;
            self.cpu += cpu;
            let at = self.cpu;
            m.leave_guest(self.wall, || at);
        }

        /// A host call: time passes and the host thread does some work.
        fn host(&mut self, wall: Duration, cpu: Duration) {
            self.wall += wall;
            self.cpu += cpu;
        }
    }

    #[test]
    fn preempted_short_segments_are_charged_their_cpu_time() {
        // An event that makes many host calls with a little guest work in
        // between, on an oversubscribed core: each stretch of guest code is
        // preempted for 30 ms. The guest really runs 50 us per stretch.
        let mut t = Thread::new();
        let mut m = Meter::new(TICK);
        for _ in 0..100 {
            t.segment(&mut m, ms(30), Duration::from_micros(50));
            t.host(Duration::from_micros(20), Duration::from_micros(20));
        }
        let used = m.total(t.wall, || unreachable!("no segment running"));
        // 5 ms of guest CPU, plus at most one capped segment.
        assert!(used <= ms(5) + 2 * TICK, "charged {used:?} for 5 ms");
    }

    #[test]
    fn preempted_segments_that_end_at_an_epoch_check_are_charged_their_cpu_time() {
        // The usual shape of preemption: the epoch advanced while the thread
        // was off its core, so the guest's next check point fires the
        // callback as soon as it runs again. The segment ends at an epoch
        // check, the next one is measured precisely, then a host call.
        let mut t = Thread::new();
        let mut m = Meter::new(TICK);
        for _ in 0..100 {
            t.segment(&mut m, ms(30), Duration::from_micros(30));
            m.checked();
            t.segment(&mut m, Duration::from_micros(20), Duration::from_micros(20));
            t.host(Duration::from_micros(20), Duration::from_micros(20));
        }
        let used = m.total(t.wall, || unreachable!("no segment running"));
        // 5 ms of guest CPU, plus at most one capped segment.
        assert!(used <= ms(5) + 2 * TICK, "charged {used:?} for 5 ms");
    }

    #[test]
    fn many_short_segments_after_a_long_one_read_the_clock_once_a_quarter_tick() {
        // The result of a query, page after page: each row enters the guest
        // a few times for about a microsecond, after a long stretch.
        let reads = std::cell::Cell::new(0);
        let us = Duration::from_micros;
        let (mut wall, mut m) = (Instant::now(), Meter::new(TICK));
        let begin = wall;
        m.enter_guest(wall, 0, || unreachable!());
        wall += us(400);
        m.leave_guest(wall, || unreachable!());
        for _ in 0..25_000 {
            m.enter_guest(wall, 0, || {
                reads.set(reads.get() + 1);
                wall - begin
            });
            wall += us(1);
            m.leave_guest(wall, || unreachable!("short: no end reading"));
            wall += us(1);
        }
        assert_eq!(m.used, us(400 + 25_000));
        let quarters = (wall - begin).as_micros() / (TICK / 4).as_micros();
        let most = quarters + u128::from(SHORT_RUN);
        assert!(reads.get() <= most, "{} in {quarters}", reads.get());
    }

    /// A meter that shares readings: one long stretch by the wall clock (1 ms
    /// charged), then a run of short ones of no length at `at`, on thread 1,
    /// whose CPU clock stands at `cpu`.
    fn sharing(at: Instant, cpu: Duration) -> Meter {
        let mut m = Meter::new(TICK);
        m.enter_guest(at - ms(1), 1, || unreachable!());
        m.leave_guest(at, || unreachable!());
        for _ in 0..SHORT_RUN {
            m.enter_guest(at, 1, || cpu);
            m.leave_guest(at, || unreachable!());
        }
        assert_eq!(m.used, ms(1));
        m
    }

    #[test]
    fn a_reading_of_another_thread_is_not_used() {
        let t0 = Instant::now();
        // The store moves at once to a thread that has run for less.
        let mut m = sharing(t0, ms(5_000));
        m.enter_guest(t0, 2, || ms(10));
        m.leave_guest(t0 + ms(3), || ms(12));
        assert_eq!(m.used, ms(1) + ms(2));
        // And to one that has run for more.
        let mut m = sharing(t0, ms(10));
        m.enter_guest(t0, 2, || ms(5_000));
        m.leave_guest(t0 + ms(3), || ms(5_002));
        assert_eq!(m.used, ms(1) + ms(2));
        // Away for a short stretch and back: a reading of its own again.
        let mut m = sharing(t0, ms(10));
        m.enter_guest(t0, 2, || ms(5_000));
        m.leave_guest(t0, || unreachable!());
        m.enter_guest(t0, 1, || ms(10));
        m.leave_guest(t0 + ms(3), || ms(12));
        assert_eq!(m.used, ms(1) + ms(2));
    }

    #[test]
    fn each_thread_has_a_number_of_its_own() {
        let other = std::thread::spawn(this_thread).join().unwrap();
        assert_ne!(this_thread(), other);
        assert_eq!(this_thread(), this_thread());
    }

    #[test]
    fn a_shared_reading_charges_host_work_since_it_up_to_a_quarter_tick() {
        let us = Duration::from_micros;
        let t0 = Instant::now();
        let quarter = TICK / 4;
        // `host` on the same thread since the reading, then a stretch that runs
        // for 100 us and is preempted: 5 ms pass.
        for (host, shared) in [(us(200), true), (quarter, true), (us(251), false)] {
            let mut m = sharing(t0, ms(10));
            let start = ms(10) + host;
            let reads = std::cell::Cell::new(0);
            m.enter_guest(t0 + host, 1, || {
                reads.set(reads.get() + 1);
                start
            });
            assert_eq!(reads.get(), u32::from(!shared), "{host:?}");
            let charged = us(100) + if shared { host } else { Duration::ZERO };
            let (end, cpu) = (t0 + host + ms(5), start + us(100));
            assert_eq!(m.total(end, || cpu), ms(1) + charged, "{host:?}");
            m.leave_guest(end, || cpu);
            assert_eq!(m.used, ms(1) + charged, "{host:?}");
            // The next has a reading of its own.
            m.enter_guest(end, 1, || {
                reads.set(reads.get() + 1);
                cpu
            });
            assert_eq!(reads.get(), 1 + u32::from(!shared), "{host:?}");
        }
        // Not preempted, it is charged what it took, whatever came before.
        let mut m = sharing(t0, ms(10));
        m.enter_guest(t0 + us(200), 1, || unreachable!("shared"));
        m.leave_guest(t0 + us(300), || ms(10) + us(300));
        assert_eq!(m.used, ms(1) + us(100));
    }

    #[test]
    fn a_thread_kept_from_its_core_since_the_reading_reads_again() {
        // The host work was preempted: old by the wall clock, whatever the thread did.
        let t0 = Instant::now();
        let mut m = sharing(t0, ms(10));
        m.enter_guest(t0 + ms(30), 1, || ms(10) + Duration::from_micros(40));
        m.leave_guest(t0 + ms(33), || ms(11) + Duration::from_micros(40));
        assert_eq!(m.used, ms(1) + ms(1));
    }

    #[test]
    fn after_an_epoch_check_a_shared_reading_is_not_used() {
        let t0 = Instant::now();
        let mut m = sharing(t0, ms(10));
        m.enter_guest(t0, 1, || unreachable!("shared"));
        m.leave_guest(t0, || unreachable!());
        m.checked();
        m.enter_guest(t0, 1, || ms(11));
        m.leave_guest(t0 + ms(3), || ms(12));
        assert_eq!(m.used, ms(1) + ms(1));
    }

    #[test]
    fn the_next_event_shares_nothing_with_the_one_before() {
        // Its first long stretch would end the run and age the reading anyway.
        let mut m = sharing(Instant::now(), ms(10));
        assert!(m.latest.is_some() && m.short_run == SHORT_RUN);
        m.reset();
        assert!(m.latest.is_none() && m.short_run == 0);
    }

    #[test]
    fn an_older_reading_charges_too_much_by_a_quarter_tick_at_most() {
        // Any mixture of short and long stretches, preempted or not, with a
        // little or a lot of host work on the same thread in between.
        let mut seed = 1_u64;
        let mut below = |n: u64| {
            seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            (seed >> 33) % n
        };
        let us = Duration::from_micros;
        let mut more = 0;
        for _ in 0..200 {
            let (mut t, mut m) = (Thread::new(), Meter::new(TICK));
            // Measured by the wall clock: it turns the readings on.
            t.segment(&mut m, us(300), us(300));
            for n in 0..500 {
                let before = m.used;
                // Runs of very short ones, so that readings are shared.
                let cpu = us(if n % 40 < 30 {
                    below(3)
                } else {
                    [below(4), below(60), below(900)][below(3) as usize]
                });
                let away = us(if n % 40 < 30 {
                    0
                } else {
                    [0, 0, 0, below(5_000)][below(4) as usize]
                });
                t.segment(&mut m, cpu + away, cpu);
                let charged = m.used - before;
                assert!(charged >= cpu, "{charged:?} for {cpu:?}");
                assert!(charged <= cpu + away, "{charged:?} in {cpu:?} + {away:?}");
                // Or up to the length of a segment too short for a reading.
                let most = (TICK / 4).max(SHORT_CPU_SEGMENT);
                assert!(charged <= cpu + most, "{charged:?} for {cpu:?}");
                more += u32::from(charged > cpu + SHORT_CPU_SEGMENT);
                let host = us(if n % 40 < 30 {
                    below(3)
                } else {
                    [0, 1, below(400)][below(3) as usize]
                });
                t.host(host, host);
            }
        }
        assert!(more > 100, "too few of them had a shared reading: {more}");
    }

    #[test]
    fn many_short_busy_segments_add_up() {
        // A guest that burns its budget in short stretches between host
        // calls, without reaching an epoch check, is still charged in full,
        // loaded or not.
        for preempted in [Duration::ZERO, ms(5)] {
            let mut t = Thread::new();
            let mut m = Meter::new(TICK);
            for i in 0..100 {
                let wall = Duration::from_micros(900)
                    + if i % 2 == 0 {
                        preempted
                    } else {
                        Duration::ZERO
                    };
                t.segment(&mut m, wall, Duration::from_micros(900));
                t.host(Duration::from_micros(10), Duration::from_micros(10));
            }
            let used = m.total(t.wall, || unreachable!("no segment running"));
            assert!(
                used >= ms(90),
                "charged {used:?} for 90 ms (preempted {preempted:?})"
            );
            assert!(
                used <= ms(92),
                "charged {used:?} for 90 ms (preempted {preempted:?})"
            );
        }
    }

    #[test]
    fn leaving_without_entering_is_harmless() {
        let mut m = Meter::new(TICK);
        m.leave_guest(Instant::now(), || unreachable!());
        assert_eq!(m.total(Instant::now(), || unreachable!()), Duration::ZERO);
    }
}

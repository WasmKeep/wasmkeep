use std::time::Duration;

/// Engine-wide settings, the same for every actor on the node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeConfig {
    /// Component instances the pooling allocator pre-reserves slots for.
    /// This is the hard cap on concurrently live instances per node.
    pub max_instances: u32,
    /// Core instances per component instance, on average. A Rust component
    /// built with the WASI adapter has a handful; pools are sized as
    /// `max_instances * core_instances_per_instance`.
    pub core_instances_per_instance: u32,
    /// Maximum size of one linear memory, in bytes (default: 128 MiB).
    pub max_memory_bytes: usize,
    /// Guest CPU time allowed per store (one event), excluding time spent
    /// in host calls and time the OS runs other threads (default:
    /// 50 ms). A guest that exceeds it traps with
    /// [`CpuBudgetExceeded`](crate::CpuBudgetExceeded). Measured with the
    /// thread CPU clock on Linux and macOS, wall time elsewhere; see
    /// `cpu.rs` for how the wall clock stands in for the thread CPU clock on
    /// short stretches of guest code, and how preemption is kept out of
    /// them. Time a hypervisor steals from the VM may be counted: the thread
    /// CPU clock leaves it out only where the guest kernel accounts steal
    /// apart.
    pub cpu_budget: Duration,
    /// How often the epoch advances; the CPU budget is enforced with this
    /// granularity. Must be non-zero.
    pub epoch_tick: Duration,
    /// Meter Wasmtime fuel (work units, never an execution limit).
    /// Counts depend on the component and Wasmtime version, not CPU speed.
    pub measure_fuel: bool,
    /// Most bytes the host copies out of a guest for one host call (or one
    /// export's results), its strings and lists together (default:
    /// [`DEFAULT_MAX_HOSTCALL_BYTES`]). Wasmtime counts a list as its
    /// length times the host type's size, plus what each element holds.
    /// Past it the guest traps before the host allocates anything. The
    /// host's own limits on what one call may carry must fit under it.
    /// Must be non-zero.
    pub max_hostcall_bytes: usize,
    /// Runs components built for WASI 0.3, an experimental world (ADR
    /// 0048, amendment of 2026-12-05; `serve --experimental-wasi-0-3`).
    /// Off by default: the engine is then built without the component
    /// model's asynchronous support, as before the world existed, and a
    /// component that imports or exports any `wasi:*@0.3.*` interface is
    /// refused when compiled ([`Error::Wasi03NotEnabled`](crate::Error::Wasi03NotEnabled)).
    pub experimental_wasi_0_3: bool,
}

/// [`RuntimeConfig::max_hostcall_bytes`] by default: room for the host's
/// largest calls (a 16 MiB body with its head, or a storage call at its
/// own 32 MiB bound) and their framing; Wasmtime's own default is 128 MiB.
pub const DEFAULT_MAX_HOSTCALL_BYTES: usize = 36 << 20;

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            max_instances: 1_000,
            core_instances_per_instance: 8,
            max_memory_bytes: 128 * 1024 * 1024,
            cpu_budget: Duration::from_millis(50),
            epoch_tick: Duration::from_millis(1),
            measure_fuel: true,
            max_hostcall_bytes: DEFAULT_MAX_HOSTCALL_BYTES,
            experimental_wasi_0_3: false,
        }
    }
}

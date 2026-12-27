use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use wasmtime::component::{Component, InstancePre, Linker};
use wasmtime::{Config, Engine, InstanceAllocationStrategy, PoolingAllocationConfig, Store};

use crate::cpu::{self, CpuMeter, Execution, Ticker};
use crate::{Error, RuntimeConfig};

/// Linear memories one component may have (its memory budget is this times
/// `max_memory_bytes`).
pub(crate) const MAX_MEMORIES_PER_COMPONENT: u32 = 2;
/// Core instances (and tables) one component may have.
pub(crate) const MAX_CORE_INSTANCES_PER_COMPONENT: u32 = 32;

/// A configured Wasmtime engine: component model, pooling allocator and epoch
/// interruption, plus the thread that advances the epoch. Cheap to clone;
/// clones share the engine, and the ticker stops when the last clone drops.
#[derive(Debug, Clone)]
pub struct Runtime {
    engine: Engine,
    max_instances: u32,
    cpu_budget: Duration,
    epoch_tick: Duration,
    measure_fuel: bool,
    max_hostcall_bytes: usize,
    wasi_0_3: bool,
    _ticker: Arc<Ticker>,
}

impl Runtime {
    /// Builds the engine.
    pub fn new(config: &RuntimeConfig) -> Result<Self, Error> {
        if config.epoch_tick.is_zero() {
            return Err(Error::InvalidConfig("epoch_tick must be non-zero"));
        }
        if config.epoch_tick.checked_mul(2).is_none() {
            return Err(Error::InvalidConfig("epoch_tick is too large"));
        }
        if config.max_instances == 0 {
            return Err(Error::InvalidConfig("max_instances must be non-zero"));
        }
        if config.core_instances_per_instance == 0 {
            return Err(Error::InvalidConfig(
                "core_instances_per_instance must be non-zero",
            ));
        }
        if config.max_memory_bytes == 0 {
            return Err(Error::InvalidConfig("max_memory_bytes must be non-zero"));
        }
        if config.max_hostcall_bytes == 0 {
            return Err(Error::InvalidConfig("max_hostcall_bytes must be non-zero"));
        }
        let instances = config.max_instances;
        let core_instances = instances
            .checked_mul(config.core_instances_per_instance)
            .ok_or(Error::InvalidConfig(
                "total core instances exceeds u32::MAX",
            ))?;

        let mut pool = PoolingAllocationConfig::default();
        // Every resident actor's store keeps an async stack for reuse, so
        // the stack pool is as large as the instance pool (Wasmtime's
        // default of 1000 capped residents at 1000 whatever max_instances).
        pool.total_component_instances(instances)
            .total_stacks(instances)
            .total_core_instances(core_instances)
            .total_memories(core_instances)
            .total_tables(core_instances)
            .max_memory_size(config.max_memory_bytes)
            // Per component: one component nesting many modules could
            // otherwise take many 128 MiB memories, and many pool slots.
            .max_memories_per_component(MAX_MEMORIES_PER_COMPONENT)
            .max_core_instances_per_component(MAX_CORE_INSTANCES_PER_COMPONENT)
            .max_tables_per_component(MAX_CORE_INSTANCES_PER_COMPONENT);

        let mut cfg = Config::new();
        cfg.wasm_component_model(true)
            // The component model's asynchronous support (WASI 0.3, ADR
            // 0048) is compiled in, and Wasmtime would turn it on by
            // default: both halves are set from the opt-in, so a node
            // without it builds the engine it built before the world
            // existed.
            .concurrency_support(config.experimental_wasi_0_3)
            .wasm_component_model_async(config.experimental_wasi_0_3)
            .epoch_interruption(true)
            .consume_fuel(config.measure_fuel)
            .allocation_strategy(InstanceAllocationStrategy::Pooling(pool));

        let engine = Engine::new(&cfg).map_err(Error::engine_config)?;
        let ticker = Ticker::start(engine.clone(), config.epoch_tick)
            .map_err(|e| Error::EngineConfig(Box::new(e)))?;
        Ok(Self {
            engine,
            max_instances: config.max_instances,
            cpu_budget: config.cpu_budget,
            epoch_tick: config.epoch_tick,
            measure_fuel: config.measure_fuel,
            max_hostcall_bytes: config.max_hostcall_bytes,
            wasi_0_3: config.experimental_wasi_0_3,
            _ticker: Arc::new(ticker),
        })
    }

    /// [`RuntimeConfig::max_hostcall_bytes`].
    pub fn max_hostcall_bytes(&self) -> usize {
        self.max_hostcall_bytes
    }

    /// The hard cap on concurrently live instances (the pool's size).
    pub fn max_instances(&self) -> u32 {
        self.max_instances
    }

    /// Whether this engine runs WASI 0.3 components
    /// ([`RuntimeConfig::experimental_wasi_0_3`]).
    pub fn wasi_0_3(&self) -> bool {
        self.wasi_0_3
    }

    /// Refuses a WASI 0.3 component on an engine without the opt-in,
    /// naming the import and the flag ([`Error::Wasi03NotEnabled`]),
    /// before Wasmtime's own validation error would. On an engine with
    /// it, refuses a component that would be classed WASI 0.2 (no 0.3 name
    /// of its own) while it uses the asynchronous ABI, in itself or a
    /// component it nests ([`Error::AsyncWithoutWasi03`], #545); without
    /// the opt-in, Wasmtime's validator refuses that ABI itself.
    pub(crate) fn check_world(&self, wasm: &[u8]) -> Result<(), Error> {
        match crate::p3::wasi_0_3_name(wasm) {
            Some(name) if !self.wasi_0_3 => Err(Error::Wasi03NotEnabled { name }),
            Some(_) => Ok(()),
            None if self.wasi_0_3 => match crate::p3::async_abi(wasm) {
                Some(what) => Err(Error::AsyncWithoutWasi03 { what }),
                None => Ok(()),
            },
            None => Ok(()),
        }
    }

    /// The underlying engine, for compilation and building linkers.
    /// Use this runtime's store constructors to install CPU accounting and
    /// the effectively unlimited fuel allowance.
    pub fn engine(&self) -> &Engine {
        &self.engine
    }

    /// Compiles a component in memory, without the cache.
    pub fn compile(&self, wasm: &[u8]) -> Result<Component, Error> {
        self.check_world(wasm)?;
        let component = Component::new(&self.engine, wasm).map_err(Error::compile);
        crate::memory::trim_after_compile();
        component
    }

    /// Ahead-of-time compiles a component to bytes loadable by this engine.
    pub fn precompile(&self, wasm: &[u8]) -> Result<Vec<u8>, Error> {
        self.check_world(wasm)?;
        self.engine
            .precompile_component(wasm)
            .map_err(Error::compile)
    }

    /// Resolves a component's imports against `linker` once, so that each
    /// later instantiation only allocates and initialises.
    pub fn instantiate_pre<T: 'static>(
        &self,
        linker: &Linker<T>,
        component: &Component,
    ) -> Result<InstancePre<T>, Error> {
        linker
            .instantiate_pre(component)
            .map_err(Error::instantiate)
    }

    /// Creates a store for one event, driven with sync calls. Guest code
    /// running longer than the CPU budget traps with
    /// [`CpuBudgetExceeded`](crate::CpuBudgetExceeded).
    pub fn new_store<T: 'static>(&self, data: T) -> Store<T> {
        self.store(data, self.cpu_budget, Execution::Sync, None).0
    }

    /// Like [`new_store`](Self::new_store), for stores driven with
    /// `*_async` calls: a running guest also yields to the executor on every
    /// epoch tick.
    pub fn new_async_store<T: 'static>(&self, data: T) -> Store<T> {
        self.store(data, self.cpu_budget, Execution::Async, None).0
    }

    /// Like [`new_async_store`](Self::new_async_store), with its own CPU
    /// budget instead of the runtime's: for instances that run under
    /// another limit than actors (a front's request).
    pub fn new_async_store_with_budget<T: 'static>(&self, data: T, budget: Duration) -> Store<T> {
        self.new_metered_async_store_with_budget(data, budget).0
    }

    /// Like [`new_async_store_with_budget`](Self::new_async_store_with_budget),
    /// with the store's CPU meter, to read what the event used.
    pub fn new_metered_async_store_with_budget<T: 'static>(
        &self,
        data: T,
        budget: Duration,
    ) -> (Store<T>, CpuMeter) {
        self.store(data, budget, Execution::Async, None)
    }

    /// The CPU budget stores get by default.
    pub fn cpu_budget(&self) -> Duration {
        self.cpu_budget
    }

    /// Like [`new_async_store`](Self::new_async_store), for a store reused
    /// across events (an actor's): call [`CpuMeter::reset_event`] at the start of
    /// each event so every event gets the full budget.
    pub fn new_metered_async_store<T: 'static>(&self, data: T) -> (Store<T>, CpuMeter) {
        self.store(data, self.cpu_budget, Execution::Async, None)
    }

    /// Like [`Self::new_metered_async_store_with_budget`]. Add each completed
    /// guest segment to `total_ns`, including start functions and work before
    /// a cancellation. Resetting the event leaves the total intact.
    pub fn new_counted_async_store<T: 'static>(
        &self,
        data: T,
        budget: Duration,
        total_ns: Arc<AtomicU64>,
    ) -> (Store<T>, CpuMeter) {
        self.store(data, budget, Execution::Async, Some(total_ns))
    }

    // u64::MAX per event is effectively unlimited: even 10^12 units/second
    // would take over 200 days to exhaust. Existing CPU and wall budgets
    // stop runaway events; no fuel-driven yields or fuel limits are installed.
    fn store<T: 'static>(
        &self,
        data: T,
        budget: Duration,
        execution: Execution,
        total_ns: Option<Arc<AtomicU64>>,
    ) -> (Store<T>, CpuMeter) {
        let mut store = Store::new(&self.engine, data);
        // Wasmtime copies a call's strings and lists out of the guest
        // before any host check runs: this bounds that copy, for actors and
        // fronts alike, far under its 128 MiB default.
        store.set_hostcall_fuel(self.max_hostcall_bytes);
        if self.measure_fuel {
            let _ = store.set_fuel(u64::MAX); // Enabled by this runtime.
        }
        let meter = cpu::install(&mut store, budget, self.epoch_tick, execution, total_ns);
        (store, meter)
    }
}

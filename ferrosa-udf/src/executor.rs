// Copyright (C) 2026, Ferrosa, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! WASM function executor with SlotMap-backed function registry and instance pooling.
//!
//! Provides real Wasmtime Component Model compilation and invocation for
//! CQL User-Defined Functions. The executor validates WASM at compile time
//! and invokes the `invoke` export at call time with fuel-based metering.
//!
//! Instance pooling amortises the per-call instantiation overhead: a pool
//! of pre-instantiated `(Store, Instance)` pairs is kept per function key.
//! On `call()` the executor tries the pool first; on miss it falls back to
//! fresh instantiation. After a call the instance is returned to the pool
//! (if the pool is not full).
//!
//! The WIT `cql-value` variant is a recursive type (list/set/map/tuple/udt
//! variants contain `cql-value`), which prevents use of `wasmtime::component::bindgen!`
//! (the Component Model type system does not support recursive types in bindgen).
//! Instead, we use the dynamic `Val` API with `Val::Variant` to correctly encode
//! the `cql-value` discriminant names and payloads matching the WIT contract.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use ferrosa_common::{CqlType, CqlValue};
use slotmap::{DefaultKey, SlotMap};
use wasmtime::component::{Component, Instance, Linker, Val};
use wasmtime::{Engine, Store};

use crate::convert::{cql_to_wit, wit_to_cql, WitCqlValue};
use crate::error::UdfError;
use crate::sandbox::{GuestState, MemoryLimitTrap, SandboxConfig, MEMORY_CONFIG_KEY};

/// Opaque handle to a compiled function. O(1) array-index lookup on hot path.
/// Ephemeral: per-process only, never serialized or sent over the network.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FunctionKey(DefaultKey);

// Maximum number of pooled instances kept per function.
// Using a fixed constant avoids a `num_cpus` dependency.
const POOL_MAX_PER_FUNCTION: usize = 8;

type FunctionCacheKey = (String, String, Vec<CqlType>);

/// Compiled WASM component ready for instantiation.
struct CompiledFunction {
    component: Component,
    kind: FunctionKind,
}

/// Registry mapping (keyspace, name) -> compiled function via SlotMap.
///
/// The `slots` SlotMap provides O(1) generational-index lookup on the hot path.
/// The `index` HashMap maps the logical function name to its SlotMap key.
struct FunctionRegistry {
    slots: SlotMap<DefaultKey, Arc<CompiledFunction>>,
    index: HashMap<FunctionCacheKey, FunctionKey>,
}

impl FunctionRegistry {
    fn new() -> Self {
        Self {
            slots: SlotMap::new(),
            index: HashMap::new(),
        }
    }
}

/// A pre-instantiated WASM component instance with its associated store.
struct PooledInstance {
    store: Store<GuestState>,
    instance: Instance,
}

/// Per-function pool of warm `(Store, Instance)` pairs.
///
/// Each function key maps to a `Mutex<Vec<PooledInstance>>`. Acquire pops
/// from the vec; release pushes back (up to `max_per_function`).
struct InstancePool {
    pools: HashMap<FunctionCacheKey, Mutex<Vec<PooledInstance>>>,
    max_per_function: usize,
}

impl InstancePool {
    fn new(max_per_function: usize) -> Self {
        Self {
            pools: HashMap::new(),
            max_per_function,
        }
    }

    /// Ensure a pool entry exists for `key`. No-op if already present.
    fn ensure_pool(&mut self, key: FunctionCacheKey) {
        self.pools
            .entry(key)
            .or_insert_with(|| Mutex::new(Vec::new()));
    }

    /// Try to take a warm instance from the pool. Returns `None` on miss.
    fn acquire(&self, key: &FunctionCacheKey) -> Option<PooledInstance> {
        let pool = self.pools.get(key)?;
        let mut guard = pool.lock().ok()?;
        guard.pop()
    }

    /// Return an instance to the pool. Drops the instance if the pool is full.
    fn release(&self, key: &FunctionCacheKey, instance: PooledInstance) {
        if let Some(pool) = self.pools.get(key) {
            if let Ok(mut guard) = pool.lock() {
                if guard.len() < self.max_per_function {
                    guard.push(instance);
                }
            }
        }
    }

    /// Remove and drop all pooled instances for `key` (called on invalidate).
    fn drain(&self, key: &FunctionCacheKey) {
        if let Some(pool) = self.pools.get(key) {
            if let Ok(mut guard) = pool.lock() {
                guard.clear();
            }
        }
    }
}

/// Executor for WASM-based User-Defined Functions.
///
/// Manages the Wasmtime engine, function registry, instance pool, and sandbox
/// policy. Thread-safe — can be shared across async tasks via `Arc`.
pub struct UdfExecutor {
    engine: Engine,
    config: SandboxConfig,
    registry: RwLock<FunctionRegistry>,
    pool: RwLock<InstancePool>,
    memory_edge: Arc<MemoryLimitEdge>,
}

/// Edge-triggered logging of guest memory-limit failures.
///
/// Logs once when failures start and once when a call succeeds again, however
/// many calls fail in between.
#[derive(Default)]
struct MemoryLimitEdge {
    failing: AtomicBool,
}

impl MemoryLimitEdge {
    fn record<T>(&self, result: Result<T, UdfError>) -> Result<T, UdfError> {
        match &result {
            Err(err @ UdfError::MemoryLimitExceeded { .. }) => {
                if !self.failing.swap(true, Ordering::Relaxed) {
                    tracing::error!(
                        "UDF guest memory limit exceeded; further failures suppressed \
                         until a call succeeds: {err}"
                    );
                }
            }
            Ok(_) => {
                if self.failing.load(Ordering::Relaxed)
                    && self.failing.swap(false, Ordering::Relaxed)
                {
                    tracing::info!("UDF guest memory-limit failures recovered");
                }
            }
            Err(_) => {}
        }
        result
    }
}

/// Live invocation of one streaming aggregate component.
///
/// The instance owns its Wasmtime store and component instance so callers can
/// feed values one row at a time, then finalize exactly once.
pub struct StreamingAggregateInvocation {
    store: Store<GuestState>,
    instance: Instance,
    edge: Arc<MemoryLimitEdge>,
}

impl StreamingAggregateInvocation {
    pub fn update(&mut self, value: f64) -> Result<(), UdfError> {
        let update = self
            .instance
            .get_func(&mut self.store, "update")
            .ok_or_else(|| {
                UdfError::ExecutionFailed("component does not export 'update' function".into())
            })?;
        let result = update
            .call(&mut self.store, &[Val::Float64(value)], &mut [])
            .map_err(map_component_call_error);
        self.edge.record(result)
    }

    pub fn finalize(mut self) -> Result<f64, UdfError> {
        let finalize = self
            .instance
            .get_func(&mut self.store, "finalize")
            .ok_or_else(|| {
                UdfError::ExecutionFailed("component does not export 'finalize' function".into())
            })?;
        let mut results = vec![Val::Float64(f64::NAN)];
        let called = finalize
            .call(&mut self.store, &[], &mut results)
            .map_err(map_component_call_error);
        self.edge.record(called)?;
        match results.pop() {
            Some(Val::Float64(value)) => Ok(value),
            Some(other) => Err(UdfError::TypeMismatch(format!(
                "finalize returned non-f64 value: {other:?}"
            ))),
            None => Err(UdfError::ExecutionFailed(
                "finalize returned no result".into(),
            )),
        }
    }
}

impl UdfExecutor {
    /// Create a new executor with the given sandbox configuration.
    ///
    /// Spawns a background thread (`udf-epoch-ticker`) that increments the
    /// engine epoch once per `config.max_execution_time` interval. This is
    /// required for epoch-based interruption to trigger correctly.
    pub fn new(config: SandboxConfig) -> Result<Self, UdfError> {
        config.validate()?;
        let mut engine_config = wasmtime::Config::new();
        engine_config.consume_fuel(true);
        engine_config.epoch_interruption(true);
        engine_config.wasm_component_model(true);

        let engine = Engine::new(&engine_config)
            .map_err(|e| UdfError::CompilationFailed(format!("engine creation failed: {e}")))?;

        // Spawn the epoch ticker thread so epoch interruption actually fires.
        let engine_for_ticker = engine.clone();
        let tick_interval = config.max_execution_time;
        std::thread::Builder::new()
            .name("udf-epoch-ticker".into())
            .spawn(move || loop {
                std::thread::sleep(tick_interval);
                engine_for_ticker.increment_epoch();
            })
            .map_err(|e| {
                UdfError::CompilationFailed(format!("failed to spawn epoch ticker: {e}"))
            })?;

        let pool = RwLock::new(InstancePool::new(POOL_MAX_PER_FUNCTION));

        Ok(Self {
            engine,
            config,
            registry: RwLock::new(FunctionRegistry::new()),
            pool,
            memory_edge: Arc::new(MemoryLimitEdge::default()),
        })
    }

    /// The engine every component of this executor is compiled for.
    pub(crate) fn engine(&self) -> &Engine {
        &self.engine
    }

    /// The sandbox limits every call runs under.
    pub(crate) fn sandbox(&self) -> &SandboxConfig {
        &self.config
    }

    /// Create a store with the sandbox limiter and `fuel` installed.
    fn new_store(&self, fuel: u64) -> Result<Store<GuestState>, UdfError> {
        let mut store = Store::new(&self.engine, GuestState::new(&self.config));
        store.limiter(|state| state);
        store
            .set_fuel(fuel)
            .map_err(|e| UdfError::ExecutionFailed(format!("failed to set fuel: {e}")))?;
        store.epoch_deadline_trap();
        store.set_epoch_deadline(1);
        Ok(store)
    }

    /// Pre-compile a WASM binary. Called on INSERT into wasm_binaries.
    ///
    /// Validates the WASM component bytes using the Wasmtime compiler.
    /// The compiled component is registered for later invocation and a pool
    /// slot is pre-allocated for the function key.
    /// If an entry already exists for (keyspace, name) it is replaced (CREATE OR REPLACE).
    pub fn compile(
        &self,
        keyspace: &str,
        name: &str,
        arg_types: &[CqlType],
        wasm_bytes: &[u8],
    ) -> Result<(), UdfError> {
        if wasm_bytes.len() > self.config.max_wasm_size {
            return Err(UdfError::BinaryTooLarge {
                size: wasm_bytes.len(),
                max: self.config.max_wasm_size,
            });
        }

        let component = Component::new(&self.engine, wasm_bytes)
            .map_err(|e| UdfError::CompilationFailed(format!("{e}")))?;
        self.register_compiled_function(keyspace, name, arg_types, component, FunctionKind::Scalar)
    }

    /// Pre-compile a WASM streaming aggregate component for RRD rollups.
    ///
    /// Ferrosa's RRD materializer never calls list-style scalar WASM over a
    /// materialized window. A custom rollup must be explicitly registered as a
    /// streaming aggregate and carry the `ferrosa:streaming-aggregate:v1`
    /// component custom-section marker. That marker is the compatibility gate
    /// for the v1 aggregate contract: `init` creates bounded state, `update`
    /// consumes one numeric value at a time, and `finalize` emits one bounded
    /// numeric result.
    pub fn compile_streaming_aggregate(
        &self,
        keyspace: &str,
        name: &str,
        arg_types: &[CqlType],
        wasm_bytes: &[u8],
    ) -> Result<(), UdfError> {
        if wasm_bytes.len() > self.config.max_wasm_size {
            return Err(UdfError::BinaryTooLarge {
                size: wasm_bytes.len(),
                max: self.config.max_wasm_size,
            });
        }

        if !has_streaming_aggregate_abi_marker(wasm_bytes) {
            return Err(UdfError::CompilationFailed(
                "streaming aggregate WASM must declare ferrosa:streaming-aggregate:v1 ABI marker with init/update/finalize contract".into(),
            ));
        }

        let component = Component::new(&self.engine, wasm_bytes)
            .map_err(|e| UdfError::CompilationFailed(format!("{e}")))?;
        self.register_compiled_function(
            keyspace,
            name,
            arg_types,
            component,
            FunctionKind::Aggregate,
        )
    }

    pub fn wasm_declares_streaming_aggregate_abi(wasm_bytes: &[u8]) -> bool {
        has_streaming_aggregate_abi_marker(wasm_bytes)
    }

    fn register_compiled_function(
        &self,
        keyspace: &str,
        name: &str,
        arg_types: &[CqlType],
        component: Component,
        kind: FunctionKind,
    ) -> Result<(), UdfError> {
        tracing::info!(keyspace, name, ?kind, "compiled WASM function");

        let key = (keyspace.to_string(), name.to_string(), arg_types.to_vec());
        let compiled = Arc::new(CompiledFunction { component, kind });

        let mut reg = self.registry.write().expect("registry lock poisoned");
        // Remove old slot if replacing an existing entry.
        if let Some(existing) = reg.index.remove(&key) {
            reg.slots.remove(existing.0);
        }
        let slot_key = reg.slots.insert(compiled);
        reg.index.insert(key.clone(), FunctionKey(slot_key));
        drop(reg);

        // Ensure the pool has an entry for this key.
        if let Ok(mut pool) = self.pool.write() {
            pool.ensure_pool(key);
        }

        Ok(())
    }

    /// Invalidate a registered function (on DROP or CREATE OR REPLACE pre-clear).
    ///
    /// Removes the compiled function from the registry and drains any pooled
    /// instances so stale code is not reused.
    pub fn invalidate(&self, keyspace: &str, name: &str, arg_types: &[CqlType]) {
        let key = (keyspace.to_string(), name.to_string(), arg_types.to_vec());
        let mut reg = self.registry.write().expect("registry lock poisoned");
        if let Some(fk) = reg.index.remove(&key) {
            reg.slots.remove(fk.0);
        }
        drop(reg);
        if let Ok(pool) = self.pool.read() {
            pool.drain(&key);
        }
    }

    /// Resolve a function name to its opaque key and kind for query planning.
    ///
    /// Acquires a read lock and returns immediately. The returned `FunctionKey`
    /// can be passed to `call_by_key` on the hot path without another name lookup.
    pub fn resolve(
        &self,
        keyspace: &str,
        name: &str,
        arg_types: &[CqlType],
    ) -> Result<(FunctionKey, FunctionKind), UdfError> {
        let reg = self.registry.read().expect("registry lock poisoned");
        let fk = *reg
            .index
            .get(&(keyspace.to_string(), name.to_string(), arg_types.to_vec()))
            .ok_or_else(|| UdfError::NotFound {
                keyspace: keyspace.to_string(),
                name: name.to_string(),
            })?;
        let kind = reg.slots.get(fk.0).expect("index/slots out of sync").kind;
        Ok((fk, kind))
    }

    /// Look up the kind of a compiled function by name.
    ///
    /// Returns `NotFound` if the function has not been compiled.
    pub fn get_kind(
        &self,
        keyspace: &str,
        name: &str,
        arg_types: &[CqlType],
    ) -> Result<FunctionKind, UdfError> {
        let reg = self.registry.read().expect("registry lock poisoned");
        let fk = *reg
            .index
            .get(&(keyspace.to_string(), name.to_string(), arg_types.to_vec()))
            .ok_or_else(|| UdfError::NotFound {
                keyspace: keyspace.to_string(),
                name: name.to_string(),
            })?;
        Ok(reg.slots.get(fk.0).expect("index/slots out of sync").kind)
    }

    /// Invoke a UDF. Returns the function's result.
    ///
    /// Tries to acquire a warm `(Store, Instance)` from the instance pool.
    /// On a pool miss a fresh store and instance are created. After the call
    /// the instance is returned to the pool for reuse.
    ///
    /// The conversion chain is:
    /// 1. `CqlValue` -> `WitCqlValue` via `cql_to_wit` (preserves all 26 types)
    /// 2. `WitCqlValue` -> `Val::Variant` via `wit_cql_value_to_val` (WIT encoding)
    /// 3. Call the WASM component's `invoke` export
    /// 4. `Val::Result` -> `Val::Variant` -> `WitCqlValue` via `val_to_wit_cql_value`
    /// 5. `WitCqlValue` -> `CqlValue` via `wit_to_cql` (type-directed reconstruction)
    pub fn call(
        &self,
        keyspace: &str,
        func_name: &str,
        args: Vec<CqlValue>,
        arg_types: &[CqlType],
        return_type: &CqlType,
    ) -> Result<CqlValue, UdfError> {
        let result = self.call_inner(keyspace, func_name, args, arg_types, return_type);
        self.memory_edge.record(result)
    }

    fn call_inner(
        &self,
        keyspace: &str,
        func_name: &str,
        args: Vec<CqlValue>,
        arg_types: &[CqlType],
        return_type: &CqlType,
    ) -> Result<CqlValue, UdfError> {
        let key = (
            keyspace.to_string(),
            func_name.to_string(),
            arg_types.to_vec(),
        );

        let compiled = {
            let reg = self.registry.read().expect("registry lock poisoned");
            let fk = reg.index.get(&key).ok_or_else(|| UdfError::NotFound {
                keyspace: keyspace.to_string(),
                name: func_name.to_string(),
            })?;
            Arc::clone(reg.slots.get(fk.0).expect("index/slots out of sync"))
        };

        // Try to acquire a warm instance from the pool.
        let pooled = self.pool.read().ok().and_then(|p| p.acquire(&key));

        let (mut store, instance) = if let Some(warm) = pooled {
            // Reset resource limits on the warm store before reuse.
            let mut s = warm.store;
            s.set_fuel(self.config.max_fuel)
                .map_err(|e| UdfError::ExecutionFailed(format!("failed to reset fuel: {e}")))?;
            s.epoch_deadline_trap();
            s.set_epoch_deadline(1);
            (s, warm.instance)
        } else {
            // Pool miss — create a fresh store and instantiate.
            let mut s = self.new_store(self.config.max_fuel)?;

            let linker = Linker::<GuestState>::new(&self.engine);
            let inst = linker
                .instantiate(&mut s, &compiled.component)
                .map_err(map_instantiate_error)?;
            (s, inst)
        };

        // Look up the "invoke" export
        let invoke_func = instance.get_func(&mut store, "invoke").ok_or_else(|| {
            UdfError::ExecutionFailed("component does not export 'invoke' function".into())
        })?;

        // Convert CQL args to WIT variant Vals
        let wit_args: Vec<WitCqlValue> = args
            .iter()
            .map(cql_to_wit)
            .collect::<Result<_, UdfError>>()?;
        let args_val = wit_cql_list_to_val(&wit_args);

        // Call the function with dynamic args/results
        let mut results = vec![Val::Bool(false)]; // placeholder for result slot
        let call_result = invoke_func
            .call(&mut store, &[args_val], &mut results)
            .map_err(map_component_call_error);

        // Propagate call errors without returning the instance to the pool.
        call_result?;

        // wasmtime ≥44 no longer requires (and deprecates) the explicit
        // post_return call — the component runtime now handles teardown
        // implicitly. Keep the call site here so the original sequencing
        // is documented, but allow the deprecation under -D warnings.
        #[allow(deprecated)]
        invoke_func
            .post_return(&mut store)
            .map_err(|e| UdfError::ExecutionFailed(format!("post_return failed: {e}")))?;

        // Convert result Val back to CqlValue before returning the instance.
        let result_val = results
            .into_iter()
            .next()
            .ok_or_else(|| UdfError::ExecutionFailed("invoke returned no result".into()))?;

        let cql_result = val_to_cql_result(&result_val, return_type);

        // Return the instance to the pool (only on success; discard on error).
        if cql_result.is_ok() {
            if let Ok(pool) = self.pool.read() {
                pool.release(&key, PooledInstance { store, instance });
            }
        }

        cql_result
    }

    /// Invoke a UDF by opaque key (hot path — O(1) SlotMap lookup).
    ///
    /// The caller must have obtained `key` from `resolve()` at query-plan time.
    /// Acquires a read lock, clones the `Arc`, releases the lock, then proceeds
    /// identically to `call()`.
    pub fn call_by_key(
        &self,
        key: FunctionKey,
        args: Vec<CqlValue>,
        arg_types: &[CqlType],
        return_type: &CqlType,
    ) -> Result<CqlValue, UdfError> {
        let result = self.call_by_key_inner(key, args, arg_types, return_type);
        self.memory_edge.record(result)
    }

    fn call_by_key_inner(
        &self,
        key: FunctionKey,
        args: Vec<CqlValue>,
        _arg_types: &[CqlType],
        return_type: &CqlType,
    ) -> Result<CqlValue, UdfError> {
        let compiled = {
            let reg = self.registry.read().expect("registry lock poisoned");
            Arc::clone(reg.slots.get(key.0).ok_or(UdfError::KeyInvalid)?)
        };

        let mut store = self.new_store(self.config.max_fuel)?;

        let linker = Linker::<GuestState>::new(&self.engine);
        let instance = linker
            .instantiate(&mut store, &compiled.component)
            .map_err(map_instantiate_error)?;

        let invoke_func = instance.get_func(&mut store, "invoke").ok_or_else(|| {
            UdfError::ExecutionFailed("component does not export 'invoke' function".into())
        })?;

        let wit_args: Vec<WitCqlValue> = args
            .iter()
            .map(cql_to_wit)
            .collect::<Result<_, UdfError>>()?;
        let args_val = wit_cql_list_to_val(&wit_args);

        let mut results = vec![Val::Bool(false)];
        invoke_func
            .call(&mut store, &[args_val], &mut results)
            .map_err(map_component_call_error)?;

        // See note above on wasmtime ≥44 deprecating post_return.
        #[allow(deprecated)]
        invoke_func
            .post_return(&mut store)
            .map_err(|e| UdfError::ExecutionFailed(format!("post_return failed: {e}")))?;

        let result_val = results
            .into_iter()
            .next()
            .ok_or_else(|| UdfError::ExecutionFailed("invoke returned no result".into()))?;

        val_to_cql_result(&result_val, return_type)
    }

    /// Invoke a streaming aggregate component with `init`/`update`/`finalize`.
    ///
    /// This RRD rollup path drives one numeric sample per `update` call and
    /// never materializes the input window inside the executor. The v1 ABI is
    /// intentionally narrow: `init()`, `update(value: f64)`, and
    /// `finalize() -> f64`, with component-instance state bounded by the guest.
    pub fn call_streaming_aggregate(
        &self,
        keyspace: &str,
        name: &str,
        arg_types: &[CqlType],
        values: impl IntoIterator<Item = f64>,
    ) -> Result<f64, UdfError> {
        let mut aggregate = self.start_streaming_aggregate(keyspace, name, arg_types)?;
        for value in values {
            aggregate.update(value)?;
        }
        aggregate.finalize()
    }

    /// Start a streaming aggregate invocation and call the guest `init` export.
    pub fn start_streaming_aggregate(
        &self,
        keyspace: &str,
        name: &str,
        arg_types: &[CqlType],
    ) -> Result<StreamingAggregateInvocation, UdfError> {
        let key = (keyspace.to_string(), name.to_string(), arg_types.to_vec());
        let compiled = {
            let reg = self.registry.read().expect("registry lock poisoned");
            let fk = reg.index.get(&key).ok_or_else(|| UdfError::NotFound {
                keyspace: keyspace.to_string(),
                name: name.to_string(),
            })?;
            Arc::clone(reg.slots.get(fk.0).expect("index/slots out of sync"))
        };
        if compiled.kind != FunctionKind::Aggregate {
            return Err(UdfError::TypeMismatch(format!(
                "{keyspace}.{name} is not a streaming aggregate"
            )));
        }

        let mut store = self.new_store(self.config.max_aggregate_fuel)?;

        let linker = Linker::<GuestState>::new(&self.engine);
        let instance = linker
            .instantiate(&mut store, &compiled.component)
            .map_err(map_instantiate_error)?;

        let init = instance.get_func(&mut store, "init").ok_or_else(|| {
            UdfError::ExecutionFailed("component does not export 'init' function".into())
        })?;
        let inited = init
            .call(&mut store, &[], &mut [])
            .map_err(map_component_call_error);
        self.memory_edge.record(inited)?;
        Ok(StreamingAggregateInvocation {
            store,
            instance,
            edge: Arc::clone(&self.memory_edge),
        })
    }

    /// Create a fresh UDA instance by opaque key (hot path — O(1) SlotMap lookup).
    ///
    /// Returns a `(Store, Instance)` pair ready for UDA state accumulation.
    /// The caller must have obtained `key` from `resolve()` at query-plan time.
    pub fn create_uda_instance_by_key(
        &self,
        key: FunctionKey,
    ) -> Result<(Store<GuestState>, wasmtime::component::Instance), UdfError> {
        let compiled = {
            let reg = self.registry.read().expect("registry lock poisoned");
            Arc::clone(reg.slots.get(key.0).ok_or(UdfError::KeyInvalid)?)
        };

        let mut store = self.new_store(self.config.max_aggregate_fuel)?;

        let linker = Linker::<GuestState>::new(&self.engine);
        let instance = linker
            .instantiate(&mut store, &compiled.component)
            .map_err(map_instantiate_error)?;

        Ok((store, instance))
    }

    /// Create a fresh UDA instance by name.
    ///
    /// Acquires a read lock, clones the `Arc`, releases the lock, then
    /// creates a `Store` with the aggregate fuel cap and instantiates the component.
    pub fn create_uda_instance(
        &self,
        keyspace: &str,
        name: &str,
        arg_types: &[CqlType],
    ) -> Result<(Store<GuestState>, wasmtime::component::Instance), UdfError> {
        let compiled = {
            let reg = self.registry.read().expect("registry lock poisoned");
            let fk = reg
                .index
                .get(&(keyspace.to_string(), name.to_string(), arg_types.to_vec()))
                .ok_or_else(|| UdfError::NotFound {
                    keyspace: keyspace.to_string(),
                    name: name.to_string(),
                })?;
            Arc::clone(reg.slots.get(fk.0).expect("index/slots out of sync"))
        };

        let mut store = self.new_store(self.config.max_aggregate_fuel)?;

        let linker = Linker::<GuestState>::new(&self.engine);
        let instance = linker
            .instantiate(&mut store, &compiled.component)
            .map_err(map_instantiate_error)?;

        Ok((store, instance))
    }
}

const STREAMING_AGGREGATE_ABI_MARKER: &[u8] = b"ferrosa:streaming-aggregate:v1";

fn has_streaming_aggregate_abi_marker(wasm_bytes: &[u8]) -> bool {
    wasm_bytes
        .windows(STREAMING_AGGREGATE_ABI_MARKER.len())
        .any(|window| window == STREAMING_AGGREGATE_ABI_MARKER)
}

fn map_instantiate_error(error: wasmtime::Error) -> UdfError {
    match map_component_call_error(error) {
        UdfError::ExecutionFailed(msg) => {
            UdfError::ExecutionFailed(format!("instantiation failed: {msg}"))
        }
        other => other,
    }
}

fn map_component_call_error(error: wasmtime::Error) -> UdfError {
    if let Some(trap) = error.downcast_ref::<MemoryLimitTrap>() {
        return UdfError::MemoryLimitExceeded {
            config_key: MEMORY_CONFIG_KEY,
            configured_bytes: trap.configured_bytes,
            requested_bytes: trap.requested_bytes,
            what: "linear memory",
        };
    }
    let msg = error.to_string();
    if msg.contains("fuel") {
        UdfError::ResourceExhausted(format!("out of fuel: {msg}"))
    } else if msg.contains("epoch") {
        UdfError::ResourceExhausted(format!("execution timeout: {msg}"))
    } else {
        UdfError::ExecutionFailed(msg)
    }
}

/// The kind of a compiled function — scalar UDF or aggregate UDA.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FunctionKind {
    /// User-Defined Function: maps arguments -> return value.
    Scalar,
    /// User-Defined Aggregate: accumulates state across rows.
    Aggregate,
}

// ---------------------------------------------------------------------------
// Val encoding: WitCqlValue -> Val (for passing args to WASM)
// ---------------------------------------------------------------------------

/// Convert a list of WitCqlValue to a `Val::List` of variant-encoded values.
///
/// Each element is encoded as `Val::Variant` with the discriminant name
/// matching the WIT `cql-value` variant case (e.g. `"null"`, `"int-val"`, etc.).
fn wit_cql_list_to_val(values: &[WitCqlValue]) -> Val {
    let items: Vec<Val> = values.iter().map(wit_cql_value_to_val).collect();
    Val::List(items)
}

/// Convert a single `WitCqlValue` to its WIT `cql-value` variant encoding.
///
/// Uses `Val::Variant(discriminant, payload)` where the discriminant name
/// matches the WIT definition exactly (kebab-case). The payload types match
/// the WIT parameter types:
///
/// | WIT case               | Discriminant      | Payload type                        |
/// |------------------------|-------------------|-------------------------------------|
/// | `null`                 | `"null"`          | None                                |
/// | `int-val(s32)`         | `"int-val"`       | `Val::S32`                          |
/// | `bigint-val(s64)`      | `"bigint-val"`    | `Val::S64`                          |
/// | `float-val(f32)`       | `"float-val"`     | `Val::Float32`                      |
/// | `double-val(f64)`      | `"double-val"`    | `Val::Float64`                      |
/// | `boolean-val(bool)`    | `"boolean-val"`   | `Val::Bool`                         |
/// | `text-val(string)`     | `"text-val"`      | `Val::String`                       |
/// | `blob-val(list<u8>)`   | `"blob-val"`      | `Val::List(Vec<Val::U8>)`           |
/// | `uuid-val(string)`     | `"uuid-val"`      | `Val::String`                       |
/// | `timestamp-val(s64)`   | `"timestamp-val"` | `Val::S64`                          |
/// | `date-val(s32)`        | `"date-val"`      | `Val::S32`                          |
/// | `time-val(s64)`        | `"time-val"`      | `Val::S64`                          |
/// | `smallint-val(s16)`    | `"smallint-val"`  | `Val::S16`                          |
/// | `tinyint-val(s8)`      | `"tinyint-val"`   | `Val::S8`                           |
/// | `inet-val(string)`     | `"inet-val"`      | `Val::String`                       |
/// | `decimal-val(t<…>)`    | `"decimal-val"`   | `Val::Tuple([list<u8>, s32])`       |
/// | `varint-val(list<u8>)` | `"varint-val"`    | `Val::List(Vec<Val::U8>)`           |
/// | `duration-val(t<…>)`   | `"duration-val"`  | `Val::Tuple([s32, s32, s64])`       |
/// | `ascii-val(string)`    | `"ascii-val"`     | `Val::String`                       |
/// | `timeuuid-val(string)` | `"timeuuid-val"`  | `Val::String`                       |
/// | `list-val(list<…>)`    | `"list-val"`      | `Val::List(Vec<cql-value variant>)` |
/// | `set-val(list<…>)`     | `"set-val"`       | `Val::List(Vec<cql-value variant>)` |
/// | `map-val(list<…>)`     | `"map-val"`       | `Val::List(Vec<Tuple<cv, cv>>)`     |
/// | `tuple-val(list<…>)`   | `"tuple-val"`     | `Val::List(Vec<cql-value variant>)` |
/// | `udt-val(list<…>)`     | `"udt-val"`       | `Val::List(Vec<Tuple<str, cv>>)`    |
/// | `counter-val(s64)`     | `"counter-val"`   | `Val::S64`                          |
fn wit_cql_value_to_val(v: &WitCqlValue) -> Val {
    match v {
        WitCqlValue::Null => Val::Variant("null".into(), None),
        WitCqlValue::IntVal(i) => variant_with("int-val", Val::S32(*i)),
        WitCqlValue::BigintVal(i) => variant_with("bigint-val", Val::S64(*i)),
        WitCqlValue::FloatVal(f) => variant_with("float-val", Val::Float32(*f)),
        WitCqlValue::DoubleVal(f) => variant_with("double-val", Val::Float64(*f)),
        WitCqlValue::BooleanVal(b) => variant_with("boolean-val", Val::Bool(*b)),
        WitCqlValue::TextVal(s) => variant_with("text-val", Val::String(s.clone())),
        WitCqlValue::BlobVal(b) => variant_with("blob-val", bytes_to_val(b)),
        WitCqlValue::UuidVal(s) => variant_with("uuid-val", Val::String(s.clone())),
        WitCqlValue::TimestampVal(i) => variant_with("timestamp-val", Val::S64(*i)),
        WitCqlValue::DateVal(i) => variant_with("date-val", Val::S32(*i)),
        WitCqlValue::TimeVal(i) => variant_with("time-val", Val::S64(*i)),
        WitCqlValue::SmallintVal(i) => variant_with("smallint-val", Val::S16(*i)),
        WitCqlValue::TinyintVal(i) => variant_with("tinyint-val", Val::S8(*i)),
        WitCqlValue::InetVal(s) => variant_with("inet-val", Val::String(s.clone())),
        WitCqlValue::DecimalVal(bytes, scale) => variant_with(
            "decimal-val",
            Val::Tuple(vec![bytes_to_val(bytes), Val::S32(*scale)]),
        ),
        WitCqlValue::VarintVal(bytes) => variant_with("varint-val", bytes_to_val(bytes)),
        WitCqlValue::DurationVal(m, d, n) => variant_with(
            "duration-val",
            Val::Tuple(vec![Val::S32(*m), Val::S32(*d), Val::S64(*n)]),
        ),
        WitCqlValue::AsciiVal(s) => variant_with("ascii-val", Val::String(s.clone())),
        WitCqlValue::TimeuuidVal(s) => variant_with("timeuuid-val", Val::String(s.clone())),
        WitCqlValue::ListVal(items) => variant_with(
            "list-val",
            Val::List(items.iter().map(wit_cql_value_to_val).collect()),
        ),
        WitCqlValue::SetVal(items) => variant_with(
            "set-val",
            Val::List(items.iter().map(wit_cql_value_to_val).collect()),
        ),
        WitCqlValue::MapVal(entries) => {
            let tuples: Vec<Val> = entries
                .iter()
                .map(|(k, v)| Val::Tuple(vec![wit_cql_value_to_val(k), wit_cql_value_to_val(v)]))
                .collect();
            variant_with("map-val", Val::List(tuples))
        }
        WitCqlValue::TupleVal(items) => variant_with(
            "tuple-val",
            Val::List(items.iter().map(wit_cql_value_to_val).collect()),
        ),
        WitCqlValue::UdtVal(fields) => {
            let tuples: Vec<Val> = fields
                .iter()
                .map(|(name, v)| {
                    Val::Tuple(vec![Val::String(name.clone()), wit_cql_value_to_val(v)])
                })
                .collect();
            variant_with("udt-val", Val::List(tuples))
        }
        WitCqlValue::CounterVal(i) => variant_with("counter-val", Val::S64(*i)),
    }
}

/// Helper: construct `Val::Variant(name, Some(Box::new(payload)))`.
#[inline]
fn variant_with(name: &str, payload: Val) -> Val {
    Val::Variant(name.into(), Some(Box::new(payload)))
}

/// Helper: convert a byte slice to `Val::List(Vec<Val::U8>)`.
#[inline]
fn bytes_to_val(bytes: &[u8]) -> Val {
    Val::List(bytes.iter().map(|b| Val::U8(*b)).collect())
}

// ---------------------------------------------------------------------------
// Val decoding: Val -> WitCqlValue (for reading results from WASM)
// ---------------------------------------------------------------------------

/// Convert a result `Val` from the `invoke` export back to `CqlValue`.
///
/// The WIT contract specifies: `result<cql-value, string>`.
/// The component model encodes this as `Val::Result(Ok(Some(variant)) | Err(Some(string)))`.
fn val_to_cql_result(val: &Val, return_type: &CqlType) -> Result<CqlValue, UdfError> {
    match val {
        Val::Result(result) => match result.as_ref() {
            Ok(Some(inner)) => {
                let wit_val = val_to_wit_cql_value(inner)?;
                wit_to_cql(&wit_val, return_type)
            }
            Ok(None) => Ok(CqlValue::Null),
            Err(Some(err_val)) => {
                let msg = match &**err_val {
                    Val::String(s) => s.clone(),
                    other => format!("UDF error: {other:?}"),
                };
                Err(UdfError::ExecutionFailed(msg))
            }
            Err(None) => Err(UdfError::ExecutionFailed("UDF returned error".into())),
        },
        // If the component returns the variant directly (no result wrapper),
        // try to decode it as a cql-value variant.
        other => {
            let wit_val = val_to_wit_cql_value(other)?;
            wit_to_cql(&wit_val, return_type)
        }
    }
}

/// Decode a `Val::Variant` (cql-value encoding) back to `WitCqlValue`.
///
/// Matches the discriminant name and extracts the typed payload.
/// Handles all 26 variant cases from the WIT contract.
fn val_to_wit_cql_value(val: &Val) -> Result<WitCqlValue, UdfError> {
    match val {
        Val::Variant(disc, payload) => match disc.as_str() {
            "null" => Ok(WitCqlValue::Null),
            "int-val" => {
                let v = extract_s32(payload, "int-val")?;
                Ok(WitCqlValue::IntVal(v))
            }
            "bigint-val" => {
                let v = extract_s64(payload, "bigint-val")?;
                Ok(WitCqlValue::BigintVal(v))
            }
            "float-val" => {
                let v = extract_float32(payload, "float-val")?;
                Ok(WitCqlValue::FloatVal(v))
            }
            "double-val" => {
                let v = extract_float64(payload, "double-val")?;
                Ok(WitCqlValue::DoubleVal(v))
            }
            "boolean-val" => {
                let v = extract_bool(payload, "boolean-val")?;
                Ok(WitCqlValue::BooleanVal(v))
            }
            "text-val" => {
                let v = extract_string(payload, "text-val")?;
                Ok(WitCqlValue::TextVal(v))
            }
            "blob-val" => {
                let v = extract_bytes(payload, "blob-val")?;
                Ok(WitCqlValue::BlobVal(v))
            }
            "uuid-val" => {
                let v = extract_string(payload, "uuid-val")?;
                Ok(WitCqlValue::UuidVal(v))
            }
            "timestamp-val" => {
                let v = extract_s64(payload, "timestamp-val")?;
                Ok(WitCqlValue::TimestampVal(v))
            }
            "date-val" => {
                let v = extract_s32(payload, "date-val")?;
                Ok(WitCqlValue::DateVal(v))
            }
            "time-val" => {
                let v = extract_s64(payload, "time-val")?;
                Ok(WitCqlValue::TimeVal(v))
            }
            "smallint-val" => {
                let v = extract_s16(payload, "smallint-val")?;
                Ok(WitCqlValue::SmallintVal(v))
            }
            "tinyint-val" => {
                let v = extract_s8(payload, "tinyint-val")?;
                Ok(WitCqlValue::TinyintVal(v))
            }
            "inet-val" => {
                let v = extract_string(payload, "inet-val")?;
                Ok(WitCqlValue::InetVal(v))
            }
            "decimal-val" => {
                let (bytes, scale) = extract_decimal(payload)?;
                Ok(WitCqlValue::DecimalVal(bytes, scale))
            }
            "varint-val" => {
                let v = extract_bytes(payload, "varint-val")?;
                Ok(WitCqlValue::VarintVal(v))
            }
            "duration-val" => {
                let (m, d, n) = extract_duration(payload)?;
                Ok(WitCqlValue::DurationVal(m, d, n))
            }
            "ascii-val" => {
                let v = extract_string(payload, "ascii-val")?;
                Ok(WitCqlValue::AsciiVal(v))
            }
            "timeuuid-val" => {
                let v = extract_string(payload, "timeuuid-val")?;
                Ok(WitCqlValue::TimeuuidVal(v))
            }
            "list-val" => {
                let items = extract_cql_value_list(payload, "list-val")?;
                Ok(WitCqlValue::ListVal(items))
            }
            "set-val" => {
                let items = extract_cql_value_list(payload, "set-val")?;
                Ok(WitCqlValue::SetVal(items))
            }
            "map-val" => {
                let entries = extract_cql_value_map(payload)?;
                Ok(WitCqlValue::MapVal(entries))
            }
            "tuple-val" => {
                let items = extract_cql_value_list(payload, "tuple-val")?;
                Ok(WitCqlValue::TupleVal(items))
            }
            "udt-val" => {
                let fields = extract_cql_value_udt(payload)?;
                Ok(WitCqlValue::UdtVal(fields))
            }
            "counter-val" => {
                let v = extract_s64(payload, "counter-val")?;
                Ok(WitCqlValue::CounterVal(v))
            }
            unknown => Err(UdfError::TypeMismatch(format!(
                "unknown cql-value variant discriminant: {unknown}"
            ))),
        },
        other => Err(UdfError::TypeMismatch(format!(
            "expected Val::Variant for cql-value, got: {other:?}"
        ))),
    }
}

// ---------------------------------------------------------------------------
// Payload extraction helpers (for decoding Val payloads)
// ---------------------------------------------------------------------------

fn require_payload<'a>(
    payload: &'a Option<Box<Val>>,
    variant_name: &str,
) -> Result<&'a Val, UdfError> {
    payload
        .as_ref()
        .map(|b| b.as_ref())
        .ok_or_else(|| UdfError::TypeMismatch(format!("{variant_name}: missing payload")))
}

fn extract_bool(payload: &Option<Box<Val>>, name: &str) -> Result<bool, UdfError> {
    match require_payload(payload, name)? {
        Val::Bool(v) => Ok(*v),
        other => Err(UdfError::TypeMismatch(format!(
            "{name}: expected Bool, got {other:?}"
        ))),
    }
}

fn extract_s8(payload: &Option<Box<Val>>, name: &str) -> Result<i8, UdfError> {
    match require_payload(payload, name)? {
        Val::S8(v) => Ok(*v),
        other => Err(UdfError::TypeMismatch(format!(
            "{name}: expected S8, got {other:?}"
        ))),
    }
}

fn extract_s16(payload: &Option<Box<Val>>, name: &str) -> Result<i16, UdfError> {
    match require_payload(payload, name)? {
        Val::S16(v) => Ok(*v),
        other => Err(UdfError::TypeMismatch(format!(
            "{name}: expected S16, got {other:?}"
        ))),
    }
}

fn extract_s32(payload: &Option<Box<Val>>, name: &str) -> Result<i32, UdfError> {
    match require_payload(payload, name)? {
        Val::S32(v) => Ok(*v),
        other => Err(UdfError::TypeMismatch(format!(
            "{name}: expected S32, got {other:?}"
        ))),
    }
}

fn extract_s64(payload: &Option<Box<Val>>, name: &str) -> Result<i64, UdfError> {
    match require_payload(payload, name)? {
        Val::S64(v) => Ok(*v),
        other => Err(UdfError::TypeMismatch(format!(
            "{name}: expected S64, got {other:?}"
        ))),
    }
}

fn extract_float32(payload: &Option<Box<Val>>, name: &str) -> Result<f32, UdfError> {
    match require_payload(payload, name)? {
        Val::Float32(v) => Ok(*v),
        other => Err(UdfError::TypeMismatch(format!(
            "{name}: expected Float32, got {other:?}"
        ))),
    }
}

fn extract_float64(payload: &Option<Box<Val>>, name: &str) -> Result<f64, UdfError> {
    match require_payload(payload, name)? {
        Val::Float64(v) => Ok(*v),
        other => Err(UdfError::TypeMismatch(format!(
            "{name}: expected Float64, got {other:?}"
        ))),
    }
}

fn extract_string(payload: &Option<Box<Val>>, name: &str) -> Result<String, UdfError> {
    match require_payload(payload, name)? {
        Val::String(v) => Ok(v.clone()),
        other => Err(UdfError::TypeMismatch(format!(
            "{name}: expected String, got {other:?}"
        ))),
    }
}

/// Extract `list<u8>` payload as `Vec<u8>`.
fn extract_bytes(payload: &Option<Box<Val>>, name: &str) -> Result<Vec<u8>, UdfError> {
    match require_payload(payload, name)? {
        Val::List(items) => items
            .iter()
            .map(|v| match v {
                Val::U8(b) => Ok(*b),
                other => Err(UdfError::TypeMismatch(format!(
                    "{name}: expected U8 in list, got {other:?}"
                ))),
            })
            .collect(),
        other => Err(UdfError::TypeMismatch(format!(
            "{name}: expected List, got {other:?}"
        ))),
    }
}

/// Extract `tuple<list<u8>, s32>` for decimal-val.
fn extract_decimal(payload: &Option<Box<Val>>) -> Result<(Vec<u8>, i32), UdfError> {
    match require_payload(payload, "decimal-val")? {
        Val::Tuple(fields) if fields.len() == 2 => {
            let bytes = match &fields[0] {
                Val::List(items) => items
                    .iter()
                    .map(|v| match v {
                        Val::U8(b) => Ok(*b),
                        other => Err(UdfError::TypeMismatch(format!(
                            "decimal-val: expected U8 in bytes, got {other:?}"
                        ))),
                    })
                    .collect::<Result<Vec<u8>, _>>()?,
                other => {
                    return Err(UdfError::TypeMismatch(format!(
                        "decimal-val: expected List for bytes, got {other:?}"
                    )));
                }
            };
            let scale = match &fields[1] {
                Val::S32(v) => *v,
                other => {
                    return Err(UdfError::TypeMismatch(format!(
                        "decimal-val: expected S32 for scale, got {other:?}"
                    )));
                }
            };
            Ok((bytes, scale))
        }
        other => Err(UdfError::TypeMismatch(format!(
            "decimal-val: expected Tuple(2), got {other:?}"
        ))),
    }
}

/// Extract `tuple<s32, s32, s64>` for duration-val.
fn extract_duration(payload: &Option<Box<Val>>) -> Result<(i32, i32, i64), UdfError> {
    match require_payload(payload, "duration-val")? {
        Val::Tuple(fields) if fields.len() == 3 => {
            let m = match &fields[0] {
                Val::S32(v) => *v,
                other => {
                    return Err(UdfError::TypeMismatch(format!(
                        "duration-val: expected S32 for months, got {other:?}"
                    )));
                }
            };
            let d = match &fields[1] {
                Val::S32(v) => *v,
                other => {
                    return Err(UdfError::TypeMismatch(format!(
                        "duration-val: expected S32 for days, got {other:?}"
                    )));
                }
            };
            let n = match &fields[2] {
                Val::S64(v) => *v,
                other => {
                    return Err(UdfError::TypeMismatch(format!(
                        "duration-val: expected S64 for nanos, got {other:?}"
                    )));
                }
            };
            Ok((m, d, n))
        }
        other => Err(UdfError::TypeMismatch(format!(
            "duration-val: expected Tuple(3), got {other:?}"
        ))),
    }
}

/// Extract a `list<cql-value>` payload, recursively decoding each element.
fn extract_cql_value_list(
    payload: &Option<Box<Val>>,
    name: &str,
) -> Result<Vec<WitCqlValue>, UdfError> {
    match require_payload(payload, name)? {
        Val::List(items) => items.iter().map(val_to_wit_cql_value).collect(),
        other => Err(UdfError::TypeMismatch(format!(
            "{name}: expected List, got {other:?}"
        ))),
    }
}

/// Extract `list<tuple<cql-value, cql-value>>` for map-val.
fn extract_cql_value_map(
    payload: &Option<Box<Val>>,
) -> Result<Vec<(WitCqlValue, WitCqlValue)>, UdfError> {
    match require_payload(payload, "map-val")? {
        Val::List(items) => items
            .iter()
            .map(|item| match item {
                Val::Tuple(fields) if fields.len() == 2 => {
                    let k = val_to_wit_cql_value(&fields[0])?;
                    let v = val_to_wit_cql_value(&fields[1])?;
                    Ok((k, v))
                }
                other => Err(UdfError::TypeMismatch(format!(
                    "map-val: expected Tuple(2) entry, got {other:?}"
                ))),
            })
            .collect(),
        other => Err(UdfError::TypeMismatch(format!(
            "map-val: expected List, got {other:?}"
        ))),
    }
}

/// Extract `list<tuple<string, cql-value>>` for udt-val.
fn extract_cql_value_udt(
    payload: &Option<Box<Val>>,
) -> Result<Vec<(String, WitCqlValue)>, UdfError> {
    match require_payload(payload, "udt-val")? {
        Val::List(items) => items
            .iter()
            .map(|item| match item {
                Val::Tuple(fields) if fields.len() == 2 => {
                    let name = match &fields[0] {
                        Val::String(s) => s.clone(),
                        other => {
                            return Err(UdfError::TypeMismatch(format!(
                                "udt-val: expected String for field name, got {other:?}"
                            )));
                        }
                    };
                    let v = val_to_wit_cql_value(&fields[1])?;
                    Ok((name, v))
                }
                other => Err(UdfError::TypeMismatch(format!(
                    "udt-val: expected Tuple(2) entry, got {other:?}"
                ))),
            })
            .collect(),
        other => Err(UdfError::TypeMismatch(format!(
            "udt-val: expected List, got {other:?}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compile_rejects_oversized_binary() {
        let config = SandboxConfig {
            max_wasm_size: 100,
            ..Default::default()
        };
        let executor = UdfExecutor::new(config).unwrap();
        let err = executor
            .compile("ks", "func", &[CqlType::Int], &[0u8; 200])
            .unwrap_err();
        assert!(matches!(err, UdfError::BinaryTooLarge { .. }));
    }

    #[test]
    fn compile_rejects_invalid_wasm() {
        let executor = UdfExecutor::new(SandboxConfig::default()).unwrap();
        let err = executor
            .compile("ks", "bad", &[CqlType::Int], b"not valid wasm")
            .unwrap_err();
        assert!(
            matches!(err, UdfError::CompilationFailed(..)),
            "expected CompilationFailed, got: {err:?}"
        );
    }

    #[test]
    fn call_unknown_function_returns_not_found() {
        let executor = UdfExecutor::new(SandboxConfig::default()).unwrap();
        let err = executor
            .call("ks", "missing", vec![], &[], &CqlType::Int)
            .unwrap_err();
        assert!(matches!(err, UdfError::NotFound { .. }));
    }

    #[test]
    fn invalidate_removes_cached_function() {
        let executor = UdfExecutor::new(SandboxConfig::default()).unwrap();
        // Insert via compile() so the registry is populated.
        executor
            .compile("ks", "func", &[CqlType::Int], &minimal_component_bytes())
            .unwrap();
        // Confirm it is present.
        assert!(executor.resolve("ks", "func", &[CqlType::Int]).is_ok());
        executor.invalidate("ks", "func", &[CqlType::Int]);
        // Confirm it is gone.
        assert!(executor.resolve("ks", "func", &[CqlType::Int]).is_err());
    }

    #[test]
    fn engine_has_fuel_and_epoch_enabled() {
        // Verify the engine was configured correctly by creating a store
        // and checking that fuel operations succeed.
        let executor = UdfExecutor::new(SandboxConfig::default()).unwrap();
        let mut store = executor.new_store(1000).unwrap();
        // set_fuel should succeed when fuel consumption is enabled
        store.set_fuel(1000).expect("fuel should be enabled");
        // epoch deadline should be settable when epoch interruption is enabled
        store.set_epoch_deadline(1);
    }

    // ---- Val encoding round-trip tests ----
    // Verify: WitCqlValue -> Val::Variant -> WitCqlValue is lossless

    #[test]
    fn val_roundtrip_null() {
        let orig = WitCqlValue::Null;
        let val = wit_cql_value_to_val(&orig);
        assert_eq!(val, Val::Variant("null".into(), None));
        let back = val_to_wit_cql_value(&val).unwrap();
        assert_eq!(back, orig);
    }

    #[test]
    fn val_roundtrip_scalars() {
        let cases = vec![
            WitCqlValue::IntVal(42),
            WitCqlValue::BigintVal(i64::MAX),
            WitCqlValue::FloatVal(1.5),
            WitCqlValue::DoubleVal(2.5),
            WitCqlValue::BooleanVal(true),
            WitCqlValue::BooleanVal(false),
            WitCqlValue::TextVal("hello world".into()),
            WitCqlValue::BlobVal(vec![0xDE, 0xAD, 0xBE, 0xEF]),
            WitCqlValue::UuidVal("550e8400-e29b-41d4-a716-446655440000".into()),
            WitCqlValue::TimestampVal(1_700_000_000_000),
            WitCqlValue::DateVal(100),
            WitCqlValue::TimeVal(43_200_000_000_000),
            WitCqlValue::SmallintVal(-1234),
            WitCqlValue::TinyintVal(-42),
            WitCqlValue::InetVal("192.168.1.1".into()),
            WitCqlValue::AsciiVal("ASCII".into()),
            WitCqlValue::TimeuuidVal("550e8400-e29b-41d4-a716-446655440000".into()),
            WitCqlValue::CounterVal(999),
        ];
        for case in cases {
            let val = wit_cql_value_to_val(&case);
            let back = val_to_wit_cql_value(&val).unwrap();
            assert_eq!(back, case, "roundtrip failed for {case:?}");
        }
    }

    #[test]
    fn val_roundtrip_decimal() {
        let orig = WitCqlValue::DecimalVal(vec![1, 2, 3], 5);
        let val = wit_cql_value_to_val(&orig);
        let back = val_to_wit_cql_value(&val).unwrap();
        assert_eq!(back, orig);
    }

    #[test]
    fn val_roundtrip_varint() {
        let orig = WitCqlValue::VarintVal(vec![0xFF, 0x01]);
        let val = wit_cql_value_to_val(&orig);
        let back = val_to_wit_cql_value(&val).unwrap();
        assert_eq!(back, orig);
    }

    #[test]
    fn val_roundtrip_duration() {
        let orig = WitCqlValue::DurationVal(1, 15, 3_600_000_000_000);
        let val = wit_cql_value_to_val(&orig);
        let back = val_to_wit_cql_value(&val).unwrap();
        assert_eq!(back, orig);
    }

    #[test]
    fn val_roundtrip_list() {
        let orig = WitCqlValue::ListVal(vec![
            WitCqlValue::IntVal(1),
            WitCqlValue::IntVal(2),
            WitCqlValue::IntVal(3),
        ]);
        let val = wit_cql_value_to_val(&orig);
        let back = val_to_wit_cql_value(&val).unwrap();
        assert_eq!(back, orig);
    }

    #[test]
    fn val_roundtrip_set() {
        let orig = WitCqlValue::SetVal(vec![
            WitCqlValue::TextVal("a".into()),
            WitCqlValue::TextVal("b".into()),
        ]);
        let val = wit_cql_value_to_val(&orig);
        let back = val_to_wit_cql_value(&val).unwrap();
        assert_eq!(back, orig);
    }

    #[test]
    fn val_roundtrip_map() {
        let orig = WitCqlValue::MapVal(vec![
            (WitCqlValue::IntVal(1), WitCqlValue::TextVal("one".into())),
            (WitCqlValue::IntVal(2), WitCqlValue::TextVal("two".into())),
        ]);
        let val = wit_cql_value_to_val(&orig);
        let back = val_to_wit_cql_value(&val).unwrap();
        assert_eq!(back, orig);
    }

    #[test]
    fn val_roundtrip_tuple() {
        let orig = WitCqlValue::TupleVal(vec![
            WitCqlValue::IntVal(42),
            WitCqlValue::Null,
            WitCqlValue::TextVal("hello".into()),
        ]);
        let val = wit_cql_value_to_val(&orig);
        let back = val_to_wit_cql_value(&val).unwrap();
        assert_eq!(back, orig);
    }

    #[test]
    fn val_roundtrip_udt() {
        let orig = WitCqlValue::UdtVal(vec![
            ("street".into(), WitCqlValue::TextVal("123 Main".into())),
            ("zip".into(), WitCqlValue::IntVal(62701)),
            ("apt".into(), WitCqlValue::Null),
        ]);
        let val = wit_cql_value_to_val(&orig);
        let back = val_to_wit_cql_value(&val).unwrap();
        assert_eq!(back, orig);
    }

    #[test]
    fn val_roundtrip_nested_collections() {
        // list<list<int>> — tests recursive encoding
        let orig = WitCqlValue::ListVal(vec![
            WitCqlValue::ListVal(vec![WitCqlValue::IntVal(1), WitCqlValue::IntVal(2)]),
            WitCqlValue::ListVal(vec![WitCqlValue::IntVal(3)]),
        ]);
        let val = wit_cql_value_to_val(&orig);
        let back = val_to_wit_cql_value(&val).unwrap();
        assert_eq!(back, orig);
    }

    #[test]
    fn val_roundtrip_map_with_list_values() {
        // map<text, list<int>> — tests nested collections in map values
        let orig = WitCqlValue::MapVal(vec![(
            WitCqlValue::TextVal("key".into()),
            WitCqlValue::ListVal(vec![WitCqlValue::IntVal(1), WitCqlValue::IntVal(2)]),
        )]);
        let val = wit_cql_value_to_val(&orig);
        let back = val_to_wit_cql_value(&val).unwrap();
        assert_eq!(back, orig);
    }

    #[test]
    fn val_roundtrip_empty_collections() {
        let cases = vec![
            WitCqlValue::ListVal(vec![]),
            WitCqlValue::SetVal(vec![]),
            WitCqlValue::MapVal(vec![]),
            WitCqlValue::TupleVal(vec![]),
            WitCqlValue::UdtVal(vec![]),
        ];
        for case in cases {
            let val = wit_cql_value_to_val(&case);
            let back = val_to_wit_cql_value(&val).unwrap();
            assert_eq!(back, case, "empty collection roundtrip failed for {case:?}");
        }
    }

    #[test]
    fn val_result_ok_decodes() {
        // Simulate what a WASM component returns: Result<cql-value, string>
        let inner = wit_cql_value_to_val(&WitCqlValue::IntVal(42));
        let result_val = Val::Result(Ok(Some(Box::new(inner))));
        let cql = val_to_cql_result(&result_val, &CqlType::Int).unwrap();
        assert_eq!(cql, CqlValue::Int(42));
    }

    #[test]
    fn val_result_ok_null_decodes() {
        let result_val = Val::Result(Ok(None));
        let cql = val_to_cql_result(&result_val, &CqlType::Int).unwrap();
        assert_eq!(cql, CqlValue::Null);
    }

    #[test]
    fn val_result_err_decodes() {
        let result_val = Val::Result(Err(Some(Box::new(Val::String("division by zero".into())))));
        let err = val_to_cql_result(&result_val, &CqlType::Int).unwrap_err();
        match err {
            UdfError::ExecutionFailed(msg) => assert_eq!(msg, "division by zero"),
            other => panic!("expected ExecutionFailed, got {other:?}"),
        }
    }

    #[test]
    fn val_to_wit_rejects_non_variant() {
        // Raw scalars should fail since cql-value must be a Variant
        let err = val_to_wit_cql_value(&Val::S32(42)).unwrap_err();
        assert!(matches!(err, UdfError::TypeMismatch(..)));
    }

    #[test]
    fn val_to_wit_rejects_unknown_discriminant() {
        let err = val_to_wit_cql_value(&Val::Variant("bogus".into(), None)).unwrap_err();
        assert!(matches!(err, UdfError::TypeMismatch(ref msg) if msg.contains("unknown")));
    }

    #[test]
    fn wit_cql_list_to_val_encodes_args() {
        let args = vec![WitCqlValue::IntVal(1), WitCqlValue::TextVal("hi".into())];
        let val = wit_cql_list_to_val(&args);
        match val {
            Val::List(items) => {
                assert_eq!(items.len(), 2);
                assert!(matches!(&items[0], Val::Variant(d, _) if d == "int-val"));
                assert!(matches!(&items[1], Val::Variant(d, _) if d == "text-val"));
            }
            other => panic!("expected List, got {other:?}"),
        }
    }

    // ---- Cache lifecycle tests ----

    #[test]
    fn compile_streaming_aggregate_rejects_scalar_component_without_abi_marker() {
        let executor = UdfExecutor::new(SandboxConfig::default()).unwrap();
        let err = executor
            .compile_streaming_aggregate(
                "ks",
                "stddev",
                &[CqlType::Double],
                &minimal_component_bytes(),
            )
            .unwrap_err();

        assert!(
            matches!(err, UdfError::CompilationFailed(ref msg) if msg.contains("streaming aggregate")),
            "expected ABI marker rejection, got: {err:?}"
        );
        assert!(executor
            .resolve("ks", "stddev", &[CqlType::Double])
            .is_err());
    }

    #[test]
    fn compile_streaming_aggregate_marks_function_as_aggregate() {
        let executor = UdfExecutor::new(SandboxConfig::default()).unwrap();
        executor
            .compile_streaming_aggregate(
                "ks",
                "stddev",
                &[CqlType::Double],
                &minimal_streaming_aggregate_component_bytes(),
            )
            .unwrap();

        let (_, kind) = executor
            .resolve("ks", "stddev", &[CqlType::Double])
            .unwrap();
        assert_eq!(kind, FunctionKind::Aggregate);
        assert_eq!(
            executor
                .get_kind("ks", "stddev", &[CqlType::Double])
                .unwrap(),
            FunctionKind::Aggregate
        );
    }

    #[test]
    fn streaming_stddev_aggregate_consumes_values_one_at_a_time() {
        let executor = UdfExecutor::new(SandboxConfig::default()).unwrap();
        executor
            .compile_streaming_aggregate(
                "ks",
                "stddev",
                &[CqlType::Double],
                &stddev_streaming_aggregate_component_bytes(),
            )
            .unwrap();

        let result = executor
            .call_streaming_aggregate(
                "ks",
                "stddev",
                &[CqlType::Double],
                [2.0, 4.0, 4.0, 4.0, 5.0, 5.0, 7.0, 9.0],
            )
            .unwrap();

        assert!((result - 2.0).abs() < 1e-10);
    }

    #[test]
    fn streaming_stddev_aggregate_can_be_driven_by_row_updates() {
        let executor = UdfExecutor::new(SandboxConfig::default()).unwrap();
        executor
            .compile_streaming_aggregate(
                "ks",
                "stddev",
                &[CqlType::Double],
                &stddev_streaming_aggregate_component_bytes(),
            )
            .unwrap();

        let mut aggregate = executor
            .start_streaming_aggregate("ks", "stddev", &[CqlType::Double])
            .unwrap();
        for value in [10.0, 10.0, 14.0, 14.0] {
            aggregate.update(value).unwrap();
        }

        let result = aggregate.finalize().unwrap();
        assert!((result - 2.0).abs() < 1e-10);
    }

    #[test]
    fn streaming_aggregate_start_rejects_scalar_function_registration() {
        let executor = UdfExecutor::new(SandboxConfig::default()).unwrap();
        executor
            .compile(
                "ks",
                "scalar_stddev",
                &[CqlType::Double],
                &minimal_component_bytes(),
            )
            .unwrap();

        let err =
            match executor.start_streaming_aggregate("ks", "scalar_stddev", &[CqlType::Double]) {
                Ok(_) => panic!("scalar function must not start as streaming aggregate"),
                Err(err) => err,
            };

        assert!(
            matches!(err, UdfError::TypeMismatch(ref msg) if msg.contains("not a streaming aggregate")),
            "expected streaming aggregate kind rejection, got: {err:?}"
        );
    }

    #[test]
    fn compile_valid_component_populates_cache() {
        let executor = UdfExecutor::new(SandboxConfig::default()).unwrap();

        // Before compile: resolve should fail with NotFound.
        assert!(
            executor.resolve("ks", "func", &[CqlType::Int]).is_err(),
            "resolve should fail before compile()"
        );

        executor
            .compile("ks", "func", &[CqlType::Int], &minimal_component_bytes())
            .unwrap();

        // After compile: resolve should succeed.
        assert!(
            executor.resolve("ks", "func", &[CqlType::Int]).is_ok(),
            "registry should contain compiled function after compile()"
        );
    }

    #[test]
    fn compile_same_name_replaces_cached_entry() {
        let executor = UdfExecutor::new(SandboxConfig::default()).unwrap();

        // Compile once and capture the FunctionKey.
        executor
            .compile("ks", "func", &[CqlType::Int], &minimal_component_bytes())
            .unwrap();
        let (first_key, _) = executor.resolve("ks", "func", &[CqlType::Int]).unwrap();

        // Compile same (keyspace, name) again — old slot is removed, new one inserted.
        executor
            .compile("ks", "func", &[CqlType::Int], &minimal_component_bytes())
            .unwrap();
        let (second_key, _) = executor.resolve("ks", "func", &[CqlType::Int]).unwrap();

        // The SlotMap keys should differ because the old slot was replaced.
        assert_ne!(
            first_key, second_key,
            "recompiling should produce a new FunctionKey (old slot removed)"
        );
    }

    #[test]
    fn compile_different_keyspaces_are_independent() {
        let executor = UdfExecutor::new(SandboxConfig::default()).unwrap();
        executor
            .compile("ks1", "func", &[CqlType::Int], &minimal_component_bytes())
            .unwrap();
        executor
            .compile("ks2", "func", &[CqlType::Int], &minimal_component_bytes())
            .unwrap();

        assert!(
            executor.resolve("ks1", "func", &[CqlType::Int]).is_ok(),
            "ks1/func should be registered"
        );
        assert!(
            executor.resolve("ks2", "func", &[CqlType::Int]).is_ok(),
            "ks2/func should be registered"
        );

        // Invalidating one keyspace should not affect the other.
        executor.invalidate("ks1", "func", &[CqlType::Int]);
        assert!(
            executor.resolve("ks1", "func", &[CqlType::Int]).is_err(),
            "ks1/func should be gone after invalidate"
        );
        assert!(
            executor.resolve("ks2", "func", &[CqlType::Int]).is_ok(),
            "ks2/func should still be registered"
        );
    }

    #[test]
    fn compile_same_name_different_arg_types_are_independent() {
        let executor = UdfExecutor::new(SandboxConfig::default()).unwrap();
        executor
            .compile("ks", "func", &[CqlType::Int], &minimal_component_bytes())
            .unwrap();
        executor
            .compile(
                "ks",
                "func",
                &[CqlType::Varchar],
                &minimal_component_bytes(),
            )
            .unwrap();

        assert!(executor.resolve("ks", "func", &[CqlType::Int]).is_ok());
        assert!(executor.resolve("ks", "func", &[CqlType::Varchar]).is_ok());

        executor.invalidate("ks", "func", &[CqlType::Int]);

        assert!(executor.resolve("ks", "func", &[CqlType::Int]).is_err());
        assert!(executor.resolve("ks", "func", &[CqlType::Varchar]).is_ok());
    }

    #[test]
    fn call_compiled_component_without_invoke_export_fails() {
        // The minimal component has no "invoke" export, so call() should fail
        // with an execution error (not NotFound).
        let executor = UdfExecutor::new(SandboxConfig::default()).unwrap();
        executor
            .compile("ks", "noinvoke", &[], &minimal_component_bytes())
            .unwrap();

        let err = executor
            .call("ks", "noinvoke", vec![], &[], &CqlType::Int)
            .unwrap_err();
        assert!(
            matches!(err, UdfError::ExecutionFailed(ref msg) if msg.contains("invoke")),
            "expected ExecutionFailed mentioning 'invoke', got: {err:?}"
        );
    }

    #[test]
    fn invalidate_then_call_returns_not_found() {
        let executor = UdfExecutor::new(SandboxConfig::default()).unwrap();
        executor
            .compile("ks", "func", &[], &minimal_component_bytes())
            .unwrap();
        executor.invalidate("ks", "func", &[]);

        let err = executor
            .call("ks", "func", vec![], &[], &CqlType::Int)
            .unwrap_err();
        assert!(
            matches!(err, UdfError::NotFound { .. }),
            "expected NotFound after invalidate, got: {err:?}"
        );
    }

    #[test]
    fn invalidate_nonexistent_is_noop() {
        // Invalidating a function that was never compiled should not panic.
        let executor = UdfExecutor::new(SandboxConfig::default()).unwrap();
        executor.invalidate("ks", "never_compiled", &[]);
        // No assertion needed — the test passes if it doesn't panic.
    }

    fn minimal_streaming_aggregate_component_bytes() -> Vec<u8> {
        let mut bytes = minimal_component_bytes();
        append_component_custom_section(
            &mut bytes,
            "ferrosa:streaming-aggregate:v1",
            b"contract=init/update/finalize;value=f64;state=bounded",
        );
        bytes
    }

    fn stddev_streaming_aggregate_component_bytes() -> Vec<u8> {
        let mut bytes = wat::parse_str(
            r#"
            (component
              (core module $m
                (global $count (mut f64) (f64.const 0))
                (global $mean (mut f64) (f64.const 0))
                (global $m2 (mut f64) (f64.const 0))

                (func $init (export "init")
                  (global.set $count (f64.const 0))
                  (global.set $mean (f64.const 0))
                  (global.set $m2 (f64.const 0)))

                (func $update (export "update") (param $value f64)
                  (local $count f64)
                  (local $delta f64)
                  (local $new_mean f64)
                  (local $delta2 f64)
                  (local.set $count (f64.add (global.get $count) (f64.const 1)))
                  (local.set $delta (f64.sub (local.get $value) (global.get $mean)))
                  (local.set $new_mean
                    (f64.add
                      (global.get $mean)
                      (f64.div (local.get $delta) (local.get $count))))
                  (local.set $delta2 (f64.sub (local.get $value) (local.get $new_mean)))
                  (global.set $m2
                    (f64.add
                      (global.get $m2)
                      (f64.mul (local.get $delta) (local.get $delta2))))
                  (global.set $mean (local.get $new_mean))
                  (global.set $count (local.get $count)))

                (func $finalize (export "finalize") (result f64)
                  (if (result f64) (f64.eq (global.get $count) (f64.const 0))
                    (then (f64.const nan))
                    (else (f64.sqrt (f64.div (global.get $m2) (global.get $count))))))
              )
              (core instance $i (instantiate $m))
              (func (export "init") (canon lift (core func $i "init")))
              (func (export "update") (param "value" f64) (canon lift (core func $i "update")))
              (func (export "finalize") (result f64) (canon lift (core func $i "finalize")))
            )
            "#,
        )
        .expect("component WAT must parse");
        append_component_custom_section(
            &mut bytes,
            "ferrosa:streaming-aggregate:v1",
            b"contract=init/update/finalize;value=f64;state=component-instance",
        );
        bytes
    }

    /// Streaming aggregate whose `update` grows linear memory by 16 MiB.
    fn memory_grower_component_bytes() -> Vec<u8> {
        let mut bytes = wat::parse_str(
            r#"
            (component
              (core module $m
                (memory 1)
                (func (export "init"))
                (func (export "update") (param f64)
                  (drop (memory.grow (i32.const 256))))
                (func (export "finalize") (result f64) (f64.const 0)))
              (core instance $i (instantiate $m))
              (func (export "init") (canon lift (core func $i "init")))
              (func (export "update") (param "value" f64) (canon lift (core func $i "update")))
              (func (export "finalize") (result f64) (canon lift (core func $i "finalize")))
            )
            "#,
        )
        .expect("component WAT must parse");
        append_component_custom_section(
            &mut bytes,
            "ferrosa:streaming-aggregate:v1",
            b"contract=init/update/finalize;value=f64;state=component-instance",
        );
        bytes
    }

    fn run_grower(max_memory_bytes: usize) -> Result<f64, UdfError> {
        let executor = UdfExecutor::new(SandboxConfig {
            max_memory_bytes,
            ..Default::default()
        })
        .unwrap();
        executor
            .compile_streaming_aggregate(
                "ks",
                "grow",
                &[CqlType::Double],
                &memory_grower_component_bytes(),
            )
            .unwrap();
        executor.call_streaming_aggregate("ks", "grow", &[CqlType::Double], [1.0])
    }

    #[test]
    fn memory_growth_past_limit_fails_with_typed_error() {
        let limit = 8 * 1024 * 1024;
        match run_grower(limit).unwrap_err() {
            UdfError::MemoryLimitExceeded {
                configured_bytes, ..
            } => assert_eq!(configured_bytes, limit),
            other => panic!("expected MemoryLimitExceeded, got {other:?}"),
        }
    }

    #[test]
    fn memory_limit_is_read_from_config_not_hardcoded() {
        // Same guest, two configured values: 8 MiB rejects it, 64 MiB allows it.
        assert!(matches!(
            run_grower(8 * 1024 * 1024),
            Err(UdfError::MemoryLimitExceeded { .. })
        ));
        run_grower(64 * 1024 * 1024).expect("guest fits under a 64 MiB limit");
        let msg = run_grower(4 * 1024 * 1024).unwrap_err().to_string();
        assert!(
            msg.contains("4194304") && msg.contains("max_memory_bytes"),
            "{msg}"
        );
    }

    #[test]
    fn memory_limit_edge_flips_on_failure_and_recovery() {
        let edge = MemoryLimitEdge::default();
        let fail = || {
            Err::<(), _>(UdfError::MemoryLimitExceeded {
                config_key: MEMORY_CONFIG_KEY,
                configured_bytes: 1,
                requested_bytes: 2,
                what: "linear memory",
            })
        };
        assert!(edge.record(fail()).is_err());
        assert!(edge.failing.load(Ordering::Relaxed));
        assert!(edge.record(fail()).is_err());
        assert!(edge.failing.load(Ordering::Relaxed));
        edge.record(Ok(())).unwrap();
        assert!(!edge.failing.load(Ordering::Relaxed));
    }

    #[test]
    fn executor_rejects_invalid_config() {
        let err = UdfExecutor::new(SandboxConfig {
            max_memory_bytes: 0,
            ..Default::default()
        })
        .err()
        .expect("zero limit must be rejected");
        assert!(matches!(err, UdfError::InvalidConfig(_)));
    }

    fn append_component_custom_section(bytes: &mut Vec<u8>, name: &str, payload: &[u8]) {
        let mut section = Vec::new();
        push_uleb128(&mut section, name.len() as u32);
        section.extend_from_slice(name.as_bytes());
        section.extend_from_slice(payload);

        bytes.push(0); // custom section id
        push_uleb128(bytes, section.len() as u32);
        bytes.extend_from_slice(&section);
    }

    fn push_uleb128(out: &mut Vec<u8>, mut value: u32) {
        loop {
            let mut byte = (value & 0x7f) as u8;
            value >>= 7;
            if value != 0 {
                byte |= 0x80;
            }
            out.push(byte);
            if value == 0 {
                break;
            }
        }
    }

    /// Generate a minimal valid WASM component binary.
    /// This is the smallest valid component that wasmtime will accept.
    fn minimal_component_bytes() -> Vec<u8> {
        // Component header: magic + version + layer
        // \0asm = magic, 0d 00 = version 13, 01 00 = layer (component)
        vec![
            0x00, 0x61, 0x73, 0x6d, // \0asm
            0x0d, 0x00, // version 13
            0x01, 0x00, // layer = component
        ]
    }
}

mod job;

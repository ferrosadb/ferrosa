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

//! A bounded, byte-oriented job invocation. No ambient Wasmtime imports.
use super::{GuestState, UdfError, UdfExecutor};
use wasmtime::{Caller, Linker, Module, Store};
const BATCH_LIMIT: usize = 16 * 1024;
struct Invocation {
    limits: GuestState,
    connector: Option<Vec<u8>>,
}
fn failed(_: impl std::fmt::Display) -> UdfError {
    UdfError::ExecutionFailed("job guest failed or exceeded a resource limit".into())
}

impl UdfExecutor {
    /// Invoke one core Wasm module in a fresh store. The host may grant a single
    /// read of preauthorized connector data. No guest-selected endpoint or WASI.
    pub fn job_batch(
        &self,
        wasm: &[u8],
        input: &[u8],
        connector: Option<Vec<u8>>,
    ) -> Result<Vec<u8>, UdfError> {
        if input.len() > BATCH_LIMIT || connector.as_ref().is_some_and(|v| v.len() > BATCH_LIMIT) {
            return Err(UdfError::ResourceExhausted("job input too large".into()));
        }
        let max = self.config.max_wasm_size.min(BATCH_LIMIT);
        if wasm.len() > max {
            return Err(UdfError::BinaryTooLarge {
                size: wasm.len(),
                max,
            });
        }
        let module = Module::from_binary(&self.engine, wasm).map_err(failed)?;
        let mut linker = Linker::<Invocation>::new(&self.engine);
        linker
            .func_wrap(
                "ferrosa",
                "connector_read",
                |mut caller: Caller<'_, Invocation>,
                 offset: u32,
                 capacity: u32|
                 -> wasmtime::Result<u32> {
                    let memory = caller
                        .get_export("memory")
                        .and_then(|e| e.into_memory())
                        .ok_or_else(|| wasmtime::Error::msg("missing memory"))?;
                    let data = caller
                        .data_mut()
                        .connector
                        .take()
                        .ok_or_else(|| wasmtime::Error::msg("read not granted"))?;
                    if data.len() > capacity as usize {
                        return Err(wasmtime::Error::msg("short buffer"));
                    }
                    memory.write(&mut caller, offset as usize, &data)?;
                    Ok(data.len() as u32)
                },
            )
            .map_err(failed)?;
        // Per-attempt state prevents cross-role or cross-run memory reuse.
        let mut store = Store::new(
            &self.engine,
            Invocation {
                limits: GuestState::new(&self.config),
                connector,
            },
        );
        store.limiter(|state| &mut state.limits);
        store.set_fuel(self.config.max_fuel).map_err(failed)?;
        store.set_epoch_deadline(2);
        let instance = linker.instantiate(&mut store, &module).map_err(failed)?;
        let memory = instance
            .get_memory(&mut store, "memory")
            .ok_or_else(|| failed("missing memory"))?;
        let alloc = instance
            .get_typed_func::<u32, u32>(&mut store, "alloc")
            .map_err(failed)?;
        let run = instance
            .get_typed_func::<(u32, u32), (u32, u32)>(&mut store, "run")
            .map_err(failed)?;
        let size = input.len() as u32;
        let start = alloc.call(&mut store, size).map_err(failed)?;
        memory
            .write(&mut store, start as usize, input)
            .map_err(failed)?;
        let (out, len) = run.call(&mut store, (start, size)).map_err(failed)?;
        if len as usize > BATCH_LIMIT {
            return Err(UdfError::ResourceExhausted("job output too large".into()));
        }
        // The output must outlive the guest store. Copy only the checked range.
        let mut result = vec![0; len as usize];
        memory
            .read(&store, out as usize, &mut result)
            .map_err(failed)?;
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::super::*;
    fn guest(code: &str) -> Vec<u8> {
        wat::parse_str(format!(
            r#"(module
        (import "ferrosa" "connector_read" (func $read (param i32 i32) (result i32)))
        (memory (export "memory") 1)
        (func (export "alloc") (param i32) (result i32) i32.const 32)
        (func (export "run") (param i32 i32) (result i32 i32) {code}))"#
        ))
        .unwrap()
    }

    #[test]
    fn job_batch_is_sandboxed() {
        let exec = UdfExecutor::new(SandboxConfig::default()).unwrap();
        let echo = guest("local.get 0 local.get 1");
        assert_eq!(exec.job_batch(&echo, b"[1]", None).unwrap(), b"[1]");
        let read = guest("i32.const 0 i32.const 0 i32.const 50 call $read");
        assert!(exec.job_batch(&read, b"[]", None).is_err());
        assert_eq!(
            exec.job_batch(&read, b"[]", Some(b"grant".to_vec()))
                .unwrap(),
            b"grant"
        );
        for code in [
            "i32.const -1 i32.const 5",
            "i32.const 0 i32.const -1",
            "loop br 0 end unreachable",
        ] {
            assert!(exec.job_batch(&guest(code), b"[]", None).is_err());
        }
        let forbidden =
            wat::parse_str(r#"(module (import "wasi_snapshot_preview1" "fd_write" (func)))"#)
                .unwrap();
        assert!(exec.job_batch(&forbidden, b"[]", None).is_err());
    }
}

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

//! Test-only readback checkpoint, scoped to a temporary directory.
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};

type Hook = dyn Fn() -> ferrosa_common::Result<()> + Send + Sync;
type Registration = (PathBuf, Arc<Hook>);
fn hooks() -> &'static Mutex<Vec<Registration>> {
    static HOOKS: OnceLock<Mutex<Vec<Registration>>> = OnceLock::new();
    HOOKS.get_or_init(|| Mutex::new(Vec::new()))
}
pub(crate) struct Guard(PathBuf);
pub(crate) fn install(root: PathBuf, hook: Arc<Hook>) -> Guard {
    let mut registrations = hooks().lock().unwrap();
    assert!(registrations
        .iter()
        .all(|(path, _)| !root.starts_with(path) && !path.starts_with(&root)));
    registrations.push((root.clone(), hook));
    Guard(root)
}
pub(crate) fn for_path(path: &Path) -> Option<Arc<Hook>> {
    hooks()
        .lock()
        .unwrap()
        .iter()
        .find(|(root, _)| path.starts_with(root))
        .map(|(_, hook)| Arc::clone(hook))
}

fn forced_roots() -> &'static Mutex<Vec<PathBuf>> {
    static ROOTS: OnceLock<Mutex<Vec<PathBuf>>> = OnceLock::new();
    ROOTS.get_or_init(|| Mutex::new(Vec::new()))
}
/// Keeps flush targets under one directory on read-back publication.
pub(crate) struct ForcedReadback(PathBuf);
/// Make every flush target under `root` read staged SSTables back before
/// promoting them, for a test of the read-back gate that builds its targets
/// through the engine or the compaction executor. Scoped to the directory so
/// tests running beside it keep the default.
pub(crate) fn force_readback(root: PathBuf) -> ForcedReadback {
    forced_roots().lock().unwrap().push(root.clone());
    ForcedReadback(root)
}
pub(crate) fn readback_forced(base_dir: &Path) -> bool {
    forced_roots()
        .lock()
        .unwrap()
        .iter()
        .any(|root| base_dir.starts_with(root))
}
impl Drop for ForcedReadback {
    fn drop(&mut self) {
        let mut roots = forced_roots().lock().unwrap();
        if let Some(at) = roots.iter().position(|root| root == &self.0) {
            roots.remove(at);
        }
    }
}
impl Drop for Guard {
    fn drop(&mut self) {
        hooks().lock().unwrap().retain(|(root, _)| root != &self.0);
    }
}

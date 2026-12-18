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

//! Same-generation cold source for a resident-first compaction cursor.
use super::*;
impl FileReadAt {
    pub(crate) fn compaction_cold_source(&self, window: usize) -> Result<Self> {
        #[cfg(not(unix))]
        let _ = window;
        match &self.inner {
            #[cfg(unix)]
            FileReadAtInner::CachedFd { path, .. } => Self::open_scan(path, window),
            _ => Err(ferrosa_common::Error::InvalidData(
                "compaction cold source requires an immutable file-backed data reader".into(),
            )),
        }
    }
    pub(crate) fn is_compaction_scan(&self) -> bool {
        #[cfg(unix)]
        if matches!(&self.inner, FileReadAtInner::Scan(_)) {
            return true;
        }
        false
    }
}

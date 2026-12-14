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

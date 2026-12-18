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

//! Exact-size native mappings with a 2 MiB-aligned usable start.
//! Unix reserves address space, trims padding, then owns only the charged range.
//! Linux huge-page advice is opportunistic; alignment is not proof of backing.
use std::io;

pub(super) const SLAB_ALIGNMENT: usize = 2 * 1024 * 1024;

#[cfg(all(unix, not(miri)))]
pub(super) struct Mapping {
    base: *mut u8,
    bytes: usize,
}
#[cfg(all(unix, not(miri)))]
impl Mapping {
    pub(super) fn new(bytes: usize) -> io::Result<Self> {
        let page = super::arena::native_page_size()?;
        if bytes == 0 || !bytes.is_multiple_of(page) || !SLAB_ALIGNMENT.is_multiple_of(page) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "mapping length and slab alignment must contain complete native pages",
            ));
        }
        let reserved = bytes
            .checked_add(SLAB_ALIGNMENT)
            .ok_or_else(|| io::Error::other("aligned mapping length overflow"))?;
        // SAFETY: anonymous private mapping owns initialized pages, has no fd,
        // and creates no Rust references. Mapping's Drop releases its owned range.
        let raw = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                reserved,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANON,
                -1,
                0,
            )
        };
        if raw == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }
        let mut map = Self {
            base: raw.cast(),
            bytes: reserved,
        };
        let padding = (map.base as usize).wrapping_neg() & (SLAB_ALIGNMENT - 1);
        if padding > 0 {
            // SAFETY: the native-page-aligned prefix belongs to map alone; its
            // descriptor advances only after successful unmapping. Error paths
            // leave Drop owning the entire remaining range, avoiding leaks.
            if unsafe { libc::munmap(map.base.cast(), padding) } != 0 {
                return Err(io::Error::last_os_error());
            }
            map.base = map.base.wrapping_add(padding);
            map.bytes -= padding;
        }
        let tail = map.bytes - bytes;
        if tail > 0 {
            // SAFETY: bytes and the retained base are native-page aligned. The
            // suffix is disjoint from the retained range and owned by map alone.
            if unsafe { libc::munmap(map.base.wrapping_add(bytes).cast(), tail) } != 0 {
                return Err(io::Error::last_os_error());
            }
            map.bytes = bytes;
        }
        #[cfg(target_os = "linux")]
        if bytes >= SLAB_ALIGNMENT {
            // SAFETY: advice changes backing policy of map's owned range,
            // without changing initialized content or Rust ownership.
            if unsafe { libc::madvise(map.base.cast(), bytes, libc::MADV_HUGEPAGE) } != 0 {
                tracing::debug!(error = %io::Error::last_os_error(), "huge-page advice unavailable");
            }
        }
        Ok(map)
    }
    pub(super) fn as_mut_ptr(&mut self) -> *mut u8 {
        self.base
    }
}
#[cfg(all(unix, not(miri)))]
impl Drop for Mapping {
    fn drop(&mut self) {
        // SAFETY: map uniquely owns this exact remaining range; arenas retain
        // the mapping until the final write/read lease releases its Arc.
        unsafe {
            libc::munmap(self.base.cast(), self.bytes);
        }
    }
}

// Miri cannot execute mmap. Use initialized storage and a provenance-preserving
// interior pointer to exercise the same arena lease/reuse invariants.
#[cfg(miri)]
pub(super) struct Mapping {
    bytes: Vec<u8>,
    offset: usize,
}
#[cfg(miri)]
impl Mapping {
    pub(super) fn new(bytes: usize) -> io::Result<Self> {
        let mut storage = vec![0; bytes + SLAB_ALIGNMENT];
        let offset = storage.as_mut_ptr().align_offset(SLAB_ALIGNMENT);
        Ok(Self {
            bytes: storage,
            offset,
        })
    }
    pub(super) fn as_mut_ptr(&mut self) -> *mut u8 {
        self.bytes.as_mut_ptr().wrapping_add(self.offset)
    }
}

#[cfg(all(not(unix), not(miri)))]
pub(super) struct Mapping;
#[cfg(all(not(unix), not(miri)))]
impl Mapping {
    pub(super) fn new(_bytes: usize) -> io::Result<Self> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "aligned native arenas require Unix",
        ))
    }
    pub(super) fn as_mut_ptr(&mut self) -> *mut u8 {
        std::ptr::null_mut()
    }
}

#[cfg(all(test, unix, not(miri)))]
mod tests {
    use super::*;
    #[test]
    fn aligned_mapping_rejects_partial_pages_and_length_overflow() {
        assert!(Mapping::new(0).is_err());
        assert!(Mapping::new(1).is_err());
        assert!(Mapping::new(usize::MAX).is_err());
        assert!(Mapping::new(usize::MAX & !(SLAB_ALIGNMENT - 1)).is_err());
    }
}

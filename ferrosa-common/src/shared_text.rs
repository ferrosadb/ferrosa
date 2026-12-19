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

//! Immutable UTF-8 text that can retain shared storage bytes without copying.
use std::borrow::Borrow;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::ops::Deref;

use bytes::Bytes;
use bytestring::ByteString;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::cell_bytes::CellBytes;

/// Validated text plus retained backing capacity for ownership accounting.
/// Equality, ordering, hashing and serde depend only on the text bytes.
#[derive(Clone, Default)]
pub struct SharedText {
    value: ByteString,
    retained_capacity: usize,
}

impl SharedText {
    /// Borrow a validated UTF-8 field from an immutable protocol frame.
    /// Charge the backing frame when accounting for the retained slice.
    pub fn from_frame(field: Bytes, capacity: usize) -> Result<Self, std::str::Utf8Error> {
        let retained_capacity = capacity.max(field.len());
        ByteString::try_from(field).map(|value| Self {
            value,
            retained_capacity,
        })
    }

    /// Validate once and retain the original immutable owner, including siblings.
    pub fn from_cell(bytes: CellBytes) -> Result<Self, std::str::Utf8Error> {
        let retained_capacity = bytes.retained_capacity();
        // Do not build chains of CellBytes -> Bytes owner -> CellBytes.
        if let Some(value) = bytes.shared_text() {
            return Ok(Self {
                value,
                retained_capacity,
            });
        }
        ByteString::try_from(Bytes::from_owner(bytes)).map(|value| Self {
            value,
            retained_capacity,
        })
    }
    /// Share exact-size owners. Compact partial fields so that one small
    /// persisted cell cannot retain an entire protocol frame.
    pub fn to_cell(&self) -> CellBytes {
        if self.is_empty() {
            CellBytes::default()
        } else if self.retained_capacity == self.len() {
            CellBytes::exact_text(self.value.clone())
        } else {
            // Detach the frame once and preserve validation for all SQL images.
            CellBytes::exact_text(ByteString::from(self.as_str().to_owned()))
        }
    }

    pub fn as_str(&self) -> &str {
        self.value.as_ref()
    }
    pub fn as_bytes(&self) -> &[u8] {
        self.as_str().as_bytes()
    }
    pub fn retained_capacity(&self) -> usize {
        self.retained_capacity
    }
}
impl Deref for SharedText {
    type Target = str;
    fn deref(&self) -> &str {
        self.as_str()
    }
}
impl AsRef<str> for SharedText {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}
impl Borrow<str> for SharedText {
    fn borrow(&self) -> &str {
        self.as_str()
    }
}
impl<T: AsRef<str> + ?Sized> PartialEq<T> for SharedText {
    fn eq(&self, other: &T) -> bool {
        self.as_str() == other.as_ref()
    }
}
impl Eq for SharedText {}
impl PartialOrd for SharedText {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for SharedText {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.as_str().cmp(other.as_str())
    }
}
impl Hash for SharedText {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.as_str().hash(state);
    }
}
impl PartialEq<SharedText> for String {
    fn eq(&self, other: &SharedText) -> bool {
        self.as_str() == other.as_str()
    }
}
impl From<String> for SharedText {
    fn from(value: String) -> Self {
        let retained_capacity = value.capacity();
        Self {
            value: value.into(),
            retained_capacity,
        }
    }
}
impl From<&str> for SharedText {
    fn from(value: &str) -> Self {
        value.to_owned().into()
    }
}
impl From<SharedText> for String {
    fn from(value: SharedText) -> Self {
        value.value.into()
    }
}
impl fmt::Display for SharedText {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self.as_str(), f)
    }
}
impl fmt::Debug for SharedText {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self.as_str(), f)
    }
}
impl Serialize for SharedText {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.as_str().serialize(serializer)
    }
}
impl<'de> Deserialize<'de> for SharedText {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        String::deserialize(deserializer).map(Self::from)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::CqlValue;
    use std::hash::{Hash, Hasher};

    #[test]
    fn storage_compacts_small_slices_of_large_frames() {
        let frame = Bytes::from(vec![b'x'; 65536]);
        let text = SharedText::from_frame(frame.slice(..8), frame.len()).unwrap();
        let cell = text.to_cell();
        assert_eq!(cell.as_slice(), text.as_bytes());
        assert_eq!(cell.retained_capacity(), 8);
        assert_ne!(cell.as_ptr(), frame.as_ptr());
        assert!(
            cell.shared_text().is_some(),
            "compacted text needs a reusable UTF-8 owner"
        );
    }

    #[test]
    fn shared_text_retains_cell_and_clone_allocations() {
        let bytes = CellBytes::from("héllo".repeat(1000).into_bytes());
        let original = bytes.as_ref().as_ptr();
        let sibling = bytes.clone();
        let text = SharedText::from_cell(bytes).unwrap();
        let clone = text.clone();
        assert_eq!(text.as_bytes().as_ptr(), original);
        assert_eq!(clone.as_bytes().as_ptr(), original);
        assert_eq!(text.as_str(), "héllo".repeat(1000));
        drop(text);
        assert_eq!(clone.as_bytes(), sibling.as_ref());
    }

    #[test]
    fn shared_text_validates_utf8_and_keeps_string_hash_semantics() {
        assert!(SharedText::from_cell(CellBytes::from(vec![0xff])).is_err());
        let text: SharedText = "abc".into();
        let mut shared_hash = std::collections::hash_map::DefaultHasher::new();
        let mut string_hash = std::collections::hash_map::DefaultHasher::new();
        text.hash(&mut shared_hash);
        String::from("abc").hash(&mut string_hash);
        assert_eq!(shared_hash.finish(), string_hash.finish());
        let greater = SharedText::from("abd");
        assert!(text < greater);
        assert_eq!(text, "abc");
    }

    #[test]
    fn retained_capacity_never_changes_value_or_borrowed_lookup_semantics() {
        let small = SharedText::from("abc");
        let mut reserved = String::with_capacity(4096);
        reserved.push_str("abc");
        let large = SharedText::from(reserved);
        assert_ne!(small.retained_capacity(), large.retained_capacity());
        assert_eq!(small, large);
        assert_eq!(small.cmp(&large), std::cmp::Ordering::Equal);
        let hash = |value: &SharedText| {
            let mut state = std::collections::hash_map::DefaultHasher::new();
            value.hash(&mut state);
            state.finish()
        };
        assert_eq!(hash(&small), hash(&large));
        assert_eq!(
            serde_json::to_string(&small).unwrap(),
            serde_json::to_string(&large).unwrap()
        );
        let values = std::collections::HashMap::from([(large, 42)]);
        assert_eq!(values.get("abc"), Some(&42));
    }

    #[test]
    fn immutable_cql_values_preserve_legacy_json() {
        for json in [
            r#"{"Text":"hé\n\""}"#,
            r#"{"Ascii":"abc"}"#,
            r#"{"Blob":[0,128,255]}"#,
        ] {
            let value: CqlValue = serde_json::from_str(json).unwrap();
            assert_eq!(serde_json::to_string(&value).unwrap(), json);
        }
    }
}

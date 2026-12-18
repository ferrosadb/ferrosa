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

//! Fuzz `parse_text` (T-103, FM-01, JB-D5): no panic on any bytes, and an
//! accepted input parses to identical bytes every time.
#![no_main]

use ferrosa_jsonb::{parse_text, Limits, LimitsConfig};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let limits = Limits::from_config(&LimitsConfig::default(), 64 * 1024 * 1024)
        .expect("default limits are valid");
    if let Ok(first) = parse_text(data, &limits) {
        let second = parse_text(data, &limits).expect("accepted input must re-parse");
        assert_eq!(first.bytes, second.bytes);
    }
});

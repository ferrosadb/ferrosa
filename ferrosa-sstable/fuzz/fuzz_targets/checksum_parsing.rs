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

#![no_main]

use ferrosa_sstable::checksum::{parse_digest, ChunkCrcTable};
use libfuzzer_sys::fuzz_target;

const MAX_INPUT_BYTES: usize = 128 * 1024;

fuzz_target!(|input: &[u8]| {
    // Input layout is a little-endian u32 CRC.db length, CRC.db bytes, then
    // Digest.crc32 bytes. Both parsers consume only the bounded slices.
    if input.len() > MAX_INPUT_BYTES || input.len() < 4 {
        return;
    }
    let crc_len = u32::from_le_bytes([input[0], input[1], input[2], input[3]]) as usize;
    let Some(digest_start) = crc_len.checked_add(4) else {
        return;
    };
    if digest_start > input.len() {
        return;
    }
    let _ = ChunkCrcTable::parse(&input[4..digest_start]);
    let _ = parse_digest(&input[digest_start..]);
});

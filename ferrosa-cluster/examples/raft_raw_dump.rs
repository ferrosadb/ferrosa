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

fn main() {
    let db = sled::open("/tmp/raft-forensics").unwrap();
    let log = db.open_tree("log").unwrap();
    for i in [6064u64, 6072u64] {
        let v = log.get(i.to_be_bytes()).unwrap().unwrap();
        std::fs::write(format!("/tmp/entry-{i}.bin"), v.as_ref()).unwrap();
        let hex: String = v.iter().take(220).map(|b| format!("{b:02x} ")).collect();
        let ascii: String = v
            .iter()
            .take(220)
            .map(|&b| {
                if (32..127).contains(&b) {
                    b as char
                } else {
                    '.'
                }
            })
            .collect();
        println!("== {i} len={} ==\n{hex}\n{ascii}\n", v.len());
    }
}

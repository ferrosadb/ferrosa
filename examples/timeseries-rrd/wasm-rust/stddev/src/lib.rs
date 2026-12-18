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

#![no_std]

use core::panic::PanicInfo;

#[used]
#[link_section = "ferrosa:streaming-aggregate:v1"]
static FERROSA_STREAMING_AGGREGATE_ABI: [u8; 57] =
    *b"ferrosa streaming aggregate abi: init/update/finalize f64";

static mut COUNT: f64 = 0.0;
static mut MEAN: f64 = 0.0;
static mut M2: f64 = 0.0;

#[no_mangle]
pub extern "C" fn init() {
    unsafe {
        COUNT = 0.0;
        MEAN = 0.0;
        M2 = 0.0;
    }
}

#[no_mangle]
pub extern "C" fn update(value: f64) {
    unsafe {
        COUNT += 1.0;
        let delta = value - MEAN;
        MEAN += delta / COUNT;
        let delta2 = value - MEAN;
        M2 += delta * delta2;
    }
}

#[no_mangle]
pub extern "C" fn finalize() -> f64 {
    unsafe {
        if COUNT <= 0.0 {
            0.0
        } else {
            sqrt(M2 / COUNT)
        }
    }
}

fn sqrt(value: f64) -> f64 {
    if value <= 0.0 {
        return 0.0;
    }

    let mut estimate = if value >= 1.0 { value } else { 1.0 };
    for _ in 0..16 {
        estimate = 0.5 * (estimate + value / estimate);
    }
    estimate
}

#[panic_handler]
fn panic(_info: &PanicInfo) -> ! {
    loop {}
}

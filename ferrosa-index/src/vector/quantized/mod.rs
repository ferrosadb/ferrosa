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

//! Quantized vector index formats, codecs, builders, and readers.
//!
//! Module: Quantized vector index support for page-addressable `.qvec` artifacts, scalar codecs, deterministic IVFFlat artifact generation, and staged local reader smoke coverage.
//! Correctness: Correct when malformed containers fail loudly, deterministic builders emit stable manifests/pages, staged readers enforce page budgets, readers range-read pages without materializing whole artifacts, and codecs round-trip within declared error bounds.
//! Last revised: 2026-05-29
//! Last changed: Integrated container, codec, quantized IVFFlat builder, and staged IVFFlat reader modules for HVQ `.qvec` artifacts.

pub mod codec;
pub mod container;
pub mod ivf;
pub mod ivf_staged;

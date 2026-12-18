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

// Scaffold phase: types are defined before their consumers exist.
#![allow(dead_code)]

pub mod alert;
pub mod archive;
pub mod chaos;
pub mod checker;
pub mod cluster;
pub mod config;
pub mod cql_session;
pub mod docker_provision;
pub mod driver;
pub mod endurance;
/// W8.9 — sim-equivalent endurance run (used when Fly.io is
/// unavailable; ADR-016 layered verification stack).
pub mod endurance_sim;
pub mod firecracker;
pub mod flyio;
pub mod history;
pub mod orchestrator;
pub mod report;
pub mod ssh;
pub mod test_env;
pub mod workload;

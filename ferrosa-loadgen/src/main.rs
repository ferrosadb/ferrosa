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

//! `ferrosa-loadgen` — load test runner for Ferrosa.
//!
//! Two modes:
//!
//!   # In-process mode (storage engine directly, no network):
//!   ferrosa-loadgen --profile balanced --duration 300 --tui
//!
//!   # Cluster mode (CQL client against a running cluster):
//!   ferrosa-loadgen --node 127.0.0.1:9042 --profile balanced --duration 300 --tui

use std::path::PathBuf;
use std::time::Duration;

use clap::Parser;

use ferrosa_loadgen::cluster::run_cluster_load_test;
use ferrosa_loadgen::orchestrator::{run_load_test, run_load_test_with_tui};
use ferrosa_loadgen::profile::LoadProfile;
use ferrosa_storage::upload::ObjectStoreConfig;
use ferrosa_storage::{
    CommitLogConfig, CompactionConfig, StorageEngine, StorageEngineConfig, SyncStrategyConfig,
};

/// Ferrosa load test generator.
///
/// Without --node: runs an in-process storage engine (no network).
/// With --node: connects to a running cluster via CQL.
#[derive(Debug, Parser)]
#[command(name = "ferrosa-loadgen", version)]
struct Args {
    /// Load profile: read_heavy, balanced, write_heavy, delete_update_heavy, compaction_stress
    #[arg(short, long, default_value = "balanced")]
    profile: String,

    /// Test duration in seconds (overrides profile default).
    #[arg(short, long)]
    duration: Option<u64>,

    /// Connect to a running Ferrosa cluster via CQL.
    /// Comma-separated list of node addresses (e.g., 127.0.0.1:9042,127.0.0.1:9043,127.0.0.1:9044).
    /// Workers are distributed round-robin across all nodes.
    #[arg(long)]
    node: Option<String>,

    /// Data directory for in-process mode.
    #[arg(long, default_value = "/tmp/ferrosa-loadgen")]
    data_dir: PathBuf,

    /// S3-compatible endpoint (in-process mode only).
    #[arg(long)]
    s3_endpoint: Option<String>,

    /// S3 bucket name.
    #[arg(long, default_value = "ferrosa-compaction-test")]
    s3_bucket: String,

    /// S3 access key.
    #[arg(long, default_value = "rustfsadmin")]
    s3_access_key: String,

    /// S3 secret key.
    #[arg(long, default_value = "rustfsadmin")]
    s3_secret_key: String,

    /// Local cache max bytes (overrides profile).
    #[arg(long)]
    cache_max_bytes: Option<u64>,

    /// Show a live TUI dashboard during the test.
    #[arg(long)]
    tui: bool,

    /// Remove the data directory after the test completes (in-process mode only).
    #[arg(long)]
    cleanup: bool,

    /// List available profiles and exit.
    #[arg(long)]
    list_profiles: bool,

    /// Run the compaction soak instead of a load test: generate deterministic
    /// corpora, compact them for real, and diff each against the oracle.
    #[arg(long)]
    compaction_soak: bool,

    /// Starting seed for the compaction soak (corpora are reproducible per seed).
    #[arg(long, default_value_t = 1)]
    soak_seed: u64,

    /// Number of compaction-soak iterations to run.
    #[arg(long, default_value_t = 1000)]
    soak_iterations: usize,

    /// Run a full-table `ALLOW FILTERING` scan storm against the cluster
    /// (requires --node). Reproduces the viz consolidation workload that starved
    /// the raft leader (t_88223ad0 / T0.6). Uses --duration and the scan flags
    /// below; ignores the load profile.
    #[arg(long)]
    scan_storm: bool,

    /// Concurrent scan workers for --scan-storm.
    #[arg(long, default_value_t = 32)]
    scan_concurrency: usize,

    /// Override the profile's writer count (client write concurrency). Used to
    /// sweep concurrency and find the real cluster write ceiling.
    #[arg(long)]
    writers: Option<usize>,

    /// Override the profile's reader count (client read concurrency).
    #[arg(long)]
    readers: Option<usize>,
}

fn main() {
    let args = Args::parse();

    if args.list_profiles {
        println!("Available profiles:");
        println!("  read_heavy           90% read / 10% write");
        println!("  balanced             50/50 read/write with 30% updates, 10% deletes");
        println!("  write_heavy          10% read / 90% write with 30% updates, 10% deletes");
        println!(
            "  delete_update_heavy  10% read / 70% update / 20% delete — max tombstone pressure"
        );
        println!("  compaction_stress    Long-running compaction stress with W=2");
        return;
    }

    if args.compaction_soak {
        let work_dir = args.data_dir.join("compaction-soak");
        std::fs::create_dir_all(&work_dir).expect("create soak work dir");
        println!(
            "Compaction soak: {} iterations from seed {}",
            args.soak_iterations, args.soak_seed
        );
        let result = ferrosa_storage::compaction::validator::soak::run(
            &work_dir,
            args.soak_seed,
            args.soak_iterations,
        );
        let _ = std::fs::remove_dir_all(&work_dir);
        match result {
            Ok(report) => {
                println!(
                    "Soak PASSED: {} iterations, {} logical cells checked",
                    report.iterations, report.cells_checked
                );
            }
            Err(err) => {
                eprintln!("Soak FAILED: {err}");
                std::process::exit(1);
            }
        }
        return;
    }

    // ── Scan-storm mode (cluster only) ────────────────────────────────
    if args.scan_storm {
        let Some(ref node_str) = args.node else {
            eprintln!("--scan-storm requires --node <addr,...> (it drives a cluster over CQL)");
            std::process::exit(1);
        };
        let nodes = ferrosa_loadgen::cluster::parse_nodes(node_str);
        if nodes.is_empty() {
            eprintln!("No valid node addresses in '{node_str}'");
            std::process::exit(1);
        }
        let duration = Duration::from_secs(args.duration.unwrap_or(120));
        let cfg = ferrosa_loadgen::scan_storm::ScanStormConfig::for_seed_table(
            args.scan_concurrency,
            duration,
        );
        let stats = ferrosa_loadgen::scan_storm::run_scan_storm_blocking(&nodes, &cfg);
        println!("{stats}");
        // Fail loud: a storm where no worker ever ran a scan proved nothing.
        if stats.scans_completed == 0 {
            eprintln!("scan-storm completed 0 scans — cluster unreachable or wrong schema");
            std::process::exit(2);
        }
        return;
    }

    let mut profile = match args.profile.as_str() {
        "read_heavy" => LoadProfile::read_heavy(),
        "balanced" => LoadProfile::balanced(),
        "write_heavy" => LoadProfile::write_heavy(),
        "delete_update_heavy" => LoadProfile::delete_update_heavy(),
        "compaction_stress" => LoadProfile::compaction_stress(),
        other => {
            eprintln!("Unknown profile: {other}. Use --list-profiles to see options.");
            std::process::exit(1);
        }
    };

    if let Some(dur) = args.duration {
        profile.duration = Duration::from_secs(dur);
    }
    if let Some(cache) = args.cache_max_bytes {
        profile.local_cache_max_bytes = cache;
    }
    if let Some(w) = args.writers {
        profile.num_writers = w;
    }
    if let Some(r) = args.readers {
        profile.num_readers = r;
    }

    // ── Cluster mode ──────────────────────────────────────────────────
    if let Some(ref node_str) = args.node {
        let nodes = ferrosa_loadgen::cluster::parse_nodes(node_str);
        if nodes.is_empty() {
            eprintln!("No valid node addresses in '{node_str}'");
            std::process::exit(1);
        }

        if !args.tui {
            println!("Starting cluster load test: {}", profile.name);
            println!("  Nodes: {nodes:?}");
            println!(
                "  Duration: {}s, Writers: {}, Readers: {}",
                profile.duration.as_secs(),
                profile.num_writers,
                profile.num_readers,
            );
            println!();
        }

        let stats = run_cluster_load_test(&nodes, &profile, args.tui);
        println!("{stats}");

        if stats.abort_reason.is_some() {
            std::process::exit(2);
        }
        return;
    }

    // ── In-process mode ───────────────────────────────────────────────
    std::fs::create_dir_all(&args.data_dir).expect("create data dir");

    let object_store = args.s3_endpoint.map(|endpoint| ObjectStoreConfig {
        local_path: None,
        endpoint,
        bucket: args.s3_bucket,
        region: "us-east-1".into(),
        access_key_id: Some(args.s3_access_key),
        secret_access_key: Some(args.s3_secret_key),
        skip_signature: false,
        allow_http: true,
        prefix: format!("loadgen-{}", uuid::Uuid::new_v4()),
        upload_queue_depth: 16,
        upload_workers: 8,
        compaction_upload_workers: 4,
        compaction_upload_queue_depth: 16,
        delete_workers: 2,
        max_requests_per_second: None,
        max_concurrent_requests: None,
        request_timeout: std::time::Duration::from_secs(
            ferrosa_storage::upload::config::DEFAULT_S3_REQUEST_TIMEOUT_SECS,
        ),
        body_idle_timeout: std::time::Duration::from_secs(
            ferrosa_storage::upload::config::DEFAULT_S3_BODY_IDLE_TIMEOUT_SECS,
        ),
    });

    let config = StorageEngineConfig {
        commit_log: CommitLogConfig {
            segment_size: 32 * 1024 * 1024,
            max_segment_age: Duration::from_secs(300),
            sync_strategy: SyncStrategyConfig::Periodic {
                sync_interval: Duration::from_millis(10),
            },
            log_dir: args.data_dir.join("commitlog"),
            checkpoint_dir: args.data_dir.join("commitlog"),
            archive: None,
            batch: Default::default(),
        },
        compaction: CompactionConfig::from_env(args.data_dir.join("compaction")),
        object_store,
        local_cache_max_bytes: profile.local_cache_max_bytes,
        local_disk_free_reserve_bytes: 0,
        flush_threshold_bytes: profile.flush_threshold_bytes,
        memtable_backpressure_bytes: u64::MAX,
        flush_max_age_secs: 30,
        data_dir: args.data_dir.clone(),
        index_backend: ferrosa_storage::index::IndexBackendConfig::Local,
        auth_enabled: false,
        auth_warn: false,
        max_pending_replay_mutations_without_schema: 1024,
        memtable_num_shards: 64,
        cache_hot_window_secs: 900,
        write_verify: false,
    };

    if !args.tui {
        println!("Starting in-process load test: {}", profile.name);
        println!(
            "  Duration: {}s, Keys: {}, Writers: {}, Readers: {}",
            profile.duration.as_secs(),
            profile.key_space_size,
            profile.num_writers,
            profile.num_readers,
        );
        if config.object_store.is_some() {
            println!("  S3: enabled");
        } else {
            println!("  S3: disabled (local only)");
        }
        println!();
    }

    let engine = StorageEngine::new(config, None).expect("create storage engine");
    let stats = if args.tui {
        run_load_test_with_tui(&profile, &engine)
    } else {
        run_load_test(&profile, &engine)
    };

    println!("{stats}");

    engine.shutdown().expect("shutdown engine");

    if args.cleanup {
        if let Err(e) = std::fs::remove_dir_all(&args.data_dir) {
            eprintln!("cleanup failed: {e}");
        } else {
            println!("Cleaned up {}", args.data_dir.display());
        }
    }

    if stats.missing_keys > 0 || stats.data_mismatches > 0 {
        std::process::exit(1);
    }
    if stats.abort_reason.is_some() {
        std::process::exit(2);
    }
}

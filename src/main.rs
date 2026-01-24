use anyhow::{Context, Result};
use clap::Parser;
use futures::{stream, StreamExt, TryStreamExt};
use indicatif::{ProgressBar, ProgressStyle};
use reqwest::{header, Client, StatusCode};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs;
use std::io::{self, IsTerminal, Write};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use tokio::io::AsyncWriteExt;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn, Level};
use tracing_subscriber::fmt::MakeWriter;
use tracing_subscriber::FmtSubscriber;

mod bandwidth_optimizer;

mod platform_io;

const STATUS_URL: &str = "https://data.pipedev.network/snapshot-manifest.json";
const MAX_RETRIES_SINGLE_REQUEST: u32 = 3;
const MAX_RETRIES_RANGE_REQUEST: u32 = 8;
const PROGRESS_UPDATE_BYTES: u64 = 256 * 1024; // 256KiB
const PROGRESS_UPDATE_INTERVAL_MS: u64 = 50;
const HTTP_REQUEST_TIMEOUT_SECS: u64 = 300;
const FAST_START_RANGE_BYTES: u64 = 256 * 1024; // 256KiB
const RANGE_FALLBACK_CHUNK_SIZE_BYTES: u64 = 16 * 1024 * 1024; // 16MiB
const RANGE_FALLBACK_PARALLEL_REQUESTS: usize = 64;

// Auto-tuning / probing
const PROBE_RANGE_SIZE_BYTES: u64 = 1024 * 1024; // 1MiB
const PROBE_REQUEST_TIMEOUT_SECS: u64 = 15;
const AUTO_TARGET_CHUNK_TIME_SECS: f64 = 2.0;
const AUTO_MIN_CHUNK_SIZE_BYTES: u64 = 4 * 1024 * 1024; // 4MiB
const AUTO_MAX_CHUNK_SIZE_BYTES: u64 = 128 * 1024 * 1024; // 128MiB
const AUTO_MAX_IN_FLIGHT_BYTES: u64 = 1024 * 1024 * 1024; // 1GiB
const AUTO_TUNE_MAX_WAIT_SECS: u64 = 3;
const STRATEGY_CACHE_TTL_SECS: u64 = 24 * 60 * 60; // 24 hours
const RANGE_WRITE_BUFFER_BYTES: usize = 2 * 1024 * 1024; // 2MiB

static LOG_PROGRESS_BAR: OnceLock<ProgressBar> = OnceLock::new();
static LOG_PROGRESS_ACTIVE: AtomicBool = AtomicBool::new(false);

#[derive(Clone, Default)]
struct ProgressAwareMakeWriter;

struct ProgressAwareWriter {
    progress: Option<ProgressBar>,
    buffer: Vec<u8>,
}

impl<'a> MakeWriter<'a> for ProgressAwareMakeWriter {
    type Writer = ProgressAwareWriter;

    fn make_writer(&'a self) -> Self::Writer {
        let progress = if LOG_PROGRESS_ACTIVE.load(Ordering::Relaxed) {
            LOG_PROGRESS_BAR.get().cloned()
        } else {
            None
        };

        ProgressAwareWriter {
            progress,
            buffer: Vec::new(),
        }
    }
}

impl Write for ProgressAwareWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.buffer.extend_from_slice(buf);

        while let Some(newline_pos) = self.buffer.iter().position(|b| *b == b'\n') {
            let mut line = self.buffer.drain(..=newline_pos).collect::<Vec<_>>();
            if line.last() == Some(&b'\n') {
                line.pop();
            }
            if line.last() == Some(&b'\r') {
                line.pop();
            }

            let line = String::from_utf8_lossy(&line);
            if let Some(progress) = &self.progress {
                progress.println(line);
            } else {
                let mut stderr = io::stderr();
                stderr.write_all(line.as_bytes())?;
                stderr.write_all(b"\n")?;
            }
        }

        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        if self.buffer.is_empty() {
            return Ok(());
        }

        let line = String::from_utf8_lossy(&self.buffer);
        if let Some(progress) = &self.progress {
            progress.println(line);
        } else {
            io::stderr().write_all(self.buffer.as_slice())?;
        }
        self.buffer.clear();
        Ok(())
    }
}

// New manifest format from pipedev.network
#[derive(Debug, Deserialize)]
struct ManifestResponse {
    #[allow(dead_code)]
    updated_at: String,
    full_snapshot: SnapshotInfo,
    incremental_snapshots: Vec<IncrementalSnapshotInfo>,
}

#[derive(Debug, Deserialize)]
struct SnapshotInfo {
    filename: String,
    #[allow(dead_code)]
    slot: u64,
    size_bytes: u64,
    #[allow(dead_code)]
    uploaded_at: String,
}

#[derive(Debug, Deserialize)]
struct IncrementalSnapshotInfo {
    filename: String,
    #[allow(dead_code)]
    base_slot: u64,
    #[allow(dead_code)]
    slot: u64,
    size_bytes: u64,
    #[allow(dead_code)]
    uploaded_at: String,
}

#[derive(Debug, Clone)]
struct FileInfo {
    filename: String,
    public_url: String,
    size_bytes: u64,
}

#[derive(Parser, Debug)]
#[clap(name = "snap-fetch", about = "High performance file downloader")]
struct Args {
    /// Output directory for downloaded files
    #[clap(short, long, default_value = "downloads")]
    output_dir: String,

    /// Custom URL for the manifest JSON (default: https://data.pipedev.network/snapshot-manifest.json)
    #[clap(long)]
    status_url: Option<String>,

    /// Skip files that already exist in the output directory
    #[clap(long)]
    skip_existing: bool,

    /// Substitute base URL for downloads (e.g., http://207.121.20.172:8080)
    #[clap(long)]
    base_url: Option<String>,

    /// Only download the latest snapshot and newer incremental snapshots
    #[clap(long, default_value_t = true)]
    latest_only: bool,

    /// Save files using the hash from the URL instead of the original filename
    #[clap(long)]
    save_hash_name: bool,

    /// Reduce output to warnings and errors only
    #[clap(short = 'q', long, conflicts_with = "verbose")]
    quiet: bool,

    /// Show verbose output including debug information
    #[clap(short = 'v', long, conflicts_with = "quiet")]
    verbose: bool,

    /// Disable progress bars
    #[clap(long)]
    no_progress: bool,
}

fn output_filename(file: &FileInfo, save_hash_name: bool) -> String {
    if !save_hash_name {
        return file.filename.clone();
    }

    if let Ok(parsed_url) = reqwest::Url::parse(&file.public_url) {
        if let Some((_, value)) = parsed_url.query_pairs().find(|(key, _)| key == "hash") {
            return value.to_string();
        }
    }

    file.filename.clone()
}

#[derive(Debug)]
struct Cancelled;

impl std::fmt::Display for Cancelled {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Cancelled")
    }
}

impl std::error::Error for Cancelled {}

fn cancelled_error<T>() -> Result<T> {
    Err(anyhow::Error::new(Cancelled))
}

fn is_cancelled(err: &anyhow::Error) -> bool {
    err.chain().any(|cause| cause.is::<Cancelled>())
}

fn is_range_not_supported(err: &anyhow::Error) -> bool {
    err.chain().any(|cause| cause.is::<RangeNotSupported>())
}

#[derive(Clone)]
struct GlobalProgress {
    bar: ProgressBar,
    total_files: usize,
    finished_files: Arc<AtomicUsize>,
}

impl GlobalProgress {
    fn new(bar: ProgressBar, total_files: usize, finished_files: usize) -> Self {
        let progress = Self {
            bar,
            total_files,
            finished_files: Arc::new(AtomicUsize::new(finished_files)),
        };
        progress.update_message();
        progress
    }

    fn update_message(&self) {
        let done = self.finished_files.load(Ordering::Relaxed);
        self.bar
            .set_message(format!("{}/{} files", done, self.total_files));
    }

    fn file_finished(&self) {
        let done = self.finished_files.fetch_add(1, Ordering::Relaxed) + 1;
        self.bar
            .set_message(format!("{}/{} files", done, self.total_files));
    }

    fn file_progress(&self) -> FileProgress {
        FileProgress {
            global: self.clone(),
            accounted_bytes: Arc::new(AtomicU64::new(0)),
        }
    }
}

#[derive(Clone)]
struct FileProgress {
    global: GlobalProgress,
    accounted_bytes: Arc<AtomicU64>,
}

impl FileProgress {
    fn inc(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        self.accounted_bytes.fetch_add(bytes, Ordering::Relaxed);
        self.global.bar.inc(bytes);
    }

    fn dec(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        self.global.bar.dec(bytes);
        let _ = self
            .accounted_bytes
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |v| {
                Some(v.saturating_sub(bytes))
            });
    }

    fn reset(&self) {
        let accounted = self.accounted_bytes.swap(0, Ordering::Relaxed);
        if accounted > 0 {
            self.global.bar.dec(accounted);
        }
    }
}

#[derive(Default)]
struct HostLimiter {
    inner: tokio::sync::Mutex<HashMap<String, HostLimiterEntry>>,
}

struct HostLimiterEntry {
    semaphore: Arc<Semaphore>,
    permits: usize,
}

impl HostLimiter {
    async fn semaphore_for(&self, key: &str, permits: usize) -> Arc<Semaphore> {
        let permits = permits.max(1);
        let mut guard = self.inner.lock().await;
        match guard.get_mut(key) {
            Some(entry) => {
                if permits > entry.permits {
                    entry.semaphore.add_permits(permits - entry.permits);
                    entry.permits = permits;
                }
                entry.semaphore.clone()
            }
            None => {
                let semaphore = Arc::new(Semaphore::new(permits));
                guard.insert(
                    key.to_string(),
                    HostLimiterEntry {
                        semaphore: semaphore.clone(),
                        permits,
                    },
                );
                semaphore
            }
        }
    }
}

fn partial_download_path_with_tag(final_path: &Path, tag: &str) -> PathBuf {
    let file_name = match final_path.file_name() {
        Some(v) => v,
        None => return final_path.with_extension("part"),
    };

    let mut part_name = file_name.to_os_string();
    if !tag.is_empty() {
        part_name.push(".");
        part_name.push(tag);
    }
    part_name.push(".part");
    final_path.with_file_name(part_name)
}

fn partial_download_path(final_path: &Path) -> PathBuf {
    partial_download_path_with_tag(final_path, "")
}

async fn wait_for_ctrl_c() {
    match tokio::signal::ctrl_c().await {
        Ok(()) => {}
        Err(e) => {
            eprintln!("Failed to install Ctrl-C handler: {}", e);
            std::future::pending::<()>().await;
        }
    }
}

async fn move_into_place(tmp_path: &Path, final_path: &Path) -> Result<()> {
    if tmp_path == final_path {
        return Ok(());
    }

    match tokio::fs::rename(tmp_path, final_path).await {
        Ok(()) => Ok(()),
        Err(e) => {
            // Some platforms (notably Windows) won't replace an existing destination.
            let _ = tokio::fs::remove_file(final_path).await;
            tokio::fs::rename(tmp_path, final_path)
                .await
                .with_context(|| {
                    format!(
                        "Failed to move download into place ({}): {} -> {}",
                        e,
                        tmp_path.display(),
                        final_path.display()
                    )
                })?;
            Ok(())
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct AutoRangedSettings {
    chunk_size_bytes: u64,
    parallel_requests: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum DownloadStrategy {
    SingleRequest,
    Ranged(AutoRangedSettings),
}

#[derive(Debug, Serialize, Deserialize)]
struct StrategyCacheOnDisk {
    version: u32,
    entries: HashMap<String, CachedStrategyOnDisk>,
}

#[derive(Debug, Serialize, Deserialize)]
struct CachedStrategyOnDisk {
    strategy: DownloadStrategy,
    updated_at_unix_secs: u64,
}

fn now_unix_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

fn strategy_cache_path() -> PathBuf {
    let base = std::env::var_os("XDG_CACHE_HOME")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .or_else(|| {
            std::env::var_os("HOME")
                .filter(|v| !v.is_empty())
                .map(|home| PathBuf::from(home).join(".cache"))
        })
        .unwrap_or_else(std::env::temp_dir);

    base.join("snap-fetch").join("strategy-cache.json")
}

fn load_strategy_cache_from_disk() -> HashMap<String, DownloadStrategy> {
    let path = strategy_cache_path();
    let contents = match std::fs::read_to_string(&path) {
        Ok(v) => v,
        Err(_) => return HashMap::new(),
    };

    let parsed: StrategyCacheOnDisk = match serde_json::from_str(&contents) {
        Ok(v) => v,
        Err(e) => {
            debug!(
                "Failed to parse strategy cache {}; ignoring ({})",
                path.display(),
                e
            );
            return HashMap::new();
        }
    };

    if parsed.version != 1 {
        debug!(
            "Unsupported strategy cache version {} in {}; ignoring",
            parsed.version,
            path.display()
        );
        return HashMap::new();
    }

    let now = now_unix_secs();
    parsed
        .entries
        .into_iter()
        .filter_map(|(k, v)| {
            let age = now.saturating_sub(v.updated_at_unix_secs);
            if age <= STRATEGY_CACHE_TTL_SECS {
                Some((k, v.strategy))
            } else {
                None
            }
        })
        .collect()
}

fn save_strategy_cache_to_disk(cache: &HashMap<String, DownloadStrategy>) -> Result<()> {
    let path = strategy_cache_path();
    let dir = path
        .parent()
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."));

    std::fs::create_dir_all(&dir)?;

    let now = now_unix_secs();
    let entries = cache
        .iter()
        .map(|(k, strategy)| {
            (
                k.clone(),
                CachedStrategyOnDisk {
                    strategy: strategy.clone(),
                    updated_at_unix_secs: now,
                },
            )
        })
        .collect::<HashMap<_, _>>();

    let on_disk = StrategyCacheOnDisk {
        version: 1,
        entries,
    };

    let tmp_path = path.with_extension("tmp");
    let contents = serde_json::to_string_pretty(&on_disk)?;
    std::fs::write(&tmp_path, contents)?;
    if let Err(e) = std::fs::rename(&tmp_path, &path) {
        // On Windows, `rename` fails if the destination already exists.
        if path.exists() {
            match std::fs::remove_file(&path) {
                Ok(()) => {}
                Err(remove_err) if remove_err.kind() == std::io::ErrorKind::NotFound => {}
                Err(remove_err) => {
                    let _ = std::fs::remove_file(&tmp_path);
                    return Err(remove_err).with_context(|| {
                        format!("Failed to remove old strategy cache {}", path.display())
                    });
                }
            }

            std::fs::rename(&tmp_path, &path).with_context(|| {
                format!(
                    "Failed to replace strategy cache ({} -> {})",
                    tmp_path.display(),
                    path.display()
                )
            })?;
        } else {
            let _ = std::fs::remove_file(&tmp_path);
            return Err(e).with_context(|| {
                format!(
                    "Failed to move strategy cache into place ({} -> {})",
                    tmp_path.display(),
                    path.display()
                )
            });
        }
    }
    Ok(())
}

fn tuning_key(url: &str) -> Option<String> {
    let parsed = reqwest::Url::parse(url).ok()?;
    let host = parsed.host_str()?;
    let scheme = parsed.scheme();
    let port_part = match parsed.port_or_known_default() {
        Some(port) => format!(":{}", port),
        None => String::new(),
    };
    Some(format!("{}://{}{}", scheme, host, port_part))
}

fn round_down_to_mib(bytes: u64) -> u64 {
    let mib = 1024 * 1024;
    (bytes / mib) * mib
}

async fn supports_ranges(client: &Client, url: &str) -> bool {
    let range_req = client.get(url).header("Range", "bytes=0-0").send();
    let response = match tokio::time::timeout(
        Duration::from_secs(PROBE_REQUEST_TIMEOUT_SECS),
        range_req,
    )
    .await
    {
        Ok(Ok(r)) => r,
        _ => return false,
    };

    response.status() == StatusCode::PARTIAL_CONTENT
}

async fn probe_ranged_throughput_bps(
    client: &Client,
    url: &str,
    file_size: u64,
    parallel_requests: usize,
) -> Option<f64> {
    if file_size == 0 || parallel_requests == 0 {
        return None;
    }

    let probe_size = PROBE_RANGE_SIZE_BYTES.min(file_size);
    let max_start = file_size.saturating_sub(probe_size).max(1);

    // Deterministic pseudo-random offsets to avoid always hitting the same region.
    let url_hash = url
        .as_bytes()
        .iter()
        .fold(0u64, |acc, &b| acc.wrapping_mul(31).wrapping_add(b as u64));
    let stride = 7919u64.saturating_mul(probe_size);

    let start_time = Instant::now();

    let requests = stream::iter(0..parallel_requests).map(|i| {
        let client = client.clone();
        let url = url.to_string();

        let start = (url_hash.wrapping_add(i as u64 * stride)) % max_start;
        let end = (start + probe_size - 1).min(file_size - 1);
        let expected_len = end - start + 1;
        let range = format!("bytes={}-{}", start, end);

        async move {
            let req = client.get(&url).header("Range", range).send();
            let response =
                tokio::time::timeout(Duration::from_secs(PROBE_REQUEST_TIMEOUT_SECS), req)
                    .await??;

            if response.status() != StatusCode::PARTIAL_CONTENT {
                anyhow::bail!("Probe returned {}", response.status());
            }

            // Important: only read the body once we've validated we got a ranged response.
            let body = tokio::time::timeout(
                Duration::from_secs(PROBE_REQUEST_TIMEOUT_SECS),
                response.bytes(),
            )
            .await??;

            if body.len() as u64 != expected_len {
                anyhow::bail!(
                    "Probe short read: got {} bytes, expected {}",
                    body.len(),
                    expected_len
                );
            }

            Ok::<u64, anyhow::Error>(body.len() as u64)
        }
    });

    let total_bytes: u64 = match requests
        .buffer_unordered(parallel_requests)
        .try_fold(0u64, |acc, b| async move { Ok(acc + b) })
        .await
    {
        Ok(v) => v,
        Err(_) => return None,
    };

    let elapsed = start_time.elapsed();
    let secs = elapsed.as_secs_f64();
    if secs <= 0.0 {
        return None;
    }
    Some(total_bytes as f64 / secs)
}

async fn auto_tune_strategy(client: &Client, url: &str, file_size: u64) -> DownloadStrategy {
    if file_size == 0 {
        return DownloadStrategy::SingleRequest;
    }

    if !supports_ranges(client, url).await {
        return DownloadStrategy::SingleRequest;
    }

    // Increase parallelism until throughput plateaus or we hit an error.
    let candidates: &[usize] = &[1, 2, 4, 8, 16, 32, 64, 128, 256];

    let mut best_parallel = 1usize;
    let mut best_bps = 0f64;
    let mut last_bps: Option<f64> = None;

    for &p in candidates {
        // Don't probe extremely high concurrency for tiny files.
        if (p as u64 * PROBE_RANGE_SIZE_BYTES)
            > file_size.saturating_mul(2).max(PROBE_RANGE_SIZE_BYTES)
        {
            break;
        }

        let bps = match probe_ranged_throughput_bps(client, url, file_size, p).await {
            Some(v) => v,
            None => break,
        };

        if bps > best_bps {
            best_bps = bps;
            best_parallel = p;
        }

        if let Some(prev) = last_bps {
            // Plateau detection: stop once incremental gains are small.
            if prev > 0.0 && (bps / prev) < 1.05 {
                break;
            }
        }
        last_bps = Some(bps);
    }

    if best_bps <= 0.0 {
        return DownloadStrategy::SingleRequest;
    }

    let mut chunk_size_bytes =
        ((best_bps / best_parallel as f64) * AUTO_TARGET_CHUNK_TIME_SECS) as u64;
    chunk_size_bytes = chunk_size_bytes
        .clamp(AUTO_MIN_CHUNK_SIZE_BYTES, AUTO_MAX_CHUNK_SIZE_BYTES)
        .min(file_size);
    chunk_size_bytes = round_down_to_mib(chunk_size_bytes).max(1024 * 1024);

    let mut parallel_requests = best_parallel;
    while (parallel_requests as u64).saturating_mul(chunk_size_bytes) > AUTO_MAX_IN_FLIGHT_BYTES {
        if chunk_size_bytes > AUTO_MIN_CHUNK_SIZE_BYTES {
            chunk_size_bytes = (chunk_size_bytes / 2).max(AUTO_MIN_CHUNK_SIZE_BYTES);
            chunk_size_bytes = round_down_to_mib(chunk_size_bytes).max(1024 * 1024);
        } else if parallel_requests > 1 {
            parallel_requests /= 2;
        } else {
            break;
        }
    }

    DownloadStrategy::Ranged(AutoRangedSettings {
        chunk_size_bytes,
        parallel_requests: parallel_requests.max(1),
    })
}

// Function to extract snapshot number from a filename
fn extract_snapshot_number(filename: &str) -> Option<u64> {
    // For full snapshots (format: snapshot-NUMBER-...)
    if let Some(pos) = filename.find("snapshot-") {
        let rest = &filename[pos + "snapshot-".len()..];
        if let Some(end) = rest.find('-') {
            if let Ok(num) = rest[..end].parse::<u64>() {
                return Some(num);
            }
        }
    }
    // For incremental snapshots (format: incremental-snapshot-NUMBER-...)
    else if let Some(pos) = filename.find("incremental-snapshot-") {
        let rest = &filename[pos + "incremental-snapshot-".len()..];
        if let Some(end) = rest.find('-') {
            if let Ok(num) = rest[..end].parse::<u64>() {
                return Some(num);
            }
        }
    }
    None
}

// Function to extract end snapshot number from an incremental snapshot
fn extract_end_snapshot_number(filename: &str) -> Option<u64> {
    if let Some(pos) = filename.find("incremental-snapshot-") {
        let rest = &filename[pos + "incremental-snapshot-".len()..];
        if let Some(first_dash) = rest.find('-') {
            let after_first_num = &rest[first_dash + 1..];
            if let Some(second_dash) = after_first_num.find('-') {
                if let Ok(num) = after_first_num[..second_dash].parse::<u64>() {
                    return Some(num);
                }
            }
        }
    }
    None
}

// Function to determine if a file is a full snapshot
fn is_full_snapshot(filename: &str) -> bool {
    filename.starts_with("snapshot-")
}

// Function to filter out duplicate incremental snapshots by starting block number
fn filter_duplicate_incremental_snapshots(files: Vec<FileInfo>) -> Vec<FileInfo> {
    // First, separate full snapshots and incremental snapshots
    let mut full_snapshots = Vec::new();
    let mut incremental_map = HashMap::new();

    for file in files {
        if !file.filename.starts_with("incremental-snapshot-") {
            // Keep all non-incremental snapshots
            full_snapshots.push(file);
            continue;
        }

        // Extract the block numbers for incremental snapshots
        if let (Some(start), Some(end)) = (
            extract_snapshot_number(&file.filename),
            extract_end_snapshot_number(&file.filename),
        ) {
            // Group by the starting block number only
            incremental_map
                .entry(start)
                .or_insert_with(Vec::new)
                .push((end, file));
        } else {
            // If we can't parse the numbers, just keep the file
            full_snapshots.push(file);
        }
    }

    // For each group of incremental snapshots with the same starting block,
    // keep only the one with the highest ending block number
    for snapshots in incremental_map.values_mut() {
        // Sort by ending block number (highest first) and take the first one
        snapshots.sort_by(|(end1, _), (end2, _)| end2.cmp(end1));

        if let Some((_, latest)) = snapshots.first() {
            debug!(
                "Selected {} as it has the highest ending block for start block {}",
                latest.filename,
                extract_snapshot_number(&latest.filename).unwrap_or(0)
            );
            full_snapshots.push(latest.clone());
        }
    }

    full_snapshots
}

#[tokio::main]
async fn main() -> ExitCode {
    let cancellation = CancellationToken::new();
    let mut main_task = tokio::spawn(async_main(cancellation.clone()));

    let join_result = tokio::select! {
        res = &mut main_task => res,
        _ = wait_for_ctrl_c() => {
            cancellation.cancel();

            tokio::select! {
                res = &mut main_task => res,
                _ = wait_for_ctrl_c() => std::process::exit(130),
                _ = tokio::time::sleep(Duration::from_secs(2)) => std::process::exit(130),
            }
        }
    };

    let result = match join_result {
        Ok(res) => res,
        Err(e) => {
            eprintln!("snap-fetch task panicked: {}", e);
            return ExitCode::FAILURE;
        }
    };

    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            if is_cancelled(&e) {
                ExitCode::from(130)
            } else {
                eprintln!("{:?}", e);
                ExitCode::FAILURE
            }
        }
    }
}

async fn async_main(cancellation: CancellationToken) -> Result<()> {
    let args = Args::parse();

    // Initialize logging with appropriate level
    let log_level = if args.quiet {
        Level::WARN
    } else if args.verbose {
        Level::DEBUG
    } else {
        Level::INFO
    };

    let subscriber = FmtSubscriber::builder()
        .with_max_level(log_level)
        .with_target(false)
        // Route logs through the progress bar when active so output stays on clean lines.
        .with_writer(ProgressAwareMakeWriter::default())
        .compact()
        .finish();

    tracing::subscriber::set_global_default(subscriber).expect("setting default subscriber failed");

    // Create output directory if it doesn't exist
    fs::create_dir_all(&args.output_dir)?;

    debug!(
        "Starting snap-fetch (range I/O backend build: {})",
        platform_io::io_backend_build()
    );

    // Create HTTP client with more aggressive settings for high bandwidth
    let client = Client::builder()
        // Avoid system proxy configuration lookups, which can panic in some restricted
        // macOS environments and is generally undesirable for high-throughput downloads.
        .no_proxy()
        .timeout(std::time::Duration::from_secs(HTTP_REQUEST_TIMEOUT_SECS))
        .pool_idle_timeout(std::time::Duration::from_secs(300)) // Increased from 120
        .pool_max_idle_per_host(200) // Much more aggressive connection pooling
        .http2_initial_stream_window_size(Some(1024 * 1024 * 16)) // 16MB window
        .http2_initial_connection_window_size(Some(1024 * 1024 * 64)) // 64MB window
        .http2_adaptive_window(true)
        .http2_max_frame_size(Some(1024 * 64)) // 64KB frames
        .http2_keep_alive_interval(Some(std::time::Duration::from_secs(10))) // More frequent
        .http2_keep_alive_timeout(std::time::Duration::from_secs(60))
        .http2_keep_alive_while_idle(true)
        .tcp_keepalive(Some(std::time::Duration::from_secs(10)))
        .tcp_nodelay(true)
        .build()?;

    // Fetch and parse manifest JSON
    let status_url = args.status_url.as_deref().unwrap_or(STATUS_URL);
    info!("Fetching metadata from {}", status_url);
    let start = Instant::now();
    let manifest_response = tokio::select! {
        _ = cancellation.cancelled() => return cancelled_error(),
        res = client.get(status_url).send() => res?,
    };
    let manifest = tokio::select! {
        _ = cancellation.cancelled() => return cancelled_error(),
        res = manifest_response.json::<ManifestResponse>() => res,
    }
    .context("Failed to fetch or parse manifest JSON")?;

    // Convert manifest to FileInfo list
    // Base URL is derived from the manifest URL
    let base_url = status_url
        .rsplit_once('/')
        .map(|(base, _)| base)
        .unwrap_or("https://data.pipedev.network");

    let mut files: Vec<FileInfo> = Vec::new();

    // Add full snapshot
    let full_filename = manifest
        .full_snapshot
        .filename
        .rsplit('/')
        .next()
        .unwrap_or(&manifest.full_snapshot.filename)
        .to_string();
    files.push(FileInfo {
        filename: full_filename,
        public_url: format!("{}/{}", base_url, manifest.full_snapshot.filename),
        size_bytes: manifest.full_snapshot.size_bytes,
    });

    // Add incremental snapshots
    for inc in &manifest.incremental_snapshots {
        let inc_filename = inc
            .filename
            .rsplit('/')
            .next()
            .unwrap_or(&inc.filename)
            .to_string();
        files.push(FileInfo {
            filename: inc_filename,
            public_url: format!("{}/{}", base_url, inc.filename),
            size_bytes: inc.size_bytes,
        });
    }

    info!("Found {} files to download", files.len());

    // Process files to substitute URLs if needed
    let mut processed_files = Vec::new();
    if let Some(custom_base_url) = &args.base_url {
        debug!("Substituting base URL with: {}", custom_base_url);
        for file in &files {
            let mut file_clone = file.clone();
            // Replace the domain part of the URL while keeping the path and query parameters
            if let Some(path_query) = file
                .public_url
                .strip_prefix("https://data.pipedev.network/")
            {
                file_clone.public_url =
                    format!("{}/{}", custom_base_url.trim_end_matches('/'), path_query);
                debug!(
                    "URL transformed: {} -> {}",
                    file.public_url, file_clone.public_url
                );
            } else {
                // If the URL doesn't match the expected format, try a more general approach
                // Extract the path and query from the URL
                if let Ok(url) = reqwest::Url::parse(&file.public_url) {
                    let path = url.path();
                    let query = url.query().unwrap_or("");
                    let new_path = if query.is_empty() {
                        path.to_string()
                    } else {
                        format!("{}?{}", path, query)
                    };

                    file_clone.public_url =
                        format!("{}{}", custom_base_url.trim_end_matches('/'), new_path);
                    debug!(
                        "URL transformed (general): {} -> {}",
                        file.public_url, file_clone.public_url
                    );
                } else {
                    warn!("Could not parse URL: {}", file.public_url);
                    file_clone.public_url = file.public_url.clone();
                }
            }
            processed_files.push(file_clone);
        }
    } else {
        processed_files = files.clone();
    }

    // Filter out duplicate incremental snapshots
    processed_files = filter_duplicate_incremental_snapshots(processed_files);
    info!(
        "After filtering duplicates: {} files to download",
        processed_files.len()
    );

    // If specified, only download the latest snapshot and newer incrementals
    let mut files_to_download = Vec::new();

    if args.latest_only {
        // Find the latest full snapshot
        let mut latest_snapshot_number = 0;
        let mut latest_snapshot_index = None;

        for (i, file) in processed_files.iter().enumerate() {
            if is_full_snapshot(&file.filename) {
                if let Some(snapshot_number) = extract_snapshot_number(&file.filename) {
                    if snapshot_number > latest_snapshot_number {
                        latest_snapshot_number = snapshot_number;
                        latest_snapshot_index = Some(i);
                    }
                }
            }
        }

        if let Some(index) = latest_snapshot_index {
            info!(
                "Found latest full snapshot: {} (number: {})",
                processed_files[index].filename, latest_snapshot_number
            );

            // Add the latest full snapshot
            files_to_download.push(processed_files[index].clone());

            // Find incremental snapshots with end numbers higher than the latest snapshot
            for file in &processed_files {
                if !is_full_snapshot(&file.filename) {
                    if let Some(end_snapshot) = extract_end_snapshot_number(&file.filename) {
                        if end_snapshot > latest_snapshot_number {
                            info!(
                                "Adding newer incremental snapshot: {} (ends at: {})",
                                file.filename, end_snapshot
                            );
                            files_to_download.push(file.clone());
                        }
                    }
                }
            }

            info!(
                "Will download {} files: 1 full snapshot + {} incremental snapshots",
                files_to_download.len(),
                files_to_download.len() - 1
            );
        } else {
            warn!("No full snapshots found. Will download all files.");
            files_to_download = processed_files.clone();
        }
    } else {
        files_to_download = processed_files.clone();
    }
    let total_files = files_to_download.len();
    let total_bytes: u64 = files_to_download.iter().map(|f| f.size_bytes).sum();
    let mut skipped_files: usize = 0;
    let mut skipped_bytes: u64 = 0;

    // Filter out existing files if requested
    if args.skip_existing {
        info!("Checking existing files for size validation...");
        let mut new_files_to_download = Vec::new();

        for file in &files_to_download {
            let save_filename = output_filename(file, args.save_hash_name);
            let path = PathBuf::from(&args.output_dir).join(&save_filename);
            let should_skip = if path.exists() {
                match path.metadata() {
                    Ok(metadata) => {
                        let actual_size = metadata.len();
                        let expected_size = file.size_bytes;

                        if expected_size > 0 {
                            if actual_size == expected_size {
                                debug!(
                                    "Skipping existing file: {} (size matches: {} bytes)",
                                    save_filename, actual_size
                                );
                                true
                            } else {
                                warn!(
                                    "File {} exists but size mismatch: expected {} bytes, found {} bytes. Will re-download.",
                                    save_filename, expected_size, actual_size
                                );
                                false
                            }
                        } else if actual_size > 0 {
                            warn!(
                                "Skipping existing file: {} ({} bytes) - couldn't verify expected size",
                                save_filename, actual_size
                            );
                            true
                        } else {
                            debug!("File {} is empty, will re-download", save_filename);
                            false
                        }
                    }
                    Err(e) => {
                        debug!(
                            "Couldn't read metadata for {}: {}. Will re-download.",
                            save_filename, e
                        );
                        false
                    }
                }
            } else {
                false
            };

            if should_skip {
                skipped_files = skipped_files.saturating_add(1);
                skipped_bytes = skipped_bytes.saturating_add(file.size_bytes);
            } else {
                new_files_to_download.push(file.clone());
            }
        }

        if !args.quiet {
            info!(
                "Will download {} files (skipping {} existing files with matching sizes)",
                new_files_to_download.len(),
                files_to_download.len() - new_files_to_download.len()
            );
        }
        files_to_download = new_files_to_download;
    }

    let interactive_progress = !args.no_progress && io::stderr().is_terminal();
    let progress_draw_target = if interactive_progress {
        indicatif::ProgressDrawTarget::stderr_with_hz(60)
    } else {
        indicatif::ProgressDrawTarget::hidden()
    };

    let progress_style = ProgressStyle::default_bar()
        .template("{spinner:.green} {bytes}/{total_bytes} [{bar:20.cyan/blue}] {bytes_per_sec} {eta} {msg}")?
        .progress_chars("#>-");

    let progress_bar = ProgressBar::with_draw_target(
        if total_bytes > 0 {
            Some(total_bytes)
        } else {
            None
        },
        progress_draw_target,
    );
    progress_bar.set_style(progress_style);
    if interactive_progress {
        progress_bar.enable_steady_tick(Duration::from_millis(100));
    }
    if skipped_bytes > 0 {
        progress_bar.set_position(skipped_bytes);
    }

    let progress = GlobalProgress::new(progress_bar, total_files, skipped_files);
    if interactive_progress {
        let _ = LOG_PROGRESS_BAR.set(progress.bar.clone());
        LOG_PROGRESS_ACTIVE.store(true, Ordering::Relaxed);
    }

    let loaded_cache = load_strategy_cache_from_disk();
    if !loaded_cache.is_empty() {
        debug!(
            "Loaded {} cached tuning entries from disk",
            loaded_cache.len()
        );
    }
    let strategy_cache = Arc::new(tokio::sync::Mutex::new(loaded_cache));
    let host_limiter = Arc::new(HostLimiter::default());

    if cancellation.is_cancelled() {
        LOG_PROGRESS_ACTIVE.store(false, Ordering::Relaxed);
        progress.bar.finish_and_clear();
        return cancelled_error();
    }

    let output_dir = args.output_dir.clone();
    let save_hash_name = args.save_hash_name;

    let results = if files_to_download.is_empty() {
        Vec::new()
    } else {
        let max_concurrent_files = files_to_download.len().max(1);
        stream::iter(files_to_download.into_iter())
            .map(|file| {
                let client = client.clone();
                let output_dir = output_dir.clone();
                let progress = progress.clone();
                let strategy_cache = strategy_cache.clone();
                let host_limiter = host_limiter.clone();
                let cancellation = cancellation.clone();
                async move {
                    if cancellation.is_cancelled() {
                        return cancelled_error();
                    }

                    let file_progress = progress.file_progress();
                    let result = download_file(
                        &client,
                        file,
                        &output_dir,
                        file_progress.clone(),
                        save_hash_name,
                        strategy_cache,
                        host_limiter,
                        cancellation,
                    )
                    .await;

                    match result {
                        Ok(()) => {
                            progress.file_finished();
                            Ok(())
                        }
                        Err(e) => {
                            if is_cancelled(&e) {
                                return Err(e);
                            }
                            file_progress.reset();
                            progress.file_finished();
                            Err(e)
                        }
                    }
                }
            })
            .buffer_unordered(max_concurrent_files)
            .collect::<Vec<_>>()
            .await
    };

    let elapsed = start.elapsed();
    LOG_PROGRESS_ACTIVE.store(false, Ordering::Relaxed);
    progress.bar.finish_and_clear();

    // Count successes and failures
    let successes = results.iter().filter(|r| r.is_ok()).count();
    let failures = results.iter().filter(|r| r.is_err()).count();

    if !args.quiet {
        info!(
            "Download complete: {} successes, {} failures ({:.2?})",
            successes, failures, elapsed
        );
    }

    // Print out any failures
    if failures > 0 {
        for (i, result) in results.iter().enumerate().filter(|(_, r)| r.is_err()) {
            if let Err(e) = result {
                warn!("Failure #{}: {:#}", i + 1, e);
            }
        }
    }

    // Persist the (possibly-updated) tuning cache for faster startups on subsequent runs.
    let cache_snapshot = strategy_cache.lock().await.clone();
    if let Err(e) = save_strategy_cache_to_disk(&cache_snapshot) {
        debug!("Failed to save strategy cache: {}", e);
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn download_file(
    client: &Client,
    file: FileInfo,
    output_dir: &str,
    progress: FileProgress,
    save_hash_name: bool,
    strategy_cache: Arc<tokio::sync::Mutex<HashMap<String, DownloadStrategy>>>,
    host_limiter: Arc<HostLimiter>,
    cancellation: CancellationToken,
) -> Result<()> {
    let filename = file.filename.clone();
    let url = file.public_url.clone();

    let save_filename = output_filename(&file, save_hash_name);

    let output_path = PathBuf::from(output_dir).join(&save_filename);
    let temp_output_path = partial_download_path(&output_path);
    let fallback_output_path = partial_download_path_with_tag(&output_path, "fallback");
    debug!("Starting download of {}", filename);

    if cancellation.is_cancelled() {
        return cancelled_error();
    }

    // Prefer manifest-provided size to avoid extra HEAD requests.
    let file_size = if file.size_bytes > 0 {
        file.size_bytes
    } else {
        debug!("Size for {} not provided; fetching now...", filename);
        match tokio::select! {
            _ = cancellation.cancelled() => return cancelled_error(),
            res = get_file_size(client, &url) => res,
        } {
            Ok(sz) => sz,
            Err(e) => {
                warn!(
                    "Failed to get file size for {}: {}. Will attempt download anyway.",
                    filename, e
                );
                0
            }
        }
    };

    if file.size_bytes == 0 && file_size > 0 {
        progress.global.bar.inc_length(file_size);
    }

    if file_size == 0 {
        warn!(
            "File size is 0 for {}. This might indicate a server issue.",
            filename
        );
    }

    let cache_key = tuning_key(&url).unwrap_or_else(|| url.clone());
    // Build a host-scoped semaphore so concurrent downloads don't multiply per-file parallelism.
    // We start at 1 permit and grow once we know the tuned parallel request count.
    let mut host_semaphore = host_limiter.semaphore_for(&cache_key, 1).await;
    let cached = { strategy_cache.lock().await.get(&cache_key).cloned() };

    if let Some(strategy) = cached {
        match strategy {
            DownloadStrategy::SingleRequest => {
                debug!("Using single-request download for {}", filename);
                let result = download_without_ranges_to_path(
                    client,
                    &url,
                    &temp_output_path,
                    &progress,
                    file_size,
                    MAX_RETRIES_SINGLE_REQUEST,
                    cancellation.clone(),
                )
                .await;
                if result.is_ok() {
                    move_into_place(&temp_output_path, &output_path).await?;
                }
                return result;
            }
            DownloadStrategy::Ranged(settings) => {
                host_semaphore = host_limiter
                    .semaphore_for(&cache_key, settings.parallel_requests)
                    .await;
                if settings.chunk_size_bytes > 0 {
                    info!(
                        "Auto-tuned {}: {} parallel requests, {} MiB ranges",
                        filename,
                        settings.parallel_requests,
                        settings.chunk_size_bytes / 1024 / 1024
                    );
                }

                let ranged_result = download_with_ranges(
                    client,
                    &url,
                    file_size,
                    temp_output_path.clone(),
                    progress.clone(),
                    Some(host_semaphore.clone()),
                    settings.chunk_size_bytes,
                    settings.parallel_requests,
                    MAX_RETRIES_RANGE_REQUEST,
                    cancellation.clone(),
                )
                .await;

                if ranged_result.is_ok() {
                    move_into_place(&temp_output_path, &output_path).await?;
                    return Ok(());
                }

                let err = ranged_result.unwrap_err();
                if !is_range_not_supported(&err) {
                    return Err(err);
                }

                debug!(
                    "Cached ranged strategy failed for {} due to missing Range support; falling back to single request",
                    filename
                );
                {
                    let mut cache = strategy_cache.lock().await;
                    cache.insert(cache_key, DownloadStrategy::SingleRequest);
                }

                progress.reset();

                let result = download_without_ranges_to_path(
                    client,
                    &url,
                    &fallback_output_path,
                    &progress,
                    file_size,
                    MAX_RETRIES_SINGLE_REQUEST,
                    cancellation.clone(),
                )
                .await;
                if result.is_ok() {
                    move_into_place(&fallback_output_path, &output_path).await?;
                    let _ = tokio::fs::remove_file(&temp_output_path).await;
                }
                return result;
            }
        }
    }

    // Cache miss: start downloading immediately (fast first bytes) while tuning runs in the background.
    if file_size == 0 {
        debug!(
            "No known size for {} - skipping range tuning and downloading in a single request",
            filename
        );
        let result = download_without_ranges_to_path(
            client,
            &url,
            &temp_output_path,
            &progress,
            file_size,
            MAX_RETRIES_SINGLE_REQUEST,
            cancellation.clone(),
        )
        .await;
        if result.is_ok() {
            move_into_place(&temp_output_path, &output_path).await?;
        }
        return result;
    }

    let first_end = (FAST_START_RANGE_BYTES.min(file_size)) - 1;
    let start_offset = first_end + 1;

    let file = Arc::new(platform_io::PlatformFile::create(&temp_output_path, file_size).await?);
    let url_arc: Arc<str> = Arc::from(url.clone());

    let first_range_result = download_range_to_platform_file(
        client.clone(),
        url_arc.clone(),
        0,
        first_end,
        0,
        MAX_RETRIES_RANGE_REQUEST,
        Some(host_semaphore.clone()),
        cancellation.clone(),
        progress.clone(),
        file.clone(),
    )
    .await;

    if let Err(e) = first_range_result {
        drop(file);

        let range_not_supported = is_range_not_supported(&e);
        if range_not_supported {
            debug!(
                "Server does not support Range requests for {}; caching single-request strategy",
                filename
            );
            let mut cache = strategy_cache.lock().await;
            cache.insert(cache_key.clone(), DownloadStrategy::SingleRequest);
        }

        debug!(
            "Fast range start failed for {} - falling back to single-request download",
            filename
        );

        progress.reset();

        let fallback_result = download_without_ranges_to_path(
            client,
            &url,
            &fallback_output_path,
            &progress,
            file_size,
            MAX_RETRIES_SINGLE_REQUEST,
            cancellation.clone(),
        )
        .await;

        if let Ok(()) = &fallback_result {
            move_into_place(&fallback_output_path, &output_path).await?;
            let _ = tokio::fs::remove_file(&temp_output_path).await;
        }

        return fallback_result
            .context("Single-request fallback failed")
            .with_context(|| format!("Original range error: {:#}", e));
    }

    drop(file);

    let tuned = match tokio::select! {
        _ = cancellation.cancelled() => return cancelled_error(),
        res = tokio::time::timeout(
            Duration::from_secs(AUTO_TUNE_MAX_WAIT_SECS),
            auto_tune_strategy(client, &url, file_size),
        ) => res,
    } {
        Ok(v) => v,
        Err(_) => {
            debug!(
                "Auto-tune timed out after {}s for {}; using ranged fallback",
                AUTO_TUNE_MAX_WAIT_SECS, filename
            );
            DownloadStrategy::Ranged(AutoRangedSettings {
                chunk_size_bytes: RANGE_FALLBACK_CHUNK_SIZE_BYTES,
                parallel_requests: RANGE_FALLBACK_PARALLEL_REQUESTS,
            })
        }
    };

    // If we already successfully fetched a ranged chunk, ranges are supported; use a ranged
    // fallback even if the probe failed.
    let strategy = match tuned {
        DownloadStrategy::Ranged(settings) => DownloadStrategy::Ranged(settings),
        DownloadStrategy::SingleRequest => DownloadStrategy::Ranged(AutoRangedSettings {
            chunk_size_bytes: RANGE_FALLBACK_CHUNK_SIZE_BYTES,
            parallel_requests: RANGE_FALLBACK_PARALLEL_REQUESTS,
        }),
    };

    {
        let mut cache = strategy_cache.lock().await;
        cache.insert(cache_key.clone(), strategy.clone());
    }

    let result = match strategy {
        DownloadStrategy::SingleRequest => {
            // Unreachable due to ranged override above, but keep as a safety net.
            debug!("Using single-request download for {}", filename);
            let result = download_without_ranges_to_path(
                client,
                &url,
                &temp_output_path,
                &progress,
                file_size,
                MAX_RETRIES_SINGLE_REQUEST,
                cancellation.clone(),
            )
            .await;
            result
        }
        DownloadStrategy::Ranged(settings) => {
            host_semaphore = host_limiter
                .semaphore_for(&cache_key, settings.parallel_requests)
                .await;
            if settings.chunk_size_bytes > 0 {
                info!(
                    "Auto-tuned {}: {} parallel requests, {} MiB ranges",
                    filename,
                    settings.parallel_requests,
                    settings.chunk_size_bytes / 1024 / 1024
                );
            }

            let ranged_result = download_with_ranges_from_offset(
                client,
                &url,
                file_size,
                temp_output_path.clone(),
                progress.clone(),
                Some(host_semaphore.clone()),
                start_offset,
                settings.chunk_size_bytes,
                settings.parallel_requests,
                MAX_RETRIES_RANGE_REQUEST,
                cancellation.clone(),
            )
            .await;

            match ranged_result {
                Ok(()) => Ok(()),
                Err(e) => {
                    if !is_range_not_supported(&e) {
                        return Err(e);
                    }

                    debug!(
                        "Range requests became unreliable for {}; switching to single-request download",
                        filename
                    );
                    {
                        let mut cache = strategy_cache.lock().await;
                        cache.insert(cache_key.clone(), DownloadStrategy::SingleRequest);
                    }

                    progress.reset();

                    let single_result = download_without_ranges_to_path(
                        client,
                        &url,
                        &fallback_output_path,
                        &progress,
                        file_size,
                        MAX_RETRIES_SINGLE_REQUEST,
                        cancellation.clone(),
                    )
                    .await;

                    if single_result.is_ok() {
                        move_into_place(&fallback_output_path, &output_path).await?;
                        let _ = tokio::fs::remove_file(&temp_output_path).await;
                    }

                    return single_result
                        .context("Single-request fallback failed")
                        .with_context(|| format!("Original range error: {:#}", e));
                }
            }
        }
    };

    if result.is_ok() {
        move_into_place(&temp_output_path, &output_path).await?;
    }

    result

    // unreachable: ranged + single-request handled above
}

#[derive(Debug)]
struct RangeNotSupported {
    status: StatusCode,
    range: String,
}

impl std::fmt::Display for RangeNotSupported {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Server returned {} for Range {} (expected 206 Partial Content)",
            self.status, self.range
        )
    }
}

impl std::error::Error for RangeNotSupported {}

async fn download_range_to_platform_file(
    client: Client,
    url: Arc<str>,
    start: u64,
    end: u64,
    chunk_id: usize,
    retries: u32,
    host_semaphore: Option<Arc<Semaphore>>,
    cancellation: CancellationToken,
    progress: FileProgress,
    file: Arc<platform_io::PlatformFile>,
) -> Result<()> {
    if end < start {
        anyhow::bail!("Invalid range: {}-{}", start, end);
    }

    if cancellation.is_cancelled() {
        return cancelled_error();
    }

    let expected_len = end - start + 1;
    let range = format!("bytes={}-{}", start, end);
    let mut attempt = 0;

    loop {
        debug!(
            "Downloading range {} (chunk {}) for {}",
            range,
            chunk_id,
            url.split('/').next_back().unwrap_or("file")
        );

        let _permit = match host_semaphore.clone() {
            Some(sem) => Some(tokio::select! {
                _ = cancellation.cancelled() => return cancelled_error(),
                res = sem.acquire_owned() => res,
            }?),
            None => None,
        };

        let result = tokio::select! {
            _ = cancellation.cancelled() => return cancelled_error(),
            res = client.get(url.as_ref()).header("Range", &range).send() => res,
        };

        match result {
            Ok(response) => {
                let status = response.status();

                // Some servers/proxies mis-report ranged responses as 200 but still include a
                // matching Content-Range. Accept those as long as we can validate the header.
                let is_partial = if status == StatusCode::PARTIAL_CONTENT {
                    true
                } else if status.is_success() {
                    let content_range_matches = response
                        .headers()
                        .get(header::CONTENT_RANGE)
                        .and_then(|v| v.to_str().ok())
                        .and_then(|v| {
                            let v = v.strip_prefix("bytes ")?;
                            let (range_part, _) = v.split_once('/')?;
                            let (s, e) = range_part.split_once('-')?;
                            Some((s.parse::<u64>().ok()?, e.parse::<u64>().ok()?))
                        })
                        .map(|(s, e)| s == start && e == end)
                        .unwrap_or(false);

                    if content_range_matches {
                        true
                    } else if start == 0 {
                        // If the server returns 200 OK for the very first range and the
                        // Content-Length matches exactly, accept it.
                        response
                            .headers()
                            .get(header::CONTENT_LENGTH)
                            .and_then(|v| v.to_str().ok())
                            .and_then(|v| v.parse::<u64>().ok())
                            .map(|len| len == expected_len)
                            .unwrap_or(false)
                    } else {
                        false
                    }
                } else {
                    false
                };

                if !is_partial {
                    attempt += 1;
                    if attempt >= retries {
                        if status.is_success() {
                            return Err(anyhow::Error::new(RangeNotSupported {
                                status,
                                range: range.clone(),
                            }));
                        }

                        anyhow::bail!(
                            "Failed range {} after {} attempts, status: {}",
                            range,
                            retries,
                            status
                        );
                    }
                } else {
                    let mut downloaded_len: u64 = 0;
                    let mut reported_len: u64 = 0;
                    let mut stream = response.bytes_stream();
                    let mut stream_error: Option<anyhow::Error> = None;

                    let mut write_offset = start;
                    let mut write_buffer: Vec<u8> = Vec::with_capacity(RANGE_WRITE_BUFFER_BYTES);

                    while let Some(chunk_result) = tokio::select! {
                        _ = cancellation.cancelled() => return cancelled_error(),
                        item = stream.next() => item,
                    } {
                        match chunk_result {
                            Ok(chunk) => {
                                if downloaded_len >= expected_len {
                                    break;
                                }

                                let remaining = expected_len - downloaded_len;
                                let mut to_write_len = chunk.len() as u64;
                                if to_write_len > remaining {
                                    to_write_len = remaining;
                                }

                                if to_write_len == 0 {
                                    break;
                                }

                                write_buffer.extend_from_slice(&chunk[..to_write_len as usize]);

                                downloaded_len = downloaded_len.saturating_add(to_write_len);

                                if write_buffer.len() >= RANGE_WRITE_BUFFER_BYTES {
                                    let buf = std::mem::take(&mut write_buffer);
                                    let len = buf.len() as u64;
                                    tokio::select! {
                                        _ = cancellation.cancelled() => return cancelled_error(),
                                        res = file.write_at(buf, write_offset) => res?,
                                    }
                                    write_offset = write_offset.saturating_add(len);
                                    progress.inc(len);
                                    reported_len = reported_len.saturating_add(len);
                                    write_buffer = Vec::with_capacity(RANGE_WRITE_BUFFER_BYTES);
                                }

                                // If the server over-delivered, we're done (drop the response).
                                if to_write_len < chunk.len() as u64 {
                                    break;
                                }
                            }
                            Err(e) => {
                                stream_error = Some(e.into());
                                break;
                            }
                        }
                    }

                    if stream_error.is_none() && !write_buffer.is_empty() {
                        let buf = std::mem::take(&mut write_buffer);
                        let len = buf.len() as u64;
                        tokio::select! {
                            _ = cancellation.cancelled() => return cancelled_error(),
                            res = file.write_at(buf, write_offset) => res?,
                        }
                        progress.inc(len);
                        reported_len = reported_len.saturating_add(len);
                    }

                    if let Some(e) = stream_error {
                        if reported_len > 0 {
                            progress.dec(reported_len);
                        }
                        let next_attempt = attempt.saturating_add(1);
                        if next_attempt >= retries {
                            warn!(
                                "Error downloading range {} (chunk {}) (attempt {}/{}): {:#}",
                                range, chunk_id, next_attempt, retries, e
                            );
                            return Err(e);
                        }
                        debug!(
                            "Error downloading range {} (chunk {}) (attempt {}/{}): {:#}",
                            range, chunk_id, next_attempt, retries, e
                        );
                        attempt = next_attempt;
                    } else if downloaded_len != expected_len {
                        if reported_len > 0 {
                            progress.dec(reported_len);
                        }
                        let next_attempt = attempt.saturating_add(1);
                        if next_attempt >= retries {
                            warn!(
                                "Range {} (chunk {}) responded with {} bytes, expected {} (attempt {}/{})",
                                range,
                                chunk_id,
                                downloaded_len,
                                expected_len,
                                next_attempt,
                                retries
                            );
                            anyhow::bail!(
                                "Failed range {} (chunk {}) after {} attempts (incomplete data)",
                                range,
                                chunk_id,
                                retries
                            );
                        }

                        debug!(
                            "Range {} (chunk {}) responded with {} bytes, expected {} (attempt {}/{})",
                            range,
                            chunk_id,
                            downloaded_len,
                            expected_len,
                            next_attempt,
                            retries
                        );
                        attempt = next_attempt;
                    } else {
                        return Ok(());
                    }
                }
            }
            Err(e) => {
                let next_attempt = attempt.saturating_add(1);
                if next_attempt >= retries {
                    warn!(
                        "Error downloading range {} (chunk {}) (attempt {}/{}): {}",
                        range, chunk_id, next_attempt, retries, e
                    );
                    return Err(e.into());
                }
                debug!(
                    "Error downloading range {} (chunk {}) (attempt {}/{}): {}",
                    range, chunk_id, next_attempt, retries, e
                );
                attempt = next_attempt;
            }
        }

        // Exponential backoff with jitter (deterministic based on chunk_id and attempt).
        let jitter = (chunk_id as u64 * 37 + attempt as u64 * 13) % 100;
        let backoff = std::time::Duration::from_millis(100 * 2u64.pow(attempt) + jitter);
        debug!(
            "Retrying range {} (chunk {}) after {}ms",
            range,
            chunk_id,
            backoff.as_millis()
        );
        tokio::select! {
            _ = cancellation.cancelled() => return cancelled_error(),
            _ = tokio::time::sleep(backoff) => {}
        }
    }
}

async fn download_with_ranges(
    client: &Client,
    url: &str,
    file_size: u64,
    output_path: PathBuf,
    progress: FileProgress,
    host_semaphore: Option<Arc<Semaphore>>,
    chunk_size: u64,
    parallel_requests: usize,
    max_retries: u32,
    cancellation: CancellationToken,
) -> Result<()> {
    download_with_ranges_from_offset(
        client,
        url,
        file_size,
        output_path,
        progress,
        host_semaphore,
        0,
        chunk_size,
        parallel_requests,
        max_retries,
        cancellation,
    )
    .await
}

async fn download_with_ranges_from_offset(
    client: &Client,
    url: &str,
    file_size: u64,
    output_path: PathBuf,
    progress: FileProgress,
    host_semaphore: Option<Arc<Semaphore>>,
    start_offset: u64,
    chunk_size: u64,
    parallel_requests: usize,
    max_retries: u32,
    cancellation: CancellationToken,
) -> Result<()> {
    if cancellation.is_cancelled() {
        return cancelled_error();
    }

    if start_offset >= file_size {
        return Ok(());
    }

    let effective_chunk_size = chunk_size.max(1024 * 1024).min(file_size.max(1));
    let effective_parallel = parallel_requests.max(1);

    debug!(
        "Downloading {} (offset {}..) in ~{} MiB ranges with {} parallel requests",
        url.split('/').next_back().unwrap_or("file"),
        start_offset,
        effective_chunk_size as f64 / 1024.0 / 1024.0,
        effective_parallel
    );

    let file = if start_offset == 0 {
        platform_io::PlatformFile::create(&output_path, file_size).await?
    } else {
        platform_io::PlatformFile::open(&output_path, file_size).await?
    };
    let file = Arc::new(file);
    debug!("Range I/O backend active: {}", platform_io::io_backend());

    let url: Arc<str> = Arc::from(url.to_string());

    // Always download a small first range so we don't "stall" on a huge first chunk before
    // spinning up parallel downloads.
    let fast_len = FAST_START_RANGE_BYTES.min(file_size - start_offset);
    let fast_end = start_offset + fast_len - 1;

    download_range_to_platform_file(
        client.clone(),
        url.clone(),
        start_offset,
        fast_end,
        0,
        max_retries,
        host_semaphore.clone(),
        cancellation.clone(),
        progress.clone(),
        file.clone(),
    )
    .await?;

    let mut ranges = Vec::new();
    let mut start = fast_end + 1;
    while start < file_size {
        let end = std::cmp::min(start + effective_chunk_size - 1, file_size - 1);
        ranges.push((start, end));
        start = end + 1;
    }

    stream::iter(ranges.into_iter().enumerate())
        .map(|(idx, (start, end))| {
            let client = client.clone();
            let url = url.clone();
            let cancellation = cancellation.clone();
            let progress = progress.clone();
            let file = file.clone();
            let host_semaphore = host_semaphore.clone();
            async move {
                download_range_to_platform_file(
                    client,
                    url,
                    start,
                    end,
                    idx.saturating_add(1),
                    max_retries,
                    host_semaphore,
                    cancellation,
                    progress,
                    file,
                )
                .await
            }
        })
        .buffer_unordered(effective_parallel)
        .try_collect::<Vec<_>>()
        .await?;

    Ok(())
}

async fn download_without_ranges_to_path(
    client: &Client,
    url: &str,
    output_path: &Path,
    progress: &FileProgress,
    expected_size: u64,
    max_retries: u32,
    cancellation: CancellationToken,
) -> Result<()> {
    let url_hash = url
        .as_bytes()
        .iter()
        .fold(0u64, |acc, &b| acc.wrapping_mul(31).wrapping_add(b as u64));

    let mut attempt: u32 = 0;

    loop {
        if cancellation.is_cancelled() {
            return cancelled_error();
        }

        debug!("Downloading full file from URL: {}", url);
        progress.reset();

        let output_file = tokio::select! {
            _ = cancellation.cancelled() => return cancelled_error(),
            res = tokio::fs::File::create(output_path) => res,
        }
        .with_context(|| format!("Failed to create output file {}", output_path.display()))?;
        let mut output = tokio::io::BufWriter::with_capacity(8 * 1024 * 1024, output_file);

        let attempt_result: Result<()> = match tokio::select! {
            _ = cancellation.cancelled() => return cancelled_error(),
            res = client.get(url).send() => res,
        } {
            Ok(response) => {
                let status = response.status();
                debug!("Full file download status: {}", status);

                if !status.is_success() {
                    anyhow::bail!("Full file download failed with status {}", status);
                }

                let reported_content_length = response.content_length().unwrap_or(0);
                let expected_len = if expected_size > 0 {
                    expected_size
                } else {
                    reported_content_length
                };

                let mut stream = response.bytes_stream();
                let mut total_bytes = 0u64;
                let mut pending_len: u64 = 0;
                let mut last_progress_update = Instant::now();
                let mut stream_error: Option<anyhow::Error> = None;

                while let Some(chunk_result) = tokio::select! {
                    _ = cancellation.cancelled() => return cancelled_error(),
                    item = stream.next() => item,
                } {
                    match chunk_result {
                        Ok(chunk) => {
                            tokio::select! {
                                _ = cancellation.cancelled() => return cancelled_error(),
                                res = output.write_all(&chunk) => res?,
                            }

                            let chunk_size = chunk.len() as u64;
                            total_bytes = total_bytes.saturating_add(chunk_size);
                            pending_len = pending_len.saturating_add(chunk_size);

                            if pending_len >= PROGRESS_UPDATE_BYTES
                                || last_progress_update.elapsed()
                                    >= Duration::from_millis(PROGRESS_UPDATE_INTERVAL_MS)
                            {
                                progress.inc(pending_len);
                                pending_len = 0;
                                last_progress_update = Instant::now();
                            }
                        }
                        Err(e) => {
                            stream_error = Some(e.into());
                            break;
                        }
                    }
                }

                tokio::select! {
                    _ = cancellation.cancelled() => return cancelled_error(),
                    res = output.flush() => res?,
                }

                if pending_len > 0 {
                    progress.inc(pending_len);
                }

                if let Some(e) = stream_error {
                    Err(e)
                } else if total_bytes == 0 {
                    anyhow::bail!("Full file download returned an empty response body");
                } else if expected_len > 0 && total_bytes != expected_len {
                    anyhow::bail!(
                        "Full file download size mismatch (expected {} bytes, got {} bytes)",
                        expected_len,
                        total_bytes
                    );
                } else {
                    Ok(())
                }
            }
            Err(e) => Err(e.into()),
        };

        match attempt_result {
            Ok(()) => return Ok(()),
            Err(e) => {
                progress.reset();
                attempt = attempt.saturating_add(1);
                if attempt >= max_retries {
                    return Err(e);
                }
                warn!(
                    "Retrying full file download after error (attempt {}/{}): {}",
                    attempt, max_retries, e
                );
            }
        }

        // Exponential backoff with deterministic jitter based on URL + attempt.
        let jitter = (url_hash + attempt as u64 * 13) % 100;
        let backoff = Duration::from_millis(100 * 2u64.pow(attempt) + jitter);
        debug!(
            "Retrying full file download after {}ms",
            backoff.as_millis()
        );
        tokio::select! {
            _ = cancellation.cancelled() => return cancelled_error(),
            _ = tokio::time::sleep(backoff) => {}
        }
    }
}

async fn get_file_size(client: &Client, url: &str) -> Result<u64> {
    debug!("Checking size for URL: {}", url);
    let response = client.head(url).send().await.context(format!(
        "Failed to send HEAD request for file size to URL: {}",
        url
    ))?;

    let status = response.status();
    debug!("HEAD request status: {}", status);

    if !status.is_success() {
        anyhow::bail!("Failed to get file size, status code: {}", status);
    }

    // Print all headers for debugging
    debug!("Response headers: {:?}", response.headers());

    if let Some(content_length) = response.headers().get("content-length") {
        let size = content_length.to_str()?.parse::<u64>()?;
        debug!("Content-Length found: {} bytes", size);
        if size == 0 {
            debug!("Warning: Content-Length is zero for URL: {}", url);
        }
        Ok(size)
    } else {
        debug!("Content-Length header not found for URL: {}", url);
        anyhow::bail!("Content-Length header not found")
    }
}

// (old chunk-buffering range downloads removed in favor of direct-to-disk streaming)

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_extract_snapshot_number_full_snapshot() {
        assert_eq!(
            extract_snapshot_number("snapshot-123456-abc123def456.tar"),
            Some(123456)
        );
        assert_eq!(
            extract_snapshot_number("snapshot-789-xyz.tar.gz"),
            Some(789)
        );
        assert_eq!(extract_snapshot_number("not-a-snapshot.tar"), None);
        assert_eq!(extract_snapshot_number("snapshot-abc-def.tar"), None);
        assert_eq!(extract_snapshot_number("snapshot-"), None);
    }

    #[test]
    fn test_extract_snapshot_number_incremental() {
        assert_eq!(
            extract_snapshot_number("incremental-snapshot-100-200-abc.tar"),
            Some(100)
        );
        assert_eq!(
            extract_snapshot_number("incremental-snapshot-5000-6000-xyz.tar"),
            Some(5000)
        );
        assert_eq!(
            extract_snapshot_number("incremental-snapshot-abc-200.tar"),
            None
        );
    }

    #[test]
    fn test_extract_end_snapshot_number() {
        assert_eq!(
            extract_end_snapshot_number("incremental-snapshot-100-200-abc.tar"),
            Some(200)
        );
        assert_eq!(
            extract_end_snapshot_number("incremental-snapshot-5000-6000-xyz.tar"),
            Some(6000)
        );
        assert_eq!(
            extract_end_snapshot_number("incremental-snapshot-100-abc-def.tar"),
            None
        );
        assert_eq!(extract_end_snapshot_number("snapshot-123-456.tar"), None);
        assert_eq!(extract_end_snapshot_number("not-an-incremental.tar"), None);
    }

    #[test]
    fn test_is_full_snapshot() {
        assert!(is_full_snapshot("snapshot-123456-abc.tar"));
        assert!(is_full_snapshot("snapshot-0-xyz.tar.gz"));
        assert!(!is_full_snapshot("incremental-snapshot-100-200.tar"));
        assert!(!is_full_snapshot("not-a-snapshot.tar"));
        assert!(!is_full_snapshot("snapshotfake.tar"));
    }

    #[test]
    fn test_filter_duplicate_incremental_snapshots() {
        let files = vec![
            FileInfo {
                filename: "snapshot-1000-abc.tar".to_string(),
                public_url: "http://example.com/1".to_string(),
                size_bytes: 0,
            },
            FileInfo {
                filename: "incremental-snapshot-1000-1100-abc.tar".to_string(),
                public_url: "http://example.com/2".to_string(),
                size_bytes: 0,
            },
            FileInfo {
                filename: "incremental-snapshot-1000-1200-def.tar".to_string(),
                public_url: "http://example.com/3".to_string(),
                size_bytes: 0,
            },
            FileInfo {
                filename: "incremental-snapshot-1100-1200-ghi.tar".to_string(),
                public_url: "http://example.com/4".to_string(),
                size_bytes: 0,
            },
            FileInfo {
                filename: "snapshot-2000-xyz.tar".to_string(),
                public_url: "http://example.com/5".to_string(),
                size_bytes: 0,
            },
        ];

        let filtered = filter_duplicate_incremental_snapshots(files);

        // Should keep both full snapshots
        assert!(filtered
            .iter()
            .any(|f| f.filename == "snapshot-1000-abc.tar"));
        assert!(filtered
            .iter()
            .any(|f| f.filename == "snapshot-2000-xyz.tar"));

        // Should keep only the incremental with highest end block for start 1000
        assert!(filtered
            .iter()
            .any(|f| f.filename == "incremental-snapshot-1000-1200-def.tar"));
        assert!(!filtered
            .iter()
            .any(|f| f.filename == "incremental-snapshot-1000-1100-abc.tar"));

        // Should keep the incremental with start 1100
        assert!(filtered
            .iter()
            .any(|f| f.filename == "incremental-snapshot-1100-1200-ghi.tar"));

        assert_eq!(filtered.len(), 4);
    }

    #[test]
    fn test_filter_duplicate_incremental_snapshots_invalid_names() {
        let files = vec![
            FileInfo {
                filename: "snapshot-abc-def.tar".to_string(),
                public_url: "http://example.com/1".to_string(),
                size_bytes: 0,
            },
            FileInfo {
                filename: "incremental-snapshot-invalid-format.tar".to_string(),
                public_url: "http://example.com/2".to_string(),
                size_bytes: 0,
            },
            FileInfo {
                filename: "regular-file.txt".to_string(),
                public_url: "http://example.com/3".to_string(),
                size_bytes: 0,
            },
        ];

        let filtered = filter_duplicate_incremental_snapshots(files.clone());

        // Should keep all files when they can't be parsed
        assert_eq!(filtered.len(), files.len());
    }

    #[test]
    fn test_args_defaults() {
        let args = Args::parse_from(&["snap-fetch"]);
        assert_eq!(args.output_dir, "downloads");
        assert!(args.status_url.is_none());
        assert!(!args.skip_existing);
        assert!(args.base_url.is_none());
        assert!(args.latest_only);
        assert!(!args.save_hash_name);
        assert!(!args.quiet);
        assert!(!args.verbose);
        assert!(!args.no_progress);
    }

    #[test]
    fn test_args_custom_values() {
        let args = Args::parse_from(&[
            "snap-fetch",
            "--output-dir",
            "custom",
            "--status-url",
            "http://example.com/status.json",
            "--base-url",
            "http://example.com",
            "--skip-existing",
            "--save-hash-name",
            "--quiet",
        ]);
        assert_eq!(args.output_dir, "custom");
        assert_eq!(
            args.status_url.as_deref(),
            Some("http://example.com/status.json")
        );
        assert_eq!(args.base_url.as_deref(), Some("http://example.com"));
        assert!(args.skip_existing);
        assert!(args.save_hash_name);
        assert!(args.quiet);
    }
}

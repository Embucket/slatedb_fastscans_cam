use slatedb::config::{Settings, WriteOptions};
use slatedb::Db;
use std::sync::Arc;
use std::time::Instant;

const NUM_KEYS: u64 = 1_000_000;
const VALUE_SIZE: usize = 100;
const BATCH_SIZE: usize = 1024;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let db_path = "/tmp/slatedb-bench";
    let scan_only = std::env::args().any(|a| a == "--scan-only");

    let object_store = Arc::new(slatedb::object_store::local::LocalFileSystem::new());

    let settings = Settings {
        l0_sst_size_bytes: 128 * 1024 * 1024,
        max_unflushed_bytes: 1024 * 1024 * 1024,
        compactor_options: None,
        ..Default::default()
    };

    if !scan_only {
        let _ = std::fs::remove_dir_all(db_path);
        let db = Db::builder(db_path, object_store.clone())
            .with_settings(settings.clone())
            .build()
            .await?;
        let write_opts = WriteOptions { await_durable: false };
        let value = vec![0xABu8; VALUE_SIZE];
        eprintln!("=== WRITE PHASE ===");
        let write_start = Instant::now();
        for i in 0..NUM_KEYS {
            db.put_with_options(&i.to_be_bytes(), &value, &Default::default(), &write_opts).await?;
        }
        db.flush().await?;
        eprintln!("Write complete: {:.2}s\n", write_start.elapsed().as_secs_f64());
        db.close().await?;
    }

    let db = Db::builder(db_path, object_store)
        .with_settings(settings)
        .build()
        .await?;

    // Warmup with standard scan
    eprintln!("=== WARMUP ===");
    { let mut it = db.scan::<Vec<u8>, _>(..).await?; while let Some(_) = it.next().await? {} }

    // Standard batched scan
    eprintln!("=== STANDARD BATCHED SCAN ===");
    for run in 0..3 {
        let scan_start = Instant::now();
        let mut iter = db.scan::<Vec<u8>, _>(..).await?;
        let mut count: u64 = 0;
        let mut total_bytes: u64 = 0;
        loop {
            let batch = iter.next_batch(BATCH_SIZE).await?;
            if batch.is_empty() { break; }
            for kv in &batch {
                count += 1;
                total_bytes += kv.key.len() as u64 + kv.value.len() as u64;
            }
        }
        let elapsed = scan_start.elapsed();
        let rate = count as f64 / elapsed.as_secs_f64();
        let mbps = total_bytes as f64 / elapsed.as_secs_f64() / (1024.0 * 1024.0);
        eprintln!("  Run {}: {count} keys, {:.3}s, {:.0} keys/s, {:.1} MB/s", run + 1, elapsed.as_secs_f64(), rate, mbps);
    }

    // Fast batch scan (bypasses merge iterator stack)
    eprintln!("\n=== FAST BATCH SCAN ===");
    // Warmup
    {
        let mut fast = db.scan_fast_batch();
        loop {
            let batch = fast.next_batch(BATCH_SIZE).await?;
            if batch.is_empty() { break; }
        }
    }
    for run in 0..3 {
        let scan_start = Instant::now();
        let mut fast = db.scan_fast_batch();
        let mut count: u64 = 0;
        let mut total_bytes: u64 = 0;
        loop {
            let batch = fast.next_batch(BATCH_SIZE).await?;
            if batch.is_empty() { break; }
            for kv in &batch {
                count += 1;
                total_bytes += kv.key.len() as u64 + kv.value.len() as u64;
            }
        }
        let elapsed = scan_start.elapsed();
        let rate = count as f64 / elapsed.as_secs_f64();
        let mbps = total_bytes as f64 / elapsed.as_secs_f64() / (1024.0 * 1024.0);
        eprintln!("  Run {}: {count} keys, {:.3}s, {:.0} keys/s, {:.1} MB/s", run + 1, elapsed.as_secs_f64(), rate, mbps);
    }

    // Profiled fast batch scan
    eprintln!("\n=== PROFILED FAST BATCH SCAN ===");
    let guard = pprof::ProfilerGuardBuilder::default()
        .frequency(1000)
        .blocklist(&["libc", "libgcc", "pthread", "vdso"])
        .build()
        .unwrap();

    let scan_start = Instant::now();
    let mut fast = db.scan_fast_batch();
    let mut count: u64 = 0;
    let mut total_bytes: u64 = 0;
    loop {
        let batch = fast.next_batch(BATCH_SIZE).await?;
        if batch.is_empty() { break; }
        for kv in &batch {
            count += 1;
            total_bytes += kv.key.len() as u64 + kv.value.len() as u64;
        }
    }
    let elapsed = scan_start.elapsed();
    let rate = count as f64 / elapsed.as_secs_f64();
    let mbps = total_bytes as f64 / elapsed.as_secs_f64() / (1024.0 * 1024.0);
    eprintln!("  {count} keys, {:.3}s, {:.0} keys/s, {:.1} MB/s", elapsed.as_secs_f64(), rate, mbps);

    if let Ok(report) = guard.report().build() {
        let file = std::fs::File::create("/tmp/slatedb-scan-fast-flamegraph.svg")?;
        report.flamegraph(file)?;
        eprintln!("Flamegraph: /tmp/slatedb-scan-fast-flamegraph.svg");
    }

    db.close().await?;
    Ok(())
}

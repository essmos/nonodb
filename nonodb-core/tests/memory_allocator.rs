use std::process::Command;

#[cfg(all(target_os = "linux", target_env = "gnu"))]
fn rss_anon_bytes() -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").expect("read /proc/self/status");
    let mut anon = 0u64;
    let mut shmem = 0u64;
    for line in status.lines() {
        if let Some(value) = line.strip_prefix("RssAnon:") {
            anon = parse_kb(value);
        } else if let Some(value) = line.strip_prefix("RssShmem:") {
            shmem = parse_kb(value);
        }
    }
    anon + shmem
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
fn parse_kb(value: &str) -> u64 {
    value
        .trim()
        .trim_end_matches("kB")
        .trim()
        .parse::<u64>()
        .unwrap_or(0)
        .saturating_mul(1024)
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
fn assert_trim_returns_freed_heap() {
    use std::hint::black_box;
    use std::sync::{Arc, Barrier};
    use std::thread;

    const THREADS: usize = 8;
    const CHUNKS: usize = 200;
    const CHUNK_BYTES: usize = 64 * 1024;

    let ready = Arc::new(Barrier::new(THREADS + 1));
    let release = Arc::new(Barrier::new(THREADS + 1));
    let mut handles = Vec::new();
    for thread_index in 0..THREADS {
        let ready = Arc::clone(&ready);
        let release = Arc::clone(&release);
        handles.push(thread::spawn(move || {
            let mut chunks: Vec<Vec<u8>> = Vec::with_capacity(CHUNKS);
            let mut checksum = 0u64;
            for chunk_index in 0..CHUNKS {
                let value = ((thread_index * 31 + chunk_index) & 0xff) as u8;
                let chunk = vec![value; CHUNK_BYTES];
                checksum = checksum.wrapping_add(u64::from(chunk[(chunk_index * 7) % CHUNK_BYTES]));
                chunks.push(chunk);
            }
            // Keep an allocation at the top of each arena so freed chunks stay
            // internal to the heap instead of being trimmed by free itself.
            let anchor = vec![0xA5u8; 64 * 1024];
            checksum = checksum.wrapping_add(u64::from(anchor[0]));
            drop(chunks);
            ready.wait();
            release.wait();
            black_box(checksum);
            black_box(anchor);
        }));
    }

    ready.wait();
    let retained = rss_anon_bytes();
    let trimmed = nonodb_core::memory::trim_allocator();
    let after = rss_anon_bytes();
    release.wait();
    for handle in handles {
        handle.join().unwrap();
    }

    assert!(trimmed, "malloc_trim(0) should release freed arena pages");
    assert!(
        retained > after + 32 * 1024 * 1024,
        "expected freed heap to shrink after trim: retained={retained} after={after}"
    );
}

#[test]
fn allocator_config_and_trim_child() {
    if std::env::var_os("NONODB_ALLOCATOR_CHILD").is_none() {
        return;
    }
    let setup = nonodb_core::memory::configure_allocator();
    assert_eq!(setup.config.arena_max, Some(64));
    assert_eq!(setup.config.mmap_threshold_bytes, Some(1024 * 1024));
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        assert!(setup.supported);
        assert!(setup.applied, "requested mallopt options should apply");
        assert_trim_returns_freed_heap();
    }
    #[cfg(not(all(target_os = "linux", target_env = "gnu")))]
    {
        assert!(!setup.supported);
        assert!(
            !setup.applied,
            "requested tuning cannot be applied on a non-glibc target"
        );
        assert!(!nonodb_core::memory::trim_allocator());
    }
}

#[test]
fn allocator_trim_returns_freed_heap_or_noop() {
    let exe = std::env::current_exe().unwrap();
    let output = Command::new(exe)
        .args(["--exact", "allocator_config_and_trim_child", "--nocapture"])
        .env("NONODB_ALLOCATOR_CHILD", "1")
        .env("NONODB_MEMORY_ARENA_MAX", "64")
        .env("NONODB_MEMORY_MMAP_THRESHOLD", "1M")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "allocator child failed: {}\nstdout:\n{}\nstderr:\n{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("1 passed; 0 failed"),
        "child test filter did not run exactly one test:\n{stdout}"
    );
}

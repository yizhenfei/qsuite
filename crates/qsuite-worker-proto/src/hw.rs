pub fn detect_cpu_cores() -> usize {
    std::thread::available_parallelism()
        .map(usize::from)
        .unwrap_or(1)
}
pub fn detect_total_memory_mb() -> u64 {
    if let Some((total, _)) = crate::memory::linux_memory_mb() {
        return total;
    }
    static MB: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *MB.get_or_init(|| {
        #[cfg(target_os = "linux")]
        if let Ok(mem) = std::fs::read_to_string("/proc/meminfo")
            && let Some(kb) = mem
                .lines()
                .find_map(|l| l.strip_prefix("MemTotal:"))
                .and_then(|s| s.split_whitespace().next()?.parse::<u64>().ok())
        {
            return kb / 1024;
        }
        #[cfg(target_os = "macos")]
        if let Ok(out) = std::process::Command::new("/usr/sbin/sysctl")
            .args(["-n", "hw.memsize"])
            .output()
            && let Ok(bytes) = String::from_utf8_lossy(&out.stdout).trim().parse::<u64>()
        {
            return bytes / 1048576;
        }
        0
    })
}

pub fn system_reserve_mb(kind: crate::WorkerKind, total: u64) -> u64 {
    match kind {
        crate::WorkerKind::Local => (total / 8).min(4096),
        crate::WorkerKind::Remote => (total / 10).min(3072),
    }
}
pub fn detect_available_memory_mb() -> u64 {
    if let Some((_, avail)) = crate::memory::linux_memory_mb() {
        return avail;
    }
    #[cfg(target_os = "macos")]
    {
        static CACHE: std::sync::Mutex<Option<(std::time::Instant, u64)>> =
            std::sync::Mutex::new(None);
        if let Ok(guard) = CACHE.lock()
            && let Some((ts, val)) = *guard
            && ts.elapsed() < std::time::Duration::from_millis(250)
        {
            return val;
        }
        if let Ok(out) = std::process::Command::new("/usr/bin/vm_stat").output() {
            let raw = String::from_utf8_lossy(&out.stdout);
            if let Some(page) = raw
                .lines()
                .next()
                .and_then(|s| s.split_whitespace().find_map(|v| v.parse::<u64>().ok()))
            {
                let mb = raw
                    .lines()
                    .filter_map(|s| {
                        let (key, value) = s.split_once(':')?;
                        matches!(key, "Pages free" | "Pages inactive" | "Pages speculative")
                            .then(|| value.trim().trim_end_matches('.').parse::<u64>().ok())
                            .flatten()
                    })
                    .sum::<u64>()
                    * page
                    / 1048576;
                if let Ok(mut guard) = CACHE.lock() {
                    *guard = Some((std::time::Instant::now(), mb));
                }
                return mb;
            }
        }
    }
    detect_total_memory_mb()
}
pub fn process_rss_mb() -> u64 {
    #[cfg(target_os = "linux")]
    if let Ok(raw) = std::fs::read_to_string("/proc/self/status")
        && let Some(kb) = raw.lines().find_map(|s| {
            s.strip_prefix("VmRSS:")?
                .split_whitespace()
                .next()?
                .parse::<u64>()
                .ok()
        })
    {
        return kb.div_ceil(1024);
    }
    #[cfg(target_os = "macos")]
    {
        static CACHE: std::sync::Mutex<Option<(std::time::Instant, u64)>> =
            std::sync::Mutex::new(None);
        if let Ok(guard) = CACHE.lock()
            && let Some((ts, val)) = *guard
            && ts.elapsed() < std::time::Duration::from_millis(250)
        {
            return val;
        }
        if let Ok(out) = std::process::Command::new("/bin/ps")
            .args(["-o", "rss=", "-p", &std::process::id().to_string()])
            .output()
            && let Ok(kb) = String::from_utf8_lossy(&out.stdout).trim().parse::<u64>()
        {
            let mb = kb.div_ceil(1024);
            if let Ok(mut guard) = CACHE.lock() {
                *guard = Some((std::time::Instant::now(), mb));
            }
            return mb;
        }
    }
    0
}
